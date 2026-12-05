import json
from datetime import UTC, date, datetime
from decimal import Decimal
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from ingestion.config import load_datasets_config
from ingestion.postgres_extractor import (
    BatchConflictError,
    compute_bronze_record_id,
    compute_extract_batch_id,
    compute_record_hash,
    rows_to_arrow_table,
    write_parquet_batch,
)


def test_extract_batch_id_is_deterministic_across_retries():
    ts_start = datetime(2026, 1, 1, 0, 0, 0)
    ts_end = datetime(2026, 3, 31, 23, 59, 59)
    id1 = compute_extract_batch_id("pos_sales", "incremental", ts_start, ts_end, "run-1")
    id2 = compute_extract_batch_id("pos_sales", "incremental", ts_start, ts_end, "run-1")
    id3 = compute_extract_batch_id("pos_sales", "incremental", ts_start, ts_end, "run-2")

    assert id1 == id2
    assert id1 != id3


def test_bronze_record_id_is_stable_for_same_record_version():
    cfg = load_datasets_config()["pos_sales"]
    cols = ["transaction_id", "line_number", "store_id", "product_id", "quantity"]
    row = {
        "transaction_id": "TXN-001",
        "line_number": 1,
        "store_id": "STR001",
        "product_id": "PRD00001",
        "quantity": Decimal("2.00"),
        "source_version": 1,
        "source_updated_at": datetime(2026, 1, 1, 12, 0, 0),
    }
    h1 = compute_record_hash(row, cols)
    h2 = compute_record_hash(dict(row), cols)
    assert h1 == h2

    b1 = compute_bronze_record_id(cfg, row, h1)
    b2 = compute_bronze_record_id(cfg, row, h2)
    assert b1 == b2


def test_timestamp_ntz_boundary_and_dst_wall_clock_preserved(tmp_path: Path):
    """
    Verify store-local TIMESTAMP WITHOUT TIME ZONE values (including Jan 1 00:00,
    Jan 1 12:00, DST spring-forward 02:30, and fall-back 01:30) round-trip through
    PyArrow and Parquet as timestamp[us] with tz=None (TIMESTAMP_NTZ).
    """

    cfg = load_datasets_config()["inventory_movements"]
    boundary_timestamps = [
        datetime(2026, 1, 1, 0, 0, 0),
        datetime(2026, 1, 1, 12, 0, 0),
        datetime(2026, 3, 8, 2, 30, 0),
        datetime(2026, 11, 1, 1, 30, 0),
    ]
    rows = [
        {
            "movement_id": f"MOV-{idx}",
            "store_id": "STR001",
            "product_id": "PRD00001",
            "movement_type": "SALE",
            "quantity": Decimal("1.00"),
            "movement_timestamp": ts,
            "reference_transaction_id": f"TXN-{idx}",
            "reason_code": None,
            "source_updated_at": ts,
            "source_version": 1,
            "source_event_id": f"EVT-{idx}",
        }
        for idx, ts in enumerate(boundary_timestamps)
    ]

    batch_id = compute_extract_batch_id("inventory_movements", "incremental", None, None)
    table = rows_to_arrow_table("inventory_movements", cfg, rows, batch_id)

    # Assert Arrow schema uses tz=None for business timestamps and tz="UTC" for audit timestamp
    mov_ts_type = table.schema.field("movement_timestamp").type
    upd_ts_type = table.schema.field("source_updated_at").type
    ext_ts_type = table.schema.field("_extracted_at_utc").type
    assert pa.types.is_timestamp(mov_ts_type) and mov_ts_type.tz is None
    assert pa.types.is_timestamp(upd_ts_type) and upd_ts_type.tz is None
    assert pa.types.is_timestamp(ext_ts_type) and ext_ts_type.tz == "UTC"

    batch_dir = write_parquet_batch(
        table=table,
        output_dir=tmp_path,
        dataset_name="inventory_movements",
        cfg=cfg,
        extract_batch_id=batch_id,
        watermark_start=None,
        watermark_end=None,
    )

    assert (batch_dir / "_SUCCESS").exists()
    manifest = json.loads((batch_dir / "_MANIFEST.json").read_text(encoding="utf-8"))
    assert manifest["expected_row_count"] == 4

    read_back = pq.read_table(batch_dir / "part-00000.parquet")
    assert read_back.schema.field("movement_timestamp").type.tz is None
    actual_ts = read_back.column("movement_timestamp").to_pylist()
    assert actual_ts == boundary_timestamps


def test_rejects_timezone_aware_business_timestamp():
    cfg = load_datasets_config()["store_master"]
    rows = [
        {
            "store_id": "STR001",
            "store_name": "Main Store",
            "region": "North",
            "city": "Metro",
            "province": None,
            "store_type": "MALL",
            "opening_date": date(2020, 1, 1),
            "store_status": "ACTIVE",
            "source_updated_at": datetime(2026, 1, 1, 12, 0, 0, tzinfo=UTC),
            "source_version": 1,
        }
    ]
    with pytest.raises(ValueError, match="tz-aware timestamp"):
        rows_to_arrow_table("store_master", cfg, rows, "batch-1")


def test_corrected_record_gets_distinct_bronze_id_and_duplicates_are_deterministic():
    cfg = load_datasets_config()["store_master"]
    base_row = {
        "store_id": "STR001",
        "store_name": "Main Store",
        "region": "North",
        "city": "Metro",
        "province": None,
        "store_type": "MALL",
        "opening_date": date(2020, 1, 1),
        "store_status": "ACTIVE",
        "source_updated_at": datetime(2026, 1, 1, 12, 0, 0),
        "source_version": 1,
    }
    corrected_row = {
        **base_row,
        "store_name": "Main Store Updated",
        "source_version": 2,
        "source_updated_at": datetime(2026, 1, 2, 9, 0, 0),
    }

    table = rows_to_arrow_table(
        "store_master", cfg, [base_row, dict(base_row), corrected_row], "batch-1"
    )
    ids = table.column("_bronze_record_id").to_pylist()
    assert ids[0] == ids[1]  # duplicate within same extraction is deterministic
    assert ids[0] != ids[2]  # corrected version gets distinct bronze_record_id


def test_write_parquet_batch_idempotent_retry_and_conflict_rejection(tmp_path: Path):
    cfg = load_datasets_config()["store_master"]
    row = {
        "store_id": "STR001",
        "store_name": "Main Store",
        "region": "North",
        "city": "Metro",
        "province": None,
        "store_type": "MALL",
        "opening_date": date(2020, 1, 1),
        "store_status": "ACTIVE",
        "source_updated_at": datetime(2026, 1, 1, 12, 0, 0),
        "source_version": 1,
    }
    batch_id = "batch-fixed-001"
    t1 = rows_to_arrow_table("store_master", cfg, [row], batch_id, datetime(2026, 1, 1, tzinfo=UTC))
    batch_dir = write_parquet_batch(t1, tmp_path, "store_master", cfg, batch_id, None, None)

    manifest = json.loads((batch_dir / "_MANIFEST.json").read_text(encoding="utf-8"))
    assert "schema_fingerprint" in manifest

    # Identical retry succeeds without error
    write_parquet_batch(t1, tmp_path, "store_master", cfg, batch_id, None, None)

    # Conflicting content for same batch_id raises BatchConflictError without overwriting
    t2 = rows_to_arrow_table(
        "store_master",
        cfg,
        [{**row, "store_name": "Tampered"}],
        batch_id,
        datetime(2026, 1, 1, tzinfo=UTC),
    )
    with pytest.raises(BatchConflictError, match="different content"):
        write_parquet_batch(t2, tmp_path, "store_master", cfg, batch_id, None, None)

    preserved = json.loads((batch_dir / "_MANIFEST.json").read_text(encoding="utf-8"))
    assert preserved["parquet_sha256"] == manifest["parquet_sha256"]
