from __future__ import annotations

import hashlib
import json
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from ingestion.config import load_datasets_config
from ingestion.postgres_extractor import rows_to_arrow_table, write_parquet_batch
from lakehouse.bronze_loader import (
    ChecksumMismatchError,
    ConflictingBatchError,
    IncompleteBatchError,
    InvalidManifestError,
    process_bronze_batch,
)


class InMemorySparkBatchExecutor:
    """In-memory Delta + Audit + Watermark simulator for replay-safe Bronze unit tests."""

    def __init__(
        self,
        fail_on_audit_success: bool = False,
        fail_on_watermark_advance: bool = False,
    ):
        self.bronze_tables: dict[str, dict[str, dict[str, Any]]] = {}
        self.audit_log: dict[str, dict[str, Any]] = {}
        self.watermarks: dict[str, dict[str, Any]] = {}
        self.fail_on_audit_success = fail_on_audit_success
        self.fail_on_watermark_advance = fail_on_watermark_advance
        self.merge_calls = 0

    def list_batch_dirs(self, dataset_volume_root: str) -> list[str]:
        p = Path(dataset_volume_root)
        return sorted(str(d) for d in p.iterdir() if d.is_dir()) if p.exists() else []

    def file_exists(self, path: str) -> bool:
        return Path(path).exists()

    def read_text(self, path: str) -> str:
        return Path(path).read_text(encoding="utf-8")

    def sha256_file(self, path: str) -> str:
        return hashlib.sha256(Path(path).read_bytes()).hexdigest()

    def ensure_bronze_table(
        self,
        bronze_table: str,
        parquet_path: str,
        sample_schema_df: Any | None = None,
    ) -> None:
        self.bronze_tables.setdefault(bronze_table, {})

    def load_dedup_and_merge_bronze(
        self,
        parquet_path: str,
        bronze_table: str,
        dataset_name: str,
        extract_batch_id: str,
        ingest_run_id: str,
        ingested_at_utc: datetime,
    ) -> tuple[int, int]:
        self.merge_calls += 1
        table = pq.read_table(parquet_path)
        rows = table.to_pylist()

        # Verify Parquet preserves naive TIMESTAMP_NTZ on business timestamps
        for field in table.schema:
            if field.name == "source_updated_at":
                assert pa.types.is_timestamp(field.type) and field.type.tz is None
            if field.name == "_extracted_at_utc":
                assert pa.types.is_timestamp(field.type) and field.type.tz == "UTC"

        # Deduplicate incoming batch by _bronze_record_id before MERGE
        deduped: dict[str, dict[str, Any]] = {}
        for r in rows:
            bid = r["_bronze_record_id"]
            if bid not in deduped:
                deduped[bid] = {
                    **r,
                    "_dataset_name": dataset_name,
                    "_ingest_run_id": ingest_run_id,
                    "_source_file_name": parquet_path,
                    "_ingested_at_utc": ingested_at_utc,
                }

        target = self.bronze_tables.setdefault(bronze_table, {})
        for bid, rec in deduped.items():
            # Append-only MERGE: WHEN NOT MATCHED THEN INSERT *
            if bid not in target:
                target[bid] = rec

        committed_count = sum(1 for bid in deduped if bid in target)
        return len(deduped), committed_count

    def get_committed_audit_batch(
        self,
        audit_table: str,
        extract_batch_id: str,
    ) -> dict[str, Any] | None:
        return self.audit_log.get(extract_batch_id)

    def get_bronze_watermark(
        self,
        watermark_table: str,
        dataset_name: str,
    ) -> dict[str, Any] | None:
        return self.watermarks.get(dataset_name)

    def upsert_audit_batch(
        self,
        audit_table: str,
        record: dict[str, Any],
    ) -> None:
        if self.fail_on_audit_success and record["status"] == "SUCCESS":
            raise RuntimeError("Simulated audit store failure after Delta MERGE")
        self.audit_log[record["extract_batch_id"]] = dict(record)

    def advance_bronze_watermark(
        self,
        watermark_table: str,
        dataset_name: str,
        watermark_end: str | None,
        extract_batch_id: str,
        updated_at_utc: datetime,
    ) -> None:
        if self.fail_on_watermark_advance:
            raise RuntimeError("Simulated watermark update failure after audit SUCCESS")
        self.watermarks[dataset_name] = {
            "dataset_name": dataset_name,
            "last_watermark": watermark_end,
            "last_extract_batch_id": extract_batch_id,
            "updated_at_utc": updated_at_utc,
        }


def _make_store_row(
    store_name: str = "Main Store",
    version: int = 1,
    updated_at: datetime = datetime(2026, 1, 1, 12, 0, 0),
) -> dict[str, Any]:
    return {
        "store_id": "STR001",
        "store_name": store_name,
        "region": "North",
        "city": "Metro",
        "province": None,
        "store_type": "MALL",
        "opening_date": date(2020, 1, 1),
        "store_status": "ACTIVE",
        "source_updated_at": updated_at,
        "source_version": version,
    }


def _stage_batch(
    tmp_path: Path,
    rows: list[dict[str, Any]],
    batch_id: str = "batch-001",
    watermark_end: datetime | None = datetime(2026, 1, 1, 12, 0, 0),
) -> Path:
    cfg = load_datasets_config()["store_master"]
    table = rows_to_arrow_table("store_master", cfg, rows, batch_id)
    return write_parquet_batch(
        table=table,
        output_dir=tmp_path,
        dataset_name="store_master",
        cfg=cfg,
        extract_batch_id=batch_id,
        watermark_start=None,
        watermark_end=watermark_end,
    )


def test_missing_success_marker_raises_incomplete_batch(tmp_path: Path):
    batch_dir = _stage_batch(tmp_path, [_make_store_row()])
    (batch_dir / "_SUCCESS").unlink()
    exe = InMemorySparkBatchExecutor()

    with pytest.raises(IncompleteBatchError, match="_SUCCESS"):
        process_bronze_batch(
            exe, str(batch_dir), "store_master", "bronze.raw_store_master", "run-1"
        )


def test_invalid_manifest_raises_error(tmp_path: Path):
    batch_dir = _stage_batch(tmp_path, [_make_store_row()])
    (batch_dir / "_MANIFEST.json").write_text("{bad json", encoding="utf-8")
    exe = InMemorySparkBatchExecutor()

    with pytest.raises(InvalidManifestError, match="Malformed"):
        process_bronze_batch(
            exe, str(batch_dir), "store_master", "bronze.raw_store_master", "run-1"
        )


def test_checksum_mismatch_raises_error(tmp_path: Path):
    batch_dir = _stage_batch(tmp_path, [_make_store_row()])
    manifest_path = batch_dir / "_MANIFEST.json"
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    manifest["parquet_sha256"] = "f" * 64
    manifest_path.write_text(json.dumps(manifest), encoding="utf-8")
    exe = InMemorySparkBatchExecutor()

    with pytest.raises(ChecksumMismatchError, match="Checksum mismatch"):
        process_bronze_batch(
            exe, str(batch_dir), "store_master", "bronze.raw_store_master", "run-1"
        )


def test_duplicate_bronze_record_id_within_batch_deduplicated_before_merge(tmp_path: Path):
    row = _make_store_row()
    batch_dir = _stage_batch(tmp_path, [row, dict(row)], batch_id="batch-dup")
    exe = InMemorySparkBatchExecutor()

    res = process_bronze_batch(
        exe, str(batch_dir), "store_master", "bronze.raw_store_master", "run-1"
    )
    assert res.deduped_rows == 1
    assert res.committed_rows == 1
    assert len(exe.bronze_tables["bronze.raw_store_master"]) == 1


def test_reprocessing_identical_batch_is_idempotent(tmp_path: Path):
    batch_dir = _stage_batch(tmp_path, [_make_store_row()], batch_id="batch-idem")
    exe = InMemorySparkBatchExecutor()

    r1 = process_bronze_batch(
        exe, str(batch_dir), "store_master", "bronze.raw_store_master", "run-1"
    )
    r2 = process_bronze_batch(
        exe, str(batch_dir), "store_master", "bronze.raw_store_master", "run-2"
    )

    assert r1.skipped_already_committed is False
    assert r2.skipped_already_committed is True
    assert exe.merge_calls == 1
    assert len(exe.bronze_tables["bronze.raw_store_master"]) == 1


def test_corrected_source_record_inserted_as_new_bronze_version(tmp_path: Path):
    exe = InMemorySparkBatchExecutor()
    b1 = _stage_batch(
        tmp_path, [_make_store_row("Main Store", version=1)], batch_id="batch-v1"
    )
    b2 = _stage_batch(
        tmp_path,
        [_make_store_row("Main Store Renamed", version=2, updated_at=datetime(2026, 1, 2, 9, 0))],
        batch_id="batch-v2",
        watermark_end=datetime(2026, 1, 2, 9, 0),
    )

    process_bronze_batch(exe, str(b1), "store_master", "bronze.raw_store_master", "run-1")
    process_bronze_batch(exe, str(b2), "store_master", "bronze.raw_store_master", "run-2")

    records = list(exe.bronze_tables["bronze.raw_store_master"].values())
    assert len(records) == 2
    assert {r["store_name"] for r in records} == {"Main Store", "Main Store Renamed"}


def test_failure_after_merge_before_audit_success_and_recovery_retry(tmp_path: Path):
    batch_dir = _stage_batch(tmp_path, [_make_store_row()], batch_id="batch-recover")
    exe = InMemorySparkBatchExecutor(fail_on_audit_success=True)

    with pytest.raises(RuntimeError, match="Simulated audit store failure"):
        process_bronze_batch(
            exe, str(batch_dir), "store_master", "bronze.raw_store_master", "run-1"
        )

    # Delta MERGE succeeded, watermark NOT advanced yet, audit still STARTED
    assert len(exe.bronze_tables["bronze.raw_store_master"]) == 1
    assert "store_master" not in exe.watermarks
    assert exe.audit_log["batch-recover"]["status"] == "STARTED"

    # Recover and retry: MERGE is replay-safe (0 duplicates), audit -> SUCCESS, watermark advances
    exe.fail_on_audit_success = False
    res = process_bronze_batch(
        exe, str(batch_dir), "store_master", "bronze.raw_store_master", "run-2"
    )
    assert res.status == "SUCCESS"
    assert res.committed_rows == 1
    assert len(exe.bronze_tables["bronze.raw_store_master"]) == 1
    assert exe.audit_log["batch-recover"]["status"] == "SUCCESS"
    assert exe.watermarks["store_master"]["last_extract_batch_id"] == "batch-recover"


def test_conflicting_checksum_for_committed_audit_batch_raises(tmp_path: Path):
    batch_dir = _stage_batch(tmp_path, [_make_store_row()], batch_id="batch-conflict")
    exe = InMemorySparkBatchExecutor()
    process_bronze_batch(exe, str(batch_dir), "store_master", "bronze.raw_store_master", "run-1")

    # Simulate another batch with same batch_id but different checksum
    exe.audit_log["batch-conflict"]["parquet_sha256"] = "a" * 64
    with pytest.raises(ConflictingBatchError, match="different checksum"):
        process_bronze_batch(
            exe, str(batch_dir), "store_master", "bronze.raw_store_master", "run-2"
        )


def test_timestamp_ntz_preserved_in_bronze_records(tmp_path: Path):
    dst_ts = datetime(2026, 3, 8, 2, 30, 0)
    batch_dir = _stage_batch(
        tmp_path, [_make_store_row(updated_at=dst_ts)], batch_id="batch-ntz"
    )
    exe = InMemorySparkBatchExecutor()
    process_bronze_batch(exe, str(batch_dir), "store_master", "bronze.raw_store_master", "run-1")

    stored = next(iter(exe.bronze_tables["bronze.raw_store_master"].values()))
    assert stored["source_updated_at"] == dst_ts
    assert stored["source_updated_at"].tzinfo is None
    assert stored["_extracted_at_utc"].tzinfo is not None
    assert stored["_ingested_at_utc"].tzinfo == UTC


def test_failure_after_audit_success_before_watermark_update_and_recovery(tmp_path: Path):
    batch_dir = _stage_batch(tmp_path, [_make_store_row()], batch_id="batch-wm-recover")
    exe = InMemorySparkBatchExecutor(fail_on_watermark_advance=True)

    with pytest.raises(RuntimeError, match="Simulated watermark update failure"):
        process_bronze_batch(
            exe, str(batch_dir), "store_master", "bronze.raw_store_master", "run-1"
        )

    assert len(exe.bronze_tables["bronze.raw_store_master"]) == 1
    assert exe.audit_log["batch-wm-recover"]["status"] == "SUCCESS"
    assert "store_master" not in exe.watermarks

    # Retry repairs the missing watermark without re-merging or duplicating Bronze records
    exe.fail_on_watermark_advance = False
    res = process_bronze_batch(
        exe, str(batch_dir), "store_master", "bronze.raw_store_master", "run-2"
    )
    assert res.skipped_already_committed is True
    assert exe.merge_calls == 1
    assert len(exe.bronze_tables["bronze.raw_store_master"]) == 1
    assert exe.watermarks["store_master"]["last_extract_batch_id"] == "batch-wm-recover"


def test_overlapping_window_with_different_batch_id_succeeds_without_duplicates(tmp_path: Path):
    exe = InMemorySparkBatchExecutor()
    row1 = _make_store_row("Main Store", version=1, updated_at=datetime(2026, 1, 1, 12, 0, 0))
    b1 = _stage_batch(
        tmp_path, [row1], batch_id="batch-overlap-1", watermark_end=datetime(2026, 1, 1, 12, 0, 0)
    )
    res1 = process_bronze_batch(exe, str(b1), "store_master", "bronze.raw_store_master", "run-1")
    assert res1.committed_rows == 1

    # Overlap window with new extract_batch_id containing the exact same already-committed record
    b2 = _stage_batch(
        tmp_path, [row1], batch_id="batch-overlap-2", watermark_end=datetime(2026, 1, 2, 12, 0, 0)
    )
    res2 = process_bronze_batch(exe, str(b2), "store_master", "bronze.raw_store_master", "run-2")
    assert res2.status == "SUCCESS"
    assert res2.deduped_rows == 1
    assert res2.committed_rows == 1
    assert len(exe.bronze_tables["bronze.raw_store_master"]) == 1


def test_mixed_overlap_batch_inserts_only_new_records_and_verifies_all(tmp_path: Path):
    exe = InMemorySparkBatchExecutor()
    row1 = _make_store_row("Main Store", version=1, updated_at=datetime(2026, 1, 1, 12, 0, 0))
    b1 = _stage_batch(
        tmp_path, [row1], batch_id="batch-mix-1", watermark_end=datetime(2026, 1, 1, 12, 0, 0)
    )
    process_bronze_batch(exe, str(b1), "store_master", "bronze.raw_store_master", "run-1")

    row2 = {
        **_make_store_row("Second Store", version=1, updated_at=datetime(2026, 1, 3, 9, 0, 0)),
        "store_id": "STR002",
    }
    b2 = _stage_batch(
        tmp_path,
        [row1, row2],
        batch_id="batch-mix-2",
        watermark_end=datetime(2026, 1, 3, 9, 0, 0),
    )
    res2 = process_bronze_batch(exe, str(b2), "store_master", "bronze.raw_store_master", "run-2")
    assert res2.status == "SUCCESS"
    assert res2.deduped_rows == 2
    assert res2.committed_rows == 2
    assert len(exe.bronze_tables["bronze.raw_store_master"]) == 2
