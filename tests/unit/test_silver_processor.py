from __future__ import annotations

from datetime import UTC, date, datetime
from decimal import Decimal
from typing import Any

import pytest

from lakehouse.silver_processor import (
    compute_pos_amounts,
    compute_signed_quantity,
    process_silver_dataset,
)
from lakehouse.silver_spark_executor import (
    CHECKPOINT_SCHEMA_SPEC,
    QUARANTINE_SCHEMA_SPEC,
    SILVER_RUN_LOG_SCHEMA_SPEC,
    SILVER_SCHEMA_SPECS,
    project_records_to_spec,
)


class InMemorySilverExecutor:
    """In-memory simulator for replay-safe 5-step Silver + Quarantine + Checkpoint tests."""

    KEY_COLS: dict[str, tuple[str, ...]] = {
        "store_master": ("store_id", "source_updated_at", "_record_fingerprint"),
        "product_master": ("product_id", "source_updated_at", "_record_fingerprint"),
        "product_pricing": ("product_id", "effective_from"),
        "inventory_opening_snapshot": ("snapshot_date", "store_id", "product_id"),
        "inventory_movements": ("movement_id",),
        "pos_sales": ("transaction_id", "line_number"),
    }

    def __init__(
        self,
        fail_on_quarantine: bool = False,
        fail_on_checkpoint: bool = False,
        fail_on_audit_success: bool = False,
    ):
        self.bronze: dict[str, list[dict[str, Any]]] = {}
        self.bronze_audit: list[dict[str, Any]] = []
        self.silver: dict[str, dict[tuple[Any, ...], dict[str, Any]]] = {}
        self.quarantine: dict[tuple[str, str, str], dict[str, Any]] = {}
        self.checkpoints: dict[str, dict[str, Any]] = {}
        self.run_logs: dict[str, dict[str, Any]] = {}
        self.fail_on_quarantine = fail_on_quarantine
        self.fail_on_checkpoint = fail_on_checkpoint
        self.fail_on_audit_success = fail_on_audit_success

    def get_checkpoint(
        self, checkpoint_table: str, dataset_name: str
    ) -> tuple[datetime, str] | None:
        rec = self.checkpoints.get(dataset_name)
        if not rec:
            return None
        return (rec["last_ingested_at_utc"], rec["last_bronze_record_id"])

    def get_checkpoint_record(
        self, checkpoint_table: str, dataset_name: str
    ) -> dict[str, Any] | None:
        return self.checkpoints.get(dataset_name)

    def get_stale_started_runs(
        self, run_log_table: str, dataset_name: str
    ) -> list[dict[str, Any]]:
        return [
            dict(r)
            for r in self.run_logs.values()
            if r["dataset_name"] == dataset_name and r["status"] == "STARTED"
        ]

    def read_bronze_chunk(
        self,
        bronze_table: str,
        after_cursor: tuple[datetime, str] | None,
        audit_table: str | None = None,
        chunk_size: int = 10000,
    ) -> list[dict[str, Any]]:
        rows = list(self.bronze.get(bronze_table, []))
        if self.bronze_audit:
            # Distinct SUCCESS extract_batch_ids (never multiply rows if duplicate audit rows exist)
            success_ids = {
                a["extract_batch_id"] for a in self.bronze_audit if a["status"] == "SUCCESS"
            }
            rows = [r for r in rows if r["_extract_batch_id"] in success_ids]
        if after_cursor is not None:
            rows = [
                r for r in rows if (r["_ingested_at_utc"], r["_bronze_record_id"]) > after_cursor
            ]
        rows.sort(key=lambda r: (r["_ingested_at_utc"], r["_bronze_record_id"]))
        return rows[:chunk_size] if chunk_size > 0 else rows

    def get_existing_dimension_keys(self, dim_table: str, key_col: str, keys: set[str]) -> set[str]:
        rows = self.silver.get(dim_table, {}).values()
        return {r[key_col] for r in rows if r[key_col] in keys}

    def get_existing_silver_records(
        self, silver_table: str, key_cols: list[str], keys: list[tuple[Any, ...]]
    ) -> dict[tuple[Any, ...], dict[str, Any]]:
        tbl = self.silver.get(silver_table, {})
        key_set = set(keys)
        return {
            tuple(r[c] for c in key_cols): r
            for r in tbl.values()
            if tuple(r[c] for c in key_cols) in key_set
        }

    def get_existing_scd2_timeline(
        self, dim_table: str, entity_col: str, entity_ids: set[str]
    ) -> dict[str, list[dict[str, Any]]]:
        grouped: dict[str, list[dict[str, Any]]] = {}
        for r in self.silver.get(dim_table, {}).values():
            if r[entity_col] in entity_ids:
                grouped.setdefault(r[entity_col], []).append(r)
        return grouped

    def get_existing_pricing(
        self, pricing_table: str, product_ids: set[str]
    ) -> dict[str, list[dict[str, Any]]]:
        return self.get_existing_scd2_timeline(pricing_table, "product_id", product_ids)

    def merge_silver_records(
        self,
        silver_table: str,
        dataset_name: str,
        records: list[dict[str, Any]],
    ) -> None:
        tbl = self.silver.setdefault(silver_table, {})
        cols = self.KEY_COLS[dataset_name]
        for r in records:
            tbl[tuple(r[c] for c in cols)] = dict(r)

    def merge_quarantine_records(
        self,
        quarantine_table: str,
        records: list[dict[str, Any]],
    ) -> None:
        if self.fail_on_quarantine:
            raise RuntimeError("Simulated quarantine write failure")
        for r in records:
            key = (r["bronze_record_id"], r["dataset_name"], r["rule_code"])
            if key not in self.quarantine:
                self.quarantine[key] = dict(r)

    def advance_checkpoint(
        self,
        checkpoint_table: str,
        dataset_name: str,
        last_ingested_at_utc: datetime,
        last_bronze_record_id: str,
        rows_processed: int,
        updated_at_utc: datetime,
    ) -> None:
        if self.fail_on_checkpoint:
            raise RuntimeError("Simulated checkpoint advancement failure")
        self.checkpoints[dataset_name] = {
            "dataset_name": dataset_name,
            "last_ingested_at_utc": last_ingested_at_utc,
            "last_bronze_record_id": last_bronze_record_id,
            "rows_processed": rows_processed,
            "updated_at_utc": updated_at_utc,
        }

    def upsert_silver_run_log(self, run_log_table: str, record: dict[str, Any]) -> None:
        if self.fail_on_audit_success and record["status"] in ("SUCCESS", "FAILED"):
            raise RuntimeError("Simulated audit store outage after checkpoint advancement")
        self.run_logs[record["silver_run_id"]] = dict(record)


def _bronze_meta(bid: str, rec_hash: str, ingested_at: datetime) -> dict[str, Any]:
    return {
        "_bronze_record_id": bid,
        "_source_system": "TEST",
        "_source_schema": "test",
        "_source_table": "test",
        "_extract_batch_id": "batch-1",
        "_ingest_run_id": "run-1",
        "_record_hash": rec_hash,
        "_ingested_at_utc": ingested_at,
    }


def _seed_store_and_product(exe: InMemorySilverExecutor) -> None:
    ts = datetime(2026, 1, 1, 0, 0, 0)
    ing = datetime(2026, 1, 1, 0, 5, 0, tzinfo=UTC)
    exe.bronze["bronze.raw_store_master"] = [
        {
            "store_id": "STR001",
            "store_name": "Main",
            "region": "North",
            "city": "Metro",
            "province": None,
            "store_type": "MALL",
            "opening_date": date(2020, 1, 1),
            "store_status": "ACTIVE",
            "source_updated_at": ts,
            "source_version": 1,
            **_bronze_meta("b-store-1", "h-store-1", ing),
        }
    ]
    exe.bronze["bronze.raw_product_master"] = [
        {
            "product_id": "PRD00001",
            "product_name": "Widget",
            "category_id": "CAT1",
            "category_name": "General",
            "brand": "Acme",
            "unit_of_measure": "EA",
            "product_status": "ACTIVE",
            "source_updated_at": ts,
            "source_version": 1,
            **_bronze_meta("b-prod-1", "h-prod-1", ing),
        }
    ]
    process_silver_dataset(
        exe, "store_master", "bronze.raw_store_master", "retail_lakehouse.silver.dim_store_history"
    )
    process_silver_dataset(
        exe,
        "product_master",
        "bronze.raw_product_master",
        "retail_lakehouse.silver.dim_product_history",
    )


def test_scd2_gapless_chaining_and_conflict_quarantine():
    exe = InMemorySilverExecutor()
    t1 = datetime(2026, 1, 1, 0, 0, 0)
    t2 = datetime(2026, 2, 1, 9, 0, 0)
    ing1 = datetime(2026, 1, 1, 0, 5, 0, tzinfo=UTC)
    ing2 = datetime(2026, 2, 1, 9, 5, 0, tzinfo=UTC)

    exe.bronze["bronze.raw_store_master"] = [
        {
            "store_id": "STR001",
            "store_name": "Main",
            "region": "North",
            "city": "Metro",
            "province": None,
            "store_type": "MALL",
            "opening_date": date(2020, 1, 1),
            "store_status": "ACTIVE",
            "source_updated_at": t1,
            "source_version": 1,
            **_bronze_meta("b1", "h1", ing1),
        },
        {
            "store_id": "STR001",
            "store_name": "Main Renamed",
            "region": "North",
            "city": "Metro",
            "province": None,
            "store_type": "MALL",
            "opening_date": date(2020, 1, 1),
            "store_status": "ACTIVE",
            "source_updated_at": t2,
            "source_version": 2,
            **_bronze_meta("b2", "h2", ing2),
        },
        {
            "store_id": "STR001",
            "store_name": "Conflicting v2",
            "region": "North",
            "city": "Metro",
            "province": None,
            "store_type": "MALL",
            "opening_date": date(2020, 1, 1),
            "store_status": "ACTIVE",
            "source_updated_at": t2,
            "source_version": 2,
            **_bronze_meta("b3", "h2-conflict", ing2),
        },
    ]

    res = process_silver_dataset(
        exe, "store_master", "bronze.raw_store_master", "silver.dim_store_history"
    )
    assert res.records_quarantined == 1
    rows = sorted(
        exe.silver["silver.dim_store_history"].values(), key=lambda r: r["source_version"]
    )
    assert len(rows) == 2
    assert (
        rows[0]["effective_from"] == t1
        and rows[0]["effective_to"] == t2
        and rows[0]["is_current"] is False
    )
    assert (
        rows[1]["effective_from"] == t2
        and rows[1]["effective_to"] is None
        and rows[1]["is_current"] is True
    )


def test_pricing_overlap_is_quarantined():
    exe = InMemorySilverExecutor()
    _seed_store_and_product(exe)
    ing = datetime(2026, 1, 1, 0, 10, 0, tzinfo=UTC)
    exe.bronze["bronze.raw_product_pricing"] = [
        {
            "product_id": "PRD00001",
            "unit_price": Decimal("100.00"),
            "effective_from": datetime(2026, 1, 1, 0, 0),
            "effective_to": datetime(2026, 2, 1, 0, 0),
            "source_updated_at": datetime(2026, 1, 1, 0, 0),
            "source_version": 1,
            **_bronze_meta("p1", "hp1", ing),
        },
        {
            "product_id": "PRD00001",
            "unit_price": Decimal("110.00"),
            "effective_from": datetime(2026, 1, 15, 0, 0),
            "effective_to": None,
            "source_updated_at": datetime(2026, 1, 15, 0, 0),
            "source_version": 2,
            **_bronze_meta("p2", "hp2", ing),
        },
    ]
    res = process_silver_dataset(
        exe, "product_pricing", "bronze.raw_product_pricing", "silver.dim_product_pricing"
    )
    assert res.records_loaded == 1
    assert res.records_quarantined == 1
    assert any(q["rule_code"] == "OVERLAPPING_EFFECTIVE_RANGE" for q in exe.quarantine.values())


def test_inventory_movement_sign_conventions_and_pos_round_half_even():
    assert compute_signed_quantity("RECEIPT", Decimal("10.00")) == Decimal("10.00")
    assert compute_signed_quantity("RETURN", Decimal("2.00")) == Decimal("2.00")
    assert compute_signed_quantity("SALE", Decimal("5.00")) == Decimal("-5.00")
    assert compute_signed_quantity("ADJUSTMENT", Decimal("-3.50")) == Decimal("-3.50")

    # 1.005 * 10.01? Use 0.005 -> rounds half-even to 0.00, 0.015 -> rounds half-even to 0.02
    gross_even_down, _ = compute_pos_amounts(Decimal("0.50"), Decimal("0.01"), Decimal("0.00"))
    gross_even_up, _ = compute_pos_amounts(Decimal("0.50"), Decimal("0.03"), Decimal("0.00"))
    assert gross_even_down == Decimal("0.00")
    assert gross_even_up == Decimal("0.02")


def test_five_step_recovery_when_quarantine_or_checkpoint_fails():
    exe = InMemorySilverExecutor(fail_on_quarantine=True)
    _seed_store_and_product(exe)
    ing = datetime(2026, 1, 2, 0, 0, 0, tzinfo=UTC)
    exe.bronze["bronze.raw_pos_sales"] = [
        {
            "transaction_id": "TXN-1",
            "line_number": 1,
            "store_id": "STR001",
            "product_id": "PRD00001",
            "customer_id": None,
            "quantity": Decimal("2.00"),
            "unit_price": Decimal("50.00"),
            "discount_amount": Decimal("5.00"),
            "status": "COMPLETED",
            "transaction_timestamp": datetime(2026, 1, 2, 10, 0),
            "source_updated_at": datetime(2026, 1, 2, 10, 0),
            "source_version": 1,
            "source_event_id": None,
            **_bronze_meta("pos-1", "hpos1", ing),
        },
        {
            "transaction_id": "TXN-2",
            "line_number": 1,
            "store_id": "MISSING",
            "product_id": "PRD00001",
            "customer_id": None,
            "quantity": Decimal("1.00"),
            "unit_price": Decimal("50.00"),
            "discount_amount": Decimal("0.00"),
            "status": "COMPLETED",
            "transaction_timestamp": datetime(2026, 1, 2, 10, 0),
            "source_updated_at": datetime(2026, 1, 2, 10, 0),
            "source_version": 1,
            "source_event_id": None,
            **_bronze_meta("pos-2", "hpos2", ing),
        },
    ]

    # Run 1: Silver MERGE succeeds, Quarantine fails -> Checkpoint NOT advanced
    with pytest.raises(RuntimeError, match="quarantine"):
        process_silver_dataset(exe, "pos_sales", "bronze.raw_pos_sales", "silver.fact_pos_sales")
    assert len(exe.silver["silver.fact_pos_sales"]) == 1
    assert len(exe.quarantine) == 0
    assert "pos_sales" not in exe.checkpoints

    # Run 2: Quarantine fixed, Checkpoint fails -> Quarantine repaired, still no Checkpoint
    exe.fail_on_quarantine = False
    exe.fail_on_checkpoint = True
    with pytest.raises(RuntimeError, match="checkpoint"):
        process_silver_dataset(exe, "pos_sales", "bronze.raw_pos_sales", "silver.fact_pos_sales")
    assert len(exe.silver["silver.fact_pos_sales"]) == 1
    assert len(exe.quarantine) == 1
    assert "pos_sales" not in exe.checkpoints

    # Run 3: Checkpoint succeeds -> zero duplicates in Silver or Quarantine
    exe.fail_on_checkpoint = False
    res = process_silver_dataset(exe, "pos_sales", "bronze.raw_pos_sales", "silver.fact_pos_sales")
    assert res.status == "SUCCESS"
    assert len(exe.silver["silver.fact_pos_sales"]) == 1
    assert len(exe.quarantine) == 1
    assert "pos_sales" in exe.checkpoints


def test_explicit_schemas_preserve_timestamp_ntz_utc_and_nullable_columns():
    # Verify business timestamps are timestamp_ntz and operational timestamps are UTC timestamp
    store_spec = dict((c, (t, n)) for c, t, n in SILVER_SCHEMA_SPECS["store_master"])
    assert store_spec["source_updated_at"] == ("timestamp_ntz", False)
    assert store_spec["effective_from"] == ("timestamp_ntz", False)
    assert store_spec["effective_to"] == ("timestamp_ntz", True)
    assert store_spec["province"] == ("string", True)
    assert store_spec["_silver_processed_at"] == ("timestamp", False)

    pos_spec = dict((c, (t, n)) for c, t, n in SILVER_SCHEMA_SPECS["pos_sales"])
    assert pos_spec["transaction_timestamp"] == ("timestamp_ntz", False)
    assert pos_spec["customer_id"] == ("string", True)

    q_spec = dict((c, (t, n)) for c, t, n in QUARANTINE_SCHEMA_SPEC)
    assert q_spec["quarantined_at_utc"] == ("timestamp", False)

    c_spec = dict((c, (t, n)) for c, t, n in CHECKPOINT_SCHEMA_SPEC)
    assert c_spec["last_ingested_at_utc"] == ("timestamp", True)
    assert c_spec["updated_at_utc"] == ("timestamp", False)

    r_spec = dict((c, (t, n)) for c, t, n in SILVER_RUN_LOG_SCHEMA_SPEC)
    assert r_spec["error_message"] == ("string", True)
    assert r_spec["started_at_utc"] == ("timestamp", False)
    assert r_spec["completed_at_utc"] == ("timestamp", True)

    # All-None nullable fields project cleanly without dropping columns
    projected = project_records_to_spec(
        [{"store_id": "STR001", "province": None, "effective_to": None}],
        SILVER_SCHEMA_SPECS["store_master"],
    )
    assert projected[0]["province"] is None
    assert projected[0]["effective_to"] is None


def test_bronze_success_audit_filter_and_duplicate_audit_rows():
    exe = InMemorySilverExecutor()
    ts = datetime(2026, 1, 1, 0, 0, 0)
    ing = datetime(2026, 1, 1, 0, 5, 0, tzinfo=UTC)
    exe.bronze_audit = [
        {"extract_batch_id": "b-ok", "status": "SUCCESS"},
        {"extract_batch_id": "b-ok", "status": "SUCCESS"},  # duplicate audit row
        {"extract_batch_id": "b-started", "status": "STARTED"},
        {"extract_batch_id": "b-failed", "status": "FAILED"},
    ]
    exe.bronze["bronze.raw_store_master"] = [
        {
            "store_id": "STR001",
            "store_name": "Valid Store",
            "region": "North",
            "city": "Metro",
            "province": None,
            "store_type": "MALL",
            "opening_date": date(2020, 1, 1),
            "store_status": "ACTIVE",
            "source_updated_at": ts,
            "source_version": 1,
            **_bronze_meta("rec-1", "h1", ing),
            "_extract_batch_id": "b-ok",
        },
        {
            "store_id": "STR002",
            "store_name": "Started Store",
            "region": "North",
            "city": "Metro",
            "province": None,
            "store_type": "MALL",
            "opening_date": date(2020, 1, 1),
            "store_status": "ACTIVE",
            "source_updated_at": ts,
            "source_version": 1,
            **_bronze_meta("rec-2", "h2", ing),
            "_extract_batch_id": "b-started",
        },
        {
            "store_id": "STR003",
            "store_name": "Failed Store",
            "region": "North",
            "city": "Metro",
            "province": None,
            "store_type": "MALL",
            "opening_date": date(2020, 1, 1),
            "store_status": "ACTIVE",
            "source_updated_at": ts,
            "source_version": 1,
            **_bronze_meta("rec-3", "h3", ing),
            "_extract_batch_id": "b-failed",
        },
    ]

    res = process_silver_dataset(
        exe, "store_master", "bronze.raw_store_master", "silver.dim_store_history"
    )
    assert res.records_read == 1
    assert res.records_loaded == 1
    assert len(exe.silver["silver.dim_store_history"]) == 1


def test_conflicting_snapshot_timestamp_is_quarantined_and_newer_replaces():
    exe = InMemorySilverExecutor()
    _seed_store_and_product(exe)
    ts1 = datetime(2026, 1, 1, 0, 0, 0)
    ts2 = datetime(2026, 1, 2, 0, 0, 0)
    ing1 = datetime(2026, 1, 1, 0, 10, 0, tzinfo=UTC)
    ing2 = datetime(2026, 1, 2, 0, 10, 0, tzinfo=UTC)

    exe.bronze["bronze.raw_inventory_opening_snapshot"] = [
        {
            "snapshot_id": "SNAP-1",
            "snapshot_date": date(2026, 1, 1),
            "store_id": "STR001",
            "product_id": "PRD00001",
            "opening_quantity": Decimal("100.00"),
            "source_updated_at": ts1,
            **_bronze_meta("s1", "hs1", ing1),
        },
        {
            "snapshot_id": "SNAP-1-CONFLICT",
            "snapshot_date": date(2026, 1, 1),
            "store_id": "STR001",
            "product_id": "PRD00001",
            "opening_quantity": Decimal("150.00"),
            "source_updated_at": ts1,  # equal timestamp, different snapshot_id -> quarantine!
            **_bronze_meta("s2", "hs2", ing1),
        },
        {
            "snapshot_id": "SNAP-2",
            "snapshot_date": date(2026, 1, 1),
            "store_id": "STR001",
            "product_id": "PRD00001",
            "opening_quantity": Decimal("200.00"),
            "source_updated_at": ts2,  # genuinely newer -> replaces non-additively
            **_bronze_meta("s3", "hs3", ing2),
        },
    ]

    res = process_silver_dataset(
        exe,
        "inventory_opening_snapshot",
        "bronze.raw_inventory_opening_snapshot",
        "silver.fact_inventory_opening_snapshot",
    )
    assert res.records_quarantined == 1
    assert any(q["rule_code"] == "CONFLICTING_SNAPSHOT_TIMESTAMP" for q in exe.quarantine.values())
    stored = next(iter(exe.silver["silver.fact_inventory_opening_snapshot"].values()))
    assert stored["snapshot_id"] == "SNAP-2"
    assert stored["opening_quantity"] == Decimal("200.00")


def test_failed_run_preserves_records_read_and_reconciles_stale_started_run():
    exe = InMemorySilverExecutor(fail_on_quarantine=True)
    _seed_store_and_product(exe)
    ing = datetime(2026, 1, 2, 0, 0, 0, tzinfo=UTC)
    exe.bronze["bronze.raw_pos_sales"] = [
        {
            "transaction_id": "TXN-BAD",
            "line_number": 1,
            "store_id": "MISSING",
            "product_id": "PRD00001",
            "customer_id": None,
            "quantity": Decimal("1.00"),
            "unit_price": Decimal("10.00"),
            "discount_amount": Decimal("0.00"),
            "status": "COMPLETED",
            "transaction_timestamp": datetime(2026, 1, 2, 10, 0),
            "source_updated_at": datetime(2026, 1, 2, 10, 0),
            "source_version": 1,
            "source_event_id": None,
            **_bronze_meta("pos-bad", "hb", ing),
        }
    ]

    with pytest.raises(RuntimeError, match="quarantine"):
        process_silver_dataset(
            exe,
            "pos_sales",
            "bronze.raw_pos_sales",
            "silver.fact_pos_sales",
            silver_run_id="run-fail-read",
        )
    assert exe.run_logs["run-fail-read"]["status"] == "FAILED"
    assert exe.run_logs["run-fail-read"]["records_read"] == 1
    assert exe.run_logs["run-fail-read"]["records_quarantined"] == 1

    # Now test checkpoint-success / audit-failure recovery (run log left STARTED)
    exe.fail_on_quarantine = False
    exe.fail_on_audit_success = True
    with pytest.raises(RuntimeError, match="audit store outage"):
        process_silver_dataset(
            exe,
            "pos_sales",
            "bronze.raw_pos_sales",
            "silver.fact_pos_sales",
            silver_run_id="run-stale-started",
        )
    assert exe.run_logs["run-stale-started"]["status"] == "STARTED"
    assert "pos_sales" in exe.checkpoints

    # Next run reconciles the stale STARTED run to SUCCESS without duplicating data
    exe.fail_on_audit_success = False
    res = process_silver_dataset(
        exe,
        "pos_sales",
        "bronze.raw_pos_sales",
        "silver.fact_pos_sales",
        silver_run_id="run-next",
    )
    assert res.records_read == 0
    assert exe.run_logs["run-stale-started"]["status"] == "SUCCESS"
    assert len(exe.quarantine) == 1


def test_chunk_boundary_and_replay_no_skips_or_duplicates():
    exe = InMemorySilverExecutor()
    ts = datetime(2026, 1, 1, 0, 0, 0)
    exe.bronze["bronze.raw_store_master"] = [
        {
            "store_id": f"STR00{i}",
            "store_name": f"Store {i}",
            "region": "North",
            "city": "Metro",
            "province": None,
            "store_type": "MALL",
            "opening_date": date(2020, 1, 1),
            "store_status": "ACTIVE",
            "source_updated_at": ts,
            "source_version": 1,
            **_bronze_meta(f"b-{i}", f"h-{i}", datetime(2026, 1, 1, 0, i, 0, tzinfo=UTC)),
        }
        for i in range(1, 6)
    ]

    r1 = process_silver_dataset(
        exe, "store_master", "bronze.raw_store_master", "silver.dim_store_history", chunk_size=2
    )
    r2 = process_silver_dataset(
        exe, "store_master", "bronze.raw_store_master", "silver.dim_store_history", chunk_size=2
    )
    r3 = process_silver_dataset(
        exe, "store_master", "bronze.raw_store_master", "silver.dim_store_history", chunk_size=2
    )
    r4 = process_silver_dataset(
        exe, "store_master", "bronze.raw_store_master", "silver.dim_store_history", chunk_size=2
    )

    assert (r1.records_read, r2.records_read, r3.records_read, r4.records_read) == (2, 2, 1, 0)
    assert len(exe.silver["silver.dim_store_history"]) == 5
