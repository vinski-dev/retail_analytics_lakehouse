from __future__ import annotations

import json
import uuid
from dataclasses import dataclass
from datetime import UTC, date, datetime
from decimal import Decimal
from typing import Any, Protocol

DATASET_ORDER: tuple[str, ...] = (
    "store_master",
    "product_master",
    "product_pricing",
    "inventory_opening_snapshot",
    "inventory_movements",
    "pos_sales",
)

ALLOWED_STORE_TYPES = {"MALL", "STANDALONE", "WAREHOUSE"}
ALLOWED_STATUSES = {"ACTIVE", "INACTIVE"}
ALLOWED_POS_STATUSES = {"COMPLETED", "PENDING", "CANCELLED"}
ALLOWED_MOVEMENT_TYPES = {"RECEIPT", "SALE", "RETURN", "ADJUSTMENT"}


class SilverExecutor(Protocol):
    """Abstraction over Spark/Delta operations for Silver, Quarantine, and Checkpoints."""

    def get_checkpoint(
        self, checkpoint_table: str, dataset_name: str
    ) -> tuple[datetime, str] | None: ...

    def read_bronze_chunk(
        self,
        bronze_table: str,
        after_cursor: tuple[datetime, str] | None,
        audit_table: str | None = None,
        chunk_size: int = 10000,
    ) -> list[dict[str, Any]]: ...

    def get_existing_dimension_keys(
        self, dim_table: str, key_col: str, keys: set[str]
    ) -> set[str]: ...

    def get_existing_silver_records(
        self, silver_table: str, key_cols: list[str], keys: list[tuple[Any, ...]]
    ) -> dict[tuple[Any, ...], dict[str, Any]]: ...

    def get_existing_scd2_timeline(
        self, dim_table: str, entity_col: str, entity_ids: set[str]
    ) -> dict[str, list[dict[str, Any]]]: ...

    def get_existing_pricing(
        self, pricing_table: str, product_ids: set[str]
    ) -> dict[str, list[dict[str, Any]]]: ...

    def merge_silver_records(
        self,
        silver_table: str,
        dataset_name: str,
        records: list[dict[str, Any]],
    ) -> None: ...

    def merge_quarantine_records(
        self,
        quarantine_table: str,
        records: list[dict[str, Any]],
    ) -> None: ...

    def advance_checkpoint(
        self,
        checkpoint_table: str,
        dataset_name: str,
        last_ingested_at_utc: datetime,
        last_bronze_record_id: str,
        rows_processed: int,
        updated_at_utc: datetime,
    ) -> None: ...

    def upsert_silver_run_log(self, run_log_table: str, record: dict[str, Any]) -> None: ...

    def get_stale_started_runs(
        self, run_log_table: str, dataset_name: str
    ) -> list[dict[str, Any]]: ...

    def get_checkpoint_record(
        self, checkpoint_table: str, dataset_name: str
    ) -> dict[str, Any] | None: ...


@dataclass(frozen=True)
class SilverRunResult:
    silver_run_id: str
    dataset_name: str
    status: str
    records_read: int
    records_loaded: int
    records_quarantined: int
    records_skipped: int


def compute_signed_quantity(movement_type: str, quantity: Decimal) -> Decimal:
    """Apply Silver sign convention: RECEIPT/RETURN (+), SALE (-), ADJUSTMENT (signed)."""

    if movement_type in ("RECEIPT", "RETURN"):
        return quantity
    if movement_type == "SALE":
        return -quantity
    return quantity


def compute_pos_amounts(
    quantity: Decimal, unit_price: Decimal, discount_amount: Decimal
) -> tuple[Decimal, Decimal]:
    """
    Compute gross and net line amounts using ROUND_HALF_EVEN (banker's rounding)
    matching the validated PostgreSQL Silver implementation (0.0086 rounding delta).
    """

    gross = (quantity * unit_price).quantize(Decimal("0.01"))
    net = (gross - discount_amount).quantize(Decimal("0.01"))
    return gross, net


def _intervals_overlap(
    a_start: datetime, a_end: datetime | None, b_start: datetime, b_end: datetime | None
) -> bool:
    return (a_end is None or b_start < a_end) and (b_end is None or a_start < b_end)


def _is_nonblank(val: Any) -> bool:
    return val is not None and (not isinstance(val, str) or bool(val.strip()))


def _check_naive_ts(val: Any, field: str) -> str | None:
    if not isinstance(val, datetime):
        return f"Expected datetime for '{field}'"
    if val.tzinfo is not None:
        return f"Timezone-aware datetime not allowed for '{field}'"
    return None


def _make_rejection(
    rec: dict[str, Any],
    dataset_name: str,
    key_cols: list[str],
    rule_code: str,
    reason: str,
    silver_run_id: str,
    now_utc: datetime,
) -> dict[str, Any]:
    key_payload = {k: str(rec.get(k)) for k in key_cols}
    safe_payload = {
        k: (
            v.isoformat()
            if isinstance(v, (datetime, date))
            else str(v)
            if isinstance(v, Decimal)
            else v
        )
        for k, v in rec.items()
        if not k.startswith("_")
    }
    return {
        "quarantine_id": str(uuid.uuid4()),
        "silver_run_id": silver_run_id,
        "bronze_record_id": rec["_bronze_record_id"],
        "dataset_name": dataset_name,
        "source_system": rec["_source_system"],
        "source_schema": rec["_source_schema"],
        "source_table": rec["_source_table"],
        "source_record_key": json.dumps(key_payload, sort_keys=True),
        "record_fingerprint": rec["_record_hash"],
        "rule_code": rule_code,
        "error_reason": reason,
        "record_payload": json.dumps(safe_payload, sort_keys=True),
        "quarantined_at_utc": now_utc,
    }


def validate_record_rules(dataset_name: str, rec: dict[str, Any]) -> tuple[str, str] | None:
    """Validate contract schema & business rules; return (rule_code, reason) or None."""

    ts_fields = {
        "store_master": ["source_updated_at"],
        "product_master": ["source_updated_at"],
        "product_pricing": ["effective_from", "source_updated_at"],
        "inventory_opening_snapshot": ["source_updated_at"],
        "inventory_movements": ["movement_timestamp", "source_updated_at"],
        "pos_sales": ["transaction_timestamp", "source_updated_at"],
    }[dataset_name]

    for tf in ts_fields:
        err = _check_naive_ts(rec.get(tf), tf)
        if err:
            return ("TIMEZONE_NOT_ALLOWED" if "Timezone-aware" in err else "INVALID_TIMESTAMP", err)

    if dataset_name == "product_pricing" and rec.get("effective_to") is not None:
        err = _check_naive_ts(rec["effective_to"], "effective_to")
        if err:
            return ("TIMEZONE_NOT_ALLOWED" if "Timezone-aware" in err else "INVALID_TIMESTAMP", err)
        if rec["effective_to"] <= rec["effective_from"]:
            return ("INVALID_EFFECTIVE_RANGE", "effective_to must be > effective_from")

    if dataset_name == "store_master":
        for req in ("store_id", "store_name", "region", "city", "store_type", "store_status"):
            if not _is_nonblank(rec.get(req)):
                return ("BLANK_REQUIRED_FIELD", f"Field '{req}' cannot be blank")
        if rec["store_type"] not in ALLOWED_STORE_TYPES:
            return ("INVALID_ALLOWED_VALUE", f"Invalid store_type '{rec['store_type']}'")
        if rec["store_status"] not in ALLOWED_STATUSES:
            return ("INVALID_ALLOWED_VALUE", f"Invalid store_status '{rec['store_status']}'")
        if rec.get("source_version") is not None and rec["source_version"] <= 0:
            return ("NON_POSITIVE_VALUE", "source_version must be > 0")

    elif dataset_name == "product_master":
        for req in (
            "product_id",
            "product_name",
            "category_id",
            "category_name",
            "unit_of_measure",
            "product_status",
        ):
            if not _is_nonblank(rec.get(req)):
                return ("BLANK_REQUIRED_FIELD", f"Field '{req}' cannot be blank")
        if rec["product_status"] not in ALLOWED_STATUSES:
            return ("INVALID_ALLOWED_VALUE", f"Invalid product_status '{rec['product_status']}'")
        if rec.get("source_version") is not None and rec["source_version"] <= 0:
            return ("NON_POSITIVE_VALUE", "source_version must be > 0")

    elif dataset_name == "product_pricing":
        if not _is_nonblank(rec.get("product_id")):
            return ("BLANK_REQUIRED_FIELD", "Field 'product_id' cannot be blank")
        if Decimal(str(rec["unit_price"])) <= 0:
            return ("NON_POSITIVE_VALUE", "unit_price must be > 0")
        if rec.get("source_version") is None or rec["source_version"] <= 0:
            return ("NON_POSITIVE_VALUE", "source_version must be > 0")

    elif dataset_name == "inventory_opening_snapshot":
        for req in ("snapshot_id", "store_id", "product_id"):
            if not _is_nonblank(rec.get(req)):
                return ("BLANK_REQUIRED_FIELD", f"Field '{req}' cannot be blank")
        if Decimal(str(rec["opening_quantity"])) < 0:
            return ("NEGATIVE_VALUE", "opening_quantity must be >= 0")

    elif dataset_name == "inventory_movements":
        for req in ("movement_id", "store_id", "product_id", "movement_type"):
            if not _is_nonblank(rec.get(req)):
                return ("BLANK_REQUIRED_FIELD", f"Field '{req}' cannot be blank")
        if rec["movement_type"] not in ALLOWED_MOVEMENT_TYPES:
            return ("INVALID_ALLOWED_VALUE", f"Invalid movement_type '{rec['movement_type']}'")
        if Decimal(str(rec["quantity"])) == 0:
            return ("ZERO_QUANTITY", "quantity cannot be 0")

    elif dataset_name == "pos_sales":
        for req in ("transaction_id", "store_id", "product_id", "status"):
            if not _is_nonblank(rec.get(req)):
                return ("BLANK_REQUIRED_FIELD", f"Field '{req}' cannot be blank")
        if rec["line_number"] <= 0:
            return ("NON_POSITIVE_VALUE", "line_number must be > 0")
        qty = Decimal(str(rec["quantity"]))
        price = Decimal(str(rec["unit_price"]))
        disc = Decimal(str(rec["discount_amount"]))
        if qty <= 0:
            return ("NON_POSITIVE_VALUE", "quantity must be > 0")
        if price < 0:
            return ("NEGATIVE_VALUE", "unit_price must be >= 0")
        if disc < 0 or disc > qty * price:
            return ("INVALID_DISCOUNT", "discount_amount must be in [0, quantity * unit_price]")
        if rec["status"] not in ALLOWED_POS_STATUSES:
            return ("INVALID_ALLOWED_VALUE", f"Invalid POS status '{rec['status']}'")

    return None


def _is_newer_version(
    new_sv: int | None, new_ts: datetime, cur_sv: int | None, cur_ts: datetime
) -> bool:
    if new_sv is not None and cur_sv is not None and new_sv != cur_sv:
        return new_sv > cur_sv
    return new_ts > cur_ts


def _is_same_version(
    new_sv: int | None, new_ts: datetime, cur_sv: int | None, cur_ts: datetime
) -> bool:
    if new_sv is not None and cur_sv is not None:
        return new_sv == cur_sv
    return new_ts == cur_ts


def _process_scd2_batch(
    executor: SilverExecutor,
    dataset_name: str,
    silver_table: str,
    valid_records: list[dict[str, Any]],
    silver_run_id: str,
    now_utc: datetime,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]], int]:
    entity_col = "store_id" if dataset_name == "store_master" else "product_id"
    sk_col = "store_sk" if dataset_name == "store_master" else "product_sk"
    entity_ids = {r[entity_col] for r in valid_records}
    existing_by_entity = executor.get_existing_scd2_timeline(silver_table, entity_col, entity_ids)

    grouped: dict[str, list[dict[str, Any]]] = {}
    for rec in valid_records:
        grouped.setdefault(rec[entity_col], []).append(rec)

    to_merge: list[dict[str, Any]] = []
    rejections: list[dict[str, Any]] = []
    skipped = 0

    for entity_id, items in grouped.items():
        timeline = [dict(r) for r in existing_by_entity.get(entity_id, [])]
        seen_by_ver = {
            r["source_version"]: r["_record_fingerprint"]
            for r in timeline
            if r.get("source_version") is not None
        }
        seen_by_ts = {r["source_updated_at"]: r["_record_fingerprint"] for r in timeline}

        new_items: list[dict[str, Any]] = []
        for item in items:
            sv = item.get("source_version")
            ts = item["source_updated_at"]
            fp = item["_record_hash"]

            if sv is not None and sv in seen_by_ver:
                if seen_by_ver[sv] == fp:
                    skipped += 1
                else:
                    rejections.append(
                        _make_rejection(
                            item,
                            dataset_name,
                            [entity_col],
                            "CONFLICTING_VERSION_PAYLOAD",
                            f"{entity_col}='{entity_id}' source_version={sv} payload conflict.",
                            silver_run_id,
                            now_utc,
                        )
                    )
                continue
            if sv is None and ts in seen_by_ts:
                if seen_by_ts[ts] == fp:
                    skipped += 1
                else:
                    rejections.append(
                        _make_rejection(
                            item,
                            dataset_name,
                            [entity_col],
                            "CONFLICTING_VERSION_PAYLOAD",
                            f"{entity_col}='{entity_id}' source_updated_at={ts} payload conflict.",
                            silver_run_id,
                            now_utc,
                        )
                    )
                continue

            if sv is not None:
                seen_by_ver[sv] = fp
            seen_by_ts[ts] = fp
            new_items.append(item)

        if not new_items:
            continue

        for item in new_items:
            timeline.append(
                {
                    **{k: v for k, v in item.items() if not k.startswith("_")},
                    sk_col: str(
                        uuid.uuid5(uuid.NAMESPACE_DNS, f"{entity_id}|{item['_bronze_record_id']}")
                    ),
                    "_record_fingerprint": item["_record_hash"],
                    "_bronze_record_id": item["_bronze_record_id"],
                    "_bronze_batch_id": item["_extract_batch_id"],
                    "_bronze_run_id": item["_ingest_run_id"],
                    "_silver_processed_at": now_utc,
                }
            )

        timeline.sort(
            key=lambda r: (
                1 if r.get("source_version") is not None else 0,
                r.get("source_version") or 0,
                r["source_updated_at"],
                r["_bronze_record_id"],
            )
        )
        for idx, row in enumerate(timeline):
            row["effective_from"] = row["source_updated_at"]
            if idx + 1 < len(timeline):
                row["effective_to"] = timeline[idx + 1]["source_updated_at"]
                row["is_current"] = False
            else:
                row["effective_to"] = None
                row["is_current"] = True
            to_merge.append(row)

    return to_merge, rejections, skipped


def _process_pricing_batch(
    executor: SilverExecutor,
    silver_table: str,
    valid_records: list[dict[str, Any]],
    silver_run_id: str,
    now_utc: datetime,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]], int]:
    product_ids = {r["product_id"] for r in valid_records}
    existing = executor.get_existing_pricing(silver_table, product_ids)
    grouped: dict[str, list[dict[str, Any]]] = {}
    for rec in valid_records:
        grouped.setdefault(rec["product_id"], []).append(rec)

    to_merge: list[dict[str, Any]] = []
    rejections: list[dict[str, Any]] = []
    skipped = 0

    for pid, items in grouped.items():
        ex_rows = existing.get(pid, [])
        by_ver = {r["source_version"]: r["_record_fingerprint"] for r in ex_rows}
        by_eff = {r["effective_from"]: r["_record_fingerprint"] for r in ex_rows}
        intervals = [(r["effective_from"], r["effective_to"]) for r in ex_rows]

        items_sorted = sorted(
            items, key=lambda r: (r["source_version"], r["effective_from"], r["_bronze_record_id"])
        )
        for item in items_sorted:
            sv = item["source_version"]
            eff_from = item["effective_from"]
            eff_to = item.get("effective_to")
            fp = item["_record_hash"]

            if sv in by_ver or eff_from in by_eff:
                if by_ver.get(sv) == fp and by_eff.get(eff_from) == fp:
                    skipped += 1
                else:
                    rejections.append(
                        _make_rejection(
                            item,
                            "product_pricing",
                            ["product_id", "effective_from"],
                            "CONFLICTING_VERSION_PAYLOAD",
                            f"Pricing conflict for product_id='{pid}', source_version={sv}.",
                            silver_run_id,
                            now_utc,
                        )
                    )
                continue

            if any(_intervals_overlap(eff_from, eff_to, ex_s, ex_e) for ex_s, ex_e in intervals):
                rejections.append(
                    _make_rejection(
                        item,
                        "product_pricing",
                        ["product_id", "effective_from"],
                        "OVERLAPPING_EFFECTIVE_RANGE",
                        f"Pricing [{eff_from}, {eff_to}) overlaps existing range for '{pid}'.",
                        silver_run_id,
                        now_utc,
                    )
                )
                continue

            by_ver[sv] = fp
            by_eff[eff_from] = fp
            intervals.append((eff_from, eff_to))
            to_merge.append(
                {
                    "pricing_sk": str(
                        uuid.uuid5(uuid.NAMESPACE_DNS, f"{pid}|{sv}|{eff_from.isoformat()}")
                    ),
                    "product_id": pid,
                    "unit_price": Decimal(str(item["unit_price"])),
                    "effective_from": eff_from,
                    "effective_to": eff_to,
                    "source_version": sv,
                    "source_updated_at": item["source_updated_at"],
                    "_bronze_record_id": item["_bronze_record_id"],
                    "_bronze_run_id": item["_ingest_run_id"],
                    "_bronze_batch_id": item["_extract_batch_id"],
                    "_record_fingerprint": fp,
                    "_silver_processed_at": now_utc,
                }
            )

    return to_merge, rejections, skipped


def _process_fact_batch(
    executor: SilverExecutor,
    dataset_name: str,
    silver_table: str,
    valid_records: list[dict[str, Any]],
    silver_run_id: str,
    now_utc: datetime,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]], int]:
    key_cols_map = {
        "inventory_opening_snapshot": ["snapshot_date", "store_id", "product_id"],
        "inventory_movements": ["movement_id"],
        "pos_sales": ["transaction_id", "line_number"],
    }
    key_cols = key_cols_map[dataset_name]
    keys = [tuple(r[k] for k in key_cols) for r in valid_records]
    existing = executor.get_existing_silver_records(silver_table, key_cols, keys)

    to_merge: dict[tuple[Any, ...], dict[str, Any]] = {}
    rejections: list[dict[str, Any]] = []
    skipped = 0

    for item in valid_records:
        key = tuple(item[k] for k in key_cols)
        fp = item["_record_hash"]
        cur = to_merge.get(key) or existing.get(key)

        if cur is not None:
            if dataset_name == "inventory_opening_snapshot":
                if item["snapshot_id"] == cur["snapshot_id"]:
                    if cur["_record_fingerprint"] == fp:
                        skipped += 1
                    else:
                        rejections.append(
                            _make_rejection(
                                item,
                                dataset_name,
                                key_cols,
                                "CONFLICTING_SNAPSHOT_PAYLOAD",
                                f"Opening snapshot conflict for {key}.",
                                silver_run_id,
                                now_utc,
                            )
                        )
                    continue
                if item["source_updated_at"] < cur["source_updated_at"]:
                    skipped += 1
                    continue
                if item["source_updated_at"] == cur["source_updated_at"]:
                    rejections.append(
                        _make_rejection(
                            item,
                            dataset_name,
                            key_cols,
                            "CONFLICTING_SNAPSHOT_TIMESTAMP",
                            f"Opening snapshot {key} snapshot_id='{item['snapshot_id']}' "
                            f"has equal source_updated_at={cur['source_updated_at']} "
                            f"with existing snapshot_id='{cur['snapshot_id']}'.",
                            silver_run_id,
                            now_utc,
                        )
                    )
                    continue
            else:
                if _is_same_version(
                    item.get("source_version"),
                    item["source_updated_at"],
                    cur.get("source_version"),
                    cur["source_updated_at"],
                ):
                    if cur["_record_fingerprint"] == fp:
                        skipped += 1
                    else:
                        rejections.append(
                            _make_rejection(
                                item,
                                dataset_name,
                                key_cols,
                                "CONFLICTING_VERSION_PAYLOAD",
                                f"{dataset_name} version conflict for {key}.",
                                silver_run_id,
                                now_utc,
                            )
                        )
                    continue
                if not _is_newer_version(
                    item.get("source_version"),
                    item["source_updated_at"],
                    cur.get("source_version"),
                    cur["source_updated_at"],
                ):
                    skipped += 1
                    continue

        base = {k: v for k, v in item.items() if not k.startswith("_")}
        if dataset_name == "inventory_movements":
            qty = Decimal(str(item["quantity"]))
            base["quantity"] = qty
            base["signed_quantity"] = compute_signed_quantity(item["movement_type"], qty)
        elif dataset_name == "pos_sales":
            qty = Decimal(str(item["quantity"]))
            price = Decimal(str(item["unit_price"]))
            disc = Decimal(str(item["discount_amount"]))
            gross, net = compute_pos_amounts(qty, price, disc)
            base["quantity"] = qty
            base["unit_price"] = price
            base["discount_amount"] = disc
            base["gross_line_amount"] = gross
            base["net_line_amount"] = net

        to_merge[key] = {
            **base,
            "_bronze_record_id": item["_bronze_record_id"],
            "_bronze_run_id": item["_ingest_run_id"],
            "_bronze_batch_id": item["_extract_batch_id"],
            "_record_fingerprint": fp,
            "_silver_processed_at": now_utc,
        }

    return list(to_merge.values()), rejections, skipped


def reconcile_stale_silver_runs(
    executor: SilverExecutor,
    run_log_table: str,
    checkpoint_table: str,
    dataset_name: str,
) -> int:
    """
    Reconcile stale STARTED silver_run_log rows when checkpoint advancement
    already succeeded before the audit SUCCESS update failed.
    """

    ckpt = executor.get_checkpoint_record(checkpoint_table, dataset_name)
    if ckpt is None or ckpt.get("updated_at_utc") is None:
        return 0

    stale_runs = executor.get_stale_started_runs(run_log_table, dataset_name)
    reconciled = 0
    for run in stale_runs:
        if ckpt["updated_at_utc"] >= run["started_at_utc"]:
            executor.upsert_silver_run_log(
                run_log_table,
                {
                    **run,
                    "status": "SUCCESS",
                    "error_message": "Reconciled after prior checkpoint advancement",
                    "completed_at_utc": ckpt["updated_at_utc"],
                },
            )
            reconciled += 1
    return reconciled


def process_silver_dataset(
    executor: SilverExecutor,
    dataset_name: str,
    bronze_table: str,
    silver_table: str,
    catalog: str = "retail_lakehouse",
    silver_run_id: str | None = None,
    now_utc: datetime | None = None,
    chunk_size: int = 10000,
) -> SilverRunResult:
    """
    Execute the 5-step replay-safe Silver processing sequence:
      1. Read committed Bronze records (audit status = SUCCESS) after Silver checkpoint.
      2. Validate schema/business rules & dimension referential integrity.
      3. MERGE valid records idempotently into Silver.
      4. MERGE rejected records idempotently into Quarantine.
      5. Advance Silver checkpoint only after both writes succeed.
    """

    run_id = silver_run_id or str(uuid.uuid4())
    started_at = now_utc or datetime.now(UTC)
    audit_table = f"{catalog}.audit.ingestion_batch_log"
    checkpoint_table = f"{catalog}.control.silver_checkpoints"
    quarantine_table = f"{catalog}.quarantine.silver_rejected_records"
    run_log_table = f"{catalog}.audit.silver_run_log"

    reconcile_stale_silver_runs(executor, run_log_table, checkpoint_table, dataset_name)

    executor.upsert_silver_run_log(
        run_log_table,
        {
            "silver_run_id": run_id,
            "dataset_name": dataset_name,
            "status": "STARTED",
            "records_read": 0,
            "records_loaded": 0,
            "records_quarantined": 0,
            "records_skipped": 0,
            "error_message": None,
            "started_at_utc": started_at,
            "completed_at_utc": None,
        },
    )

    records_read = 0
    records_loaded = 0
    records_quarantined = 0
    records_skipped = 0

    try:
        cursor = executor.get_checkpoint(checkpoint_table, dataset_name)
        chunk = executor.read_bronze_chunk(
            bronze_table, cursor, audit_table=audit_table, chunk_size=chunk_size
        )
        chunk.sort(key=lambda r: (r["_ingested_at_utc"], r["_bronze_record_id"]))
        records_read = len(chunk)

        if not chunk:
            executor.upsert_silver_run_log(
                run_log_table,
                {
                    "silver_run_id": run_id,
                    "dataset_name": dataset_name,
                    "status": "SUCCESS",
                    "records_read": 0,
                    "records_loaded": 0,
                    "records_quarantined": 0,
                    "records_skipped": 0,
                    "error_message": None,
                    "started_at_utc": started_at,
                    "completed_at_utc": datetime.now(UTC),
                },
            )
            return SilverRunResult(run_id, dataset_name, "SUCCESS", 0, 0, 0, 0)

        key_cols_map = {
            "store_master": ["store_id"],
            "product_master": ["product_id"],
            "product_pricing": ["product_id", "effective_from"],
            "inventory_opening_snapshot": ["snapshot_date", "store_id", "product_id"],
            "inventory_movements": ["movement_id"],
            "pos_sales": ["transaction_id", "line_number"],
        }
        key_cols = key_cols_map[dataset_name]

        valid_records: list[dict[str, Any]] = []
        rejections: list[dict[str, Any]] = []
        for rec in chunk:
            err = validate_record_rules(dataset_name, rec)
            if err is not None:
                rejections.append(
                    _make_rejection(rec, dataset_name, key_cols, err[0], err[1], run_id, started_at)
                )
            else:
                valid_records.append(rec)

        # Referential integrity checks for pricing and facts
        ri_checks: list[tuple[str, str, str]] = []
        if dataset_name in ("inventory_opening_snapshot", "inventory_movements", "pos_sales"):
            ri_checks.append(
                ("store_id", f"{catalog}.silver.dim_store_history", "MISSING_STORE_REFERENCE")
            )
        if dataset_name in (
            "product_pricing",
            "inventory_opening_snapshot",
            "inventory_movements",
            "pos_sales",
        ):
            ri_checks.append(
                ("product_id", f"{catalog}.silver.dim_product_history", "MISSING_PRODUCT_REFERENCE")
            )

        if ri_checks and valid_records:
            existing_keys: dict[str, set[str]] = {}
            for col, dim_tbl, _ in ri_checks:
                vals = {r[col] for r in valid_records}
                existing_keys[col] = executor.get_existing_dimension_keys(dim_tbl, col, vals)

            ri_passed: list[dict[str, Any]] = []
            for rec in valid_records:
                failed = None
                for col, dim_tbl, rule_code in ri_checks:
                    if rec[col] not in existing_keys[col]:
                        failed = (rule_code, f"Referenced {col}='{rec[col]}' missing in {dim_tbl}.")
                        break
                if failed:
                    rejections.append(
                        _make_rejection(
                            rec, dataset_name, key_cols, failed[0], failed[1], run_id, started_at
                        )
                    )
                else:
                    ri_passed.append(rec)
            valid_records = ri_passed

        if dataset_name in ("store_master", "product_master"):
            to_merge, conflict_rejs, skipped = _process_scd2_batch(
                executor, dataset_name, silver_table, valid_records, run_id, started_at
            )
        elif dataset_name == "product_pricing":
            to_merge, conflict_rejs, skipped = _process_pricing_batch(
                executor, silver_table, valid_records, run_id, started_at
            )
        else:
            to_merge, conflict_rejs, skipped = _process_fact_batch(
                executor, dataset_name, silver_table, valid_records, run_id, started_at
            )

        rejections.extend(conflict_rejs)

        records_quarantined = len(rejections)
        records_skipped = skipped
        records_loaded = max(
            (
                len(to_merge)
                if dataset_name not in ("store_master", "product_master")
                else sum(
                    1
                    for r in valid_records
                    if r["_bronze_record_id"] not in {c["bronze_record_id"] for c in conflict_rejs}
                )
                - skipped
            ),
            0,
        )

        # Step 3: Idempotent Silver MERGE
        if to_merge:
            executor.merge_silver_records(silver_table, dataset_name, to_merge)

        # Step 4: Idempotent Quarantine MERGE
        if rejections:
            executor.merge_quarantine_records(quarantine_table, rejections)

        # Step 5: Advance Silver checkpoint only after both writes succeed
        last_rec = chunk[-1]
        executor.advance_checkpoint(
            checkpoint_table=checkpoint_table,
            dataset_name=dataset_name,
            last_ingested_at_utc=last_rec["_ingested_at_utc"],
            last_bronze_record_id=last_rec["_bronze_record_id"],
            rows_processed=records_read,
            updated_at_utc=datetime.now(UTC),
        )

        executor.upsert_silver_run_log(
            run_log_table,
            {
                "silver_run_id": run_id,
                "dataset_name": dataset_name,
                "status": "SUCCESS",
                "records_read": records_read,
                "records_loaded": records_loaded,
                "records_quarantined": records_quarantined,
                "records_skipped": records_skipped,
                "error_message": None,
                "started_at_utc": started_at,
                "completed_at_utc": datetime.now(UTC),
            },
        )
        return SilverRunResult(
            run_id,
            dataset_name,
            "SUCCESS",
            records_read,
            records_loaded,
            records_quarantined,
            records_skipped,
        )
    except Exception as exc:
        executor.upsert_silver_run_log(
            run_log_table,
            {
                "silver_run_id": run_id,
                "dataset_name": dataset_name,
                "status": "FAILED",
                "records_read": records_read,
                "records_loaded": records_loaded,
                "records_quarantined": records_quarantined,
                "records_skipped": records_skipped,
                "error_message": str(exc)[:1000],
                "started_at_utc": started_at,
                "completed_at_utc": datetime.now(UTC),
            },
        )
        raise
