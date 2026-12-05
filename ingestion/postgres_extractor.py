from __future__ import annotations

import hashlib
import json
import uuid
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from typing import Any

import psycopg
import pyarrow as pa
import pyarrow.parquet as pq
from psycopg.rows import dict_row

from ingestion.config import DatasetConfig, PostgresSettings

NAMESPACE_RETAIL = uuid.UUID("7f3c8e2a-4d1b-4c9a-9e8d-1a2b3c4d5e6f")


class BatchConflictError(RuntimeError):
    """Raised when an extract_batch_id collides with different committed content."""

# Explicit Arrow schemas matching PostgreSQL source contracts (no implicit inference).
DATASET_ARROW_SCHEMAS: dict[str, pa.Schema] = {
    "store_master": pa.schema([
        ("store_id", pa.string()),
        ("store_name", pa.string()),
        ("region", pa.string()),
        ("city", pa.string()),
        ("province", pa.string()),
        ("store_type", pa.string()),
        ("opening_date", pa.date32()),
        ("store_status", pa.string()),
        ("source_updated_at", pa.timestamp("us", tz=None)),
        ("source_version", pa.int32()),
    ]),
    "product_master": pa.schema([
        ("product_id", pa.string()),
        ("product_name", pa.string()),
        ("category_id", pa.string()),
        ("category_name", pa.string()),
        ("brand", pa.string()),
        ("unit_of_measure", pa.string()),
        ("product_status", pa.string()),
        ("source_updated_at", pa.timestamp("us", tz=None)),
        ("source_version", pa.int32()),
    ]),
    "product_pricing": pa.schema([
        ("product_id", pa.string()),
        ("unit_price", pa.decimal128(12, 2)),
        ("effective_from", pa.timestamp("us", tz=None)),
        ("effective_to", pa.timestamp("us", tz=None)),
        ("source_updated_at", pa.timestamp("us", tz=None)),
        ("source_version", pa.int32()),
    ]),
    "inventory_opening_snapshot": pa.schema([
        ("snapshot_id", pa.string()),
        ("snapshot_date", pa.date32()),
        ("store_id", pa.string()),
        ("product_id", pa.string()),
        ("opening_quantity", pa.decimal128(12, 2)),
        ("source_updated_at", pa.timestamp("us", tz=None)),
    ]),
    "inventory_movements": pa.schema([
        ("movement_id", pa.string()),
        ("store_id", pa.string()),
        ("product_id", pa.string()),
        ("movement_type", pa.string()),
        ("quantity", pa.decimal128(12, 2)),
        ("movement_timestamp", pa.timestamp("us", tz=None)),
        ("reference_transaction_id", pa.string()),
        ("reason_code", pa.string()),
        ("source_updated_at", pa.timestamp("us", tz=None)),
        ("source_version", pa.int32()),
        ("source_event_id", pa.string()),
    ]),
    "pos_sales": pa.schema([
        ("transaction_id", pa.string()),
        ("line_number", pa.int32()),
        ("store_id", pa.string()),
        ("product_id", pa.string()),
        ("customer_id", pa.string()),
        ("quantity", pa.decimal128(12, 2)),
        ("unit_price", pa.decimal128(12, 2)),
        ("discount_amount", pa.decimal128(12, 2)),
        ("status", pa.string()),
        ("transaction_timestamp", pa.timestamp("us", tz=None)),
        ("source_updated_at", pa.timestamp("us", tz=None)),
        ("source_version", pa.int32()),
        ("source_event_id", pa.string()),
    ]),
}

BRONZE_METADATA_FIELDS: list[tuple[str, pa.DataType]] = [
    ("_bronze_record_id", pa.string()),
    ("_source_system", pa.string()),
    ("_source_schema", pa.string()),
    ("_source_table", pa.string()),
    ("_extract_batch_id", pa.string()),
    ("_record_hash", pa.string()),
    ("_extracted_at_utc", pa.timestamp("us", tz="UTC")),
]


def compute_extract_batch_id(
    dataset_name: str,
    extract_mode: str,
    watermark_start: datetime | None,
    watermark_end: datetime | None,
    logical_run_key: str = "initial",
) -> str:
    """Return deterministic UUIDv5 for a logical extraction window."""

    w_start = watermark_start.isoformat() if watermark_start else "NONE"
    w_end = watermark_end.isoformat() if watermark_end else "NONE"
    seed = f"{dataset_name}|{extract_mode}|{w_start}|{w_end}|{logical_run_key}"
    return str(uuid.uuid5(NAMESPACE_RETAIL, seed))


def _serialize_value(val: Any) -> Any:
    if isinstance(val, datetime):
        if val.tzinfo is not None:
            raise ValueError(
                f"Timezone-aware datetime is not allowed for store-local field: {val.isoformat()}"
            )
        return val.isoformat()
    if isinstance(val, date):
        return val.isoformat()
    if isinstance(val, Decimal):
        return str(val)
    return val


def compute_record_hash(row: dict[str, Any], source_columns: list[str]) -> str:
    """Compute deterministic SHA-256 hash of business columns."""

    canonical = {col: _serialize_value(row.get(col)) for col in source_columns}
    encoded = json.dumps(canonical, sort_keys=True, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()


def compute_bronze_record_id(
    cfg: DatasetConfig,
    row: dict[str, Any],
    record_hash: str,
) -> str:
    """Compute deterministic UUIDv5 for a source record version."""

    bk = "|".join(str(row[k]) for k in cfg.business_key)
    ver = str(row.get(cfg.version_column)) if cfg.version_column else "NONE"
    upd = _serialize_value(row.get(cfg.watermark_column)) if cfg.watermark_column else "NONE"
    seed = (
        f"{cfg.source_system}|{cfg.source_schema}|{cfg.source_table}|"
        f"{bk}|{ver}|{upd}|{record_hash}"
    )
    return str(uuid.uuid5(NAMESPACE_RETAIL, seed))


def build_target_arrow_schema(dataset_name: str) -> pa.Schema:
    """Return full Arrow schema (source columns + Bronze audit metadata)."""

    if dataset_name not in DATASET_ARROW_SCHEMAS:
        raise ValueError(f"No Arrow schema registered for dataset '{dataset_name}'.")
    source_schema = DATASET_ARROW_SCHEMAS[dataset_name]
    meta_fields = [pa.field(name, dtype, nullable=False) for name, dtype in BRONZE_METADATA_FIELDS]
    return pa.schema(list(source_schema) + meta_fields)


def rows_to_arrow_table(
    dataset_name: str,
    cfg: DatasetConfig,
    rows: list[dict[str, Any]],
    extract_batch_id: str,
    extracted_at_utc: datetime | None = None,
) -> pa.Table:
    """Convert raw source rows into a strictly typed PyArrow Table (TIMESTAMP_NTZ preserved)."""

    target_schema = build_target_arrow_schema(dataset_name)
    source_schema = DATASET_ARROW_SCHEMAS[dataset_name]
    source_cols = [field.name for field in source_schema]
    ts_utc = extracted_at_utc or datetime.now(UTC)

    columns_data: dict[str, list[Any]] = {field.name: [] for field in target_schema}

    for row in rows:
        for field in source_schema:
            val = row.get(field.name)
            if isinstance(val, datetime) and val.tzinfo is not None:
                raise ValueError(
                    f"Column '{field.name}' contains tz-aware timestamp '{val.isoformat()}'; "
                    "source must be TIMESTAMP WITHOUT TIME ZONE."
                )
            columns_data[field.name].append(val)

        rec_hash = compute_record_hash(row, source_cols)
        bronze_id = compute_bronze_record_id(cfg, row, rec_hash)

        columns_data["_bronze_record_id"].append(bronze_id)
        columns_data["_source_system"].append(cfg.source_system)
        columns_data["_source_schema"].append(cfg.source_schema)
        columns_data["_source_table"].append(cfg.source_table)
        columns_data["_extract_batch_id"].append(extract_batch_id)
        columns_data["_record_hash"].append(rec_hash)
        columns_data["_extracted_at_utc"].append(ts_utc)

    arrays = [
        pa.array(columns_data[field.name], type=field.type)
        for field in target_schema
    ]
    return pa.Table.from_arrays(arrays, schema=target_schema)


def _sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(65536), b""):
            digest.update(chunk)
    return digest.hexdigest()


def check_source_schema_drift(
    conn: psycopg.Connection,
    dataset_name: str,
    cfg: DatasetConfig,
) -> None:
    """Fail fast if expected contract columns are missing in PostgreSQL source."""

    expected_cols = {f.name for f in DATASET_ARROW_SCHEMAS[dataset_name]}
    sql = """
        SELECT column_name
        FROM information_schema.columns
        WHERE table_schema = %s AND table_name = %s
    """
    with conn.cursor() as cur:
        cur.execute(sql, (cfg.source_schema, cfg.source_table))
        actual_cols = {row["column_name"] for row in cur.fetchall()}

    missing = expected_cols - actual_cols
    if missing:
        raise RuntimeError(
            f"Schema drift detected on {cfg.source_schema}.{cfg.source_table}: "
            f"missing columns {sorted(missing)}"
        )


def write_parquet_batch(
    table: pa.Table,
    output_dir: Path,
    dataset_name: str,
    cfg: DatasetConfig,
    extract_batch_id: str,
    watermark_start: datetime | None,
    watermark_end: datetime | None,
) -> Path:
    """Write Parquet file, _MANIFEST.json, and _SUCCESS marker (always last)."""

    batch_dir = output_dir / dataset_name / extract_batch_id
    batch_dir.mkdir(parents=True, exist_ok=True)

    success_file = batch_dir / "_SUCCESS"
    manifest_path = batch_dir / "_MANIFEST.json"
    parquet_path = batch_dir / "part-00000.parquet"
    tmp_parquet = batch_dir / "part-00000.parquet.tmp"

    pq.write_table(table, tmp_parquet, compression="snappy")
    new_sha256 = _sha256_file(tmp_parquet)

    schema_cols = [{"name": f.name, "type": str(f.type)} for f in table.schema]
    schema_fp = hashlib.sha256(
        json.dumps(schema_cols, sort_keys=True, separators=(",", ":")).encode("utf-8")
    ).hexdigest()
    data_fp = hashlib.sha256(
        "|".join(table.column("_bronze_record_id").to_pylist()).encode("utf-8")
    ).hexdigest()

    if success_file.exists() and manifest_path.exists():
        existing_manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
        existing_fp = existing_manifest.get("data_fingerprint")
        if existing_fp is not None:
            if existing_fp != data_fp:
                tmp_parquet.unlink(missing_ok=True)
                raise BatchConflictError(
                    f"Batch '{extract_batch_id}' already committed with different content "
                    f"({existing_fp} != {data_fp})."
                )
            tmp_parquet.unlink(missing_ok=True)
            return batch_dir
        if existing_manifest.get("parquet_sha256") != new_sha256:
            tmp_parquet.unlink(missing_ok=True)
            raise BatchConflictError(
                f"Batch '{extract_batch_id}' already committed with different checksum "
                f"({existing_manifest.get('parquet_sha256')} != {new_sha256})."
            )
        tmp_parquet.unlink(missing_ok=True)
        return batch_dir

    if success_file.exists():
        success_file.unlink()

    tmp_parquet.replace(parquet_path)

    manifest = {
        "extract_batch_id": extract_batch_id,
        "dataset_name": dataset_name,
        "source_system": cfg.source_system,
        "source_schema": cfg.source_schema,
        "source_table": cfg.source_table,
        "extract_mode": cfg.extract_mode,
        "watermark_start": watermark_start.isoformat() if watermark_start else None,
        "watermark_end": watermark_end.isoformat() if watermark_end else None,
        "expected_row_count": table.num_rows,
        "parquet_file": parquet_path.name,
        "parquet_sha256": new_sha256,
        "data_fingerprint": data_fp,
        "schema_fingerprint": schema_fp,
        "schema_columns": schema_cols,
        "created_at_utc": datetime.now(UTC).isoformat(),
    }
    manifest_path.write_text(json.dumps(manifest, indent=2), encoding="utf-8")

    # _SUCCESS is always written last to mark batch completeness.
    success_file.write_text("", encoding="utf-8")
    return batch_dir


def extract_dataset_to_parquet(
    dataset_name: str,
    cfg: DatasetConfig,
    pg_settings: PostgresSettings,
    staging_root: Path,
    watermark_start: datetime | None = None,
    watermark_end: datetime | None = None,
    logical_run_key: str = "initial",
) -> Path:
    """Extract a single dataset from PostgreSQL retail_source into a staged Parquet batch."""

    source_cols = [f.name for f in DATASET_ARROW_SCHEMAS[dataset_name]]
    col_sql = ", ".join(source_cols)
    qualified_table = f"{cfg.source_schema}.{cfg.source_table}"

    effective_start = watermark_start
    if effective_start and cfg.watermark_overlap_days > 0:
        effective_start = effective_start - timedelta(days=cfg.watermark_overlap_days)

    extract_batch_id = compute_extract_batch_id(
        dataset_name=dataset_name,
        extract_mode=cfg.extract_mode,
        watermark_start=effective_start,
        watermark_end=watermark_end,
        logical_run_key=logical_run_key,
    )

    with psycopg.connect(pg_settings.dsn(), row_factory=dict_row) as conn:
        check_source_schema_drift(conn, dataset_name, cfg)

        where_clauses: list[str] = []
        params: list[Any] = []
        if cfg.extract_mode == "incremental" and cfg.watermark_column:
            if effective_start is not None:
                where_clauses.append(f"{cfg.watermark_column} >= %s")
                params.append(effective_start)
            if watermark_end is not None:
                where_clauses.append(f"{cfg.watermark_column} <= %s")
                params.append(watermark_end)

        where_sql = f" WHERE {' AND '.join(where_clauses)}" if where_clauses else ""
        order_cols = ", ".join(cfg.business_key)
        query = f"SELECT {col_sql} FROM {qualified_table}{where_sql} ORDER BY {order_cols}"

        rows: list[dict[str, Any]] = []
        with conn.cursor(name=f"extract_{dataset_name}") as cur:
            cur.itersize = 5000
            cur.execute(query, params)
            for row in cur:
                rows.append(row)

    table = rows_to_arrow_table(
        dataset_name=dataset_name,
        cfg=cfg,
        rows=rows,
        extract_batch_id=extract_batch_id,
    )
    return write_parquet_batch(
        table=table,
        output_dir=staging_root,
        dataset_name=dataset_name,
        cfg=cfg,
        extract_batch_id=extract_batch_id,
        watermark_start=effective_start,
        watermark_end=watermark_end,
    )
