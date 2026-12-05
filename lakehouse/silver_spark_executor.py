from __future__ import annotations

from datetime import datetime
from typing import Any

# Pure-Python schema specifications (col_name, type_key, nullable) for unit verification
# and PySpark StructType construction without relying on Spark schema inference.
SILVER_SCHEMA_SPECS: dict[str, list[tuple[str, str, bool]]] = {
    "store_master": [
        ("store_sk", "string", False),
        ("store_id", "string", False),
        ("store_name", "string", False),
        ("region", "string", False),
        ("city", "string", False),
        ("province", "string", True),
        ("store_type", "string", False),
        ("opening_date", "date", False),
        ("store_status", "string", False),
        ("source_version", "int", True),
        ("source_updated_at", "timestamp_ntz", False),
        ("effective_from", "timestamp_ntz", False),
        ("effective_to", "timestamp_ntz", True),
        ("is_current", "boolean", False),
        ("_bronze_record_id", "string", False),
        ("_bronze_run_id", "string", False),
        ("_bronze_batch_id", "string", False),
        ("_record_fingerprint", "string", False),
        ("_silver_processed_at", "timestamp", False),
    ],
    "product_master": [
        ("product_sk", "string", False),
        ("product_id", "string", False),
        ("product_name", "string", False),
        ("category_id", "string", False),
        ("category_name", "string", False),
        ("brand", "string", True),
        ("unit_of_measure", "string", False),
        ("product_status", "string", False),
        ("source_version", "int", True),
        ("source_updated_at", "timestamp_ntz", False),
        ("effective_from", "timestamp_ntz", False),
        ("effective_to", "timestamp_ntz", True),
        ("is_current", "boolean", False),
        ("_bronze_record_id", "string", False),
        ("_bronze_run_id", "string", False),
        ("_bronze_batch_id", "string", False),
        ("_record_fingerprint", "string", False),
        ("_silver_processed_at", "timestamp", False),
    ],
    "product_pricing": [
        ("pricing_sk", "string", False),
        ("product_id", "string", False),
        ("unit_price", "decimal(12,2)", False),
        ("effective_from", "timestamp_ntz", False),
        ("effective_to", "timestamp_ntz", True),
        ("source_version", "int", False),
        ("source_updated_at", "timestamp_ntz", False),
        ("_bronze_record_id", "string", False),
        ("_bronze_run_id", "string", False),
        ("_bronze_batch_id", "string", False),
        ("_record_fingerprint", "string", False),
        ("_silver_processed_at", "timestamp", False),
    ],
    "inventory_opening_snapshot": [
        ("snapshot_date", "date", False),
        ("store_id", "string", False),
        ("product_id", "string", False),
        ("snapshot_id", "string", False),
        ("opening_quantity", "decimal(12,2)", False),
        ("source_updated_at", "timestamp_ntz", False),
        ("_bronze_record_id", "string", False),
        ("_bronze_run_id", "string", False),
        ("_bronze_batch_id", "string", False),
        ("_record_fingerprint", "string", False),
        ("_silver_processed_at", "timestamp", False),
    ],
    "inventory_movements": [
        ("movement_id", "string", False),
        ("store_id", "string", False),
        ("product_id", "string", False),
        ("movement_type", "string", False),
        ("quantity", "decimal(12,2)", False),
        ("signed_quantity", "decimal(12,2)", False),
        ("movement_timestamp", "timestamp_ntz", False),
        ("reference_transaction_id", "string", True),
        ("reason_code", "string", True),
        ("source_updated_at", "timestamp_ntz", False),
        ("source_version", "int", True),
        ("source_event_id", "string", True),
        ("_bronze_record_id", "string", False),
        ("_bronze_run_id", "string", False),
        ("_bronze_batch_id", "string", False),
        ("_record_fingerprint", "string", False),
        ("_silver_processed_at", "timestamp", False),
    ],
    "pos_sales": [
        ("transaction_id", "string", False),
        ("line_number", "int", False),
        ("store_id", "string", False),
        ("product_id", "string", False),
        ("customer_id", "string", True),
        ("quantity", "decimal(12,2)", False),
        ("unit_price", "decimal(12,2)", False),
        ("discount_amount", "decimal(12,2)", False),
        ("gross_line_amount", "decimal(14,2)", False),
        ("net_line_amount", "decimal(14,2)", False),
        ("status", "string", False),
        ("transaction_timestamp", "timestamp_ntz", False),
        ("source_updated_at", "timestamp_ntz", False),
        ("source_version", "int", True),
        ("source_event_id", "string", True),
        ("_bronze_record_id", "string", False),
        ("_bronze_run_id", "string", False),
        ("_bronze_batch_id", "string", False),
        ("_record_fingerprint", "string", False),
        ("_silver_processed_at", "timestamp", False),
    ],
}

QUARANTINE_SCHEMA_SPEC: list[tuple[str, str, bool]] = [
    ("quarantine_id", "string", False),
    ("silver_run_id", "string", False),
    ("bronze_record_id", "string", False),
    ("dataset_name", "string", False),
    ("source_system", "string", False),
    ("source_schema", "string", False),
    ("source_table", "string", False),
    ("source_record_key", "string", False),
    ("record_fingerprint", "string", False),
    ("rule_code", "string", False),
    ("error_reason", "string", False),
    ("record_payload", "string", False),
    ("quarantined_at_utc", "timestamp", False),
]

CHECKPOINT_SCHEMA_SPEC: list[tuple[str, str, bool]] = [
    ("dataset_name", "string", False),
    ("last_ingested_at_utc", "timestamp", True),
    ("last_bronze_record_id", "string", True),
    ("rows_processed", "long", False),
    ("updated_at_utc", "timestamp", False),
]

SILVER_RUN_LOG_SCHEMA_SPEC: list[tuple[str, str, bool]] = [
    ("silver_run_id", "string", False),
    ("dataset_name", "string", False),
    ("status", "string", False),
    ("records_read", "long", False),
    ("records_loaded", "long", False),
    ("records_quarantined", "long", False),
    ("records_skipped", "long", False),
    ("error_message", "string", True),
    ("started_at_utc", "timestamp", False),
    ("completed_at_utc", "timestamp", True),
]


def build_struct_type(spec: list[tuple[str, str, bool]]) -> Any:
    """Convert a pure-Python schema spec into a PySpark StructType."""

    from pyspark.sql import types as T

    type_map: dict[str, Any] = {
        "string": T.StringType(),
        "int": T.IntegerType(),
        "long": T.LongType(),
        "boolean": T.BooleanType(),
        "date": T.DateType(),
        "timestamp": T.TimestampType(),
        "timestamp_ntz": T.TimestampNTZType(),
        "decimal(12,2)": T.DecimalType(12, 2),
        "decimal(14,2)": T.DecimalType(14, 2),
    }
    fields = [T.StructField(name, type_map[tkey], nullable) for name, tkey, nullable in spec]
    return T.StructType(fields)


def project_records_to_spec(
    records: list[dict[str, Any]],
    spec: list[tuple[str, str, bool]],
) -> list[dict[str, Any]]:
    """Order and project record dicts to exact schema columns prior to createDataFrame."""

    cols = [name for name, _, _ in spec]
    return [{c: rec.get(c) for c in cols} for rec in records]


class DatabricksSparkSilverExecutor:
    """PySpark + Delta Lake implementation of SilverExecutor for Databricks Serverless."""

    KEY_COLS: dict[str, list[str]] = {
        "store_master": ["store_id", "source_updated_at", "_record_fingerprint"],
        "product_master": ["product_id", "source_updated_at", "_record_fingerprint"],
        "product_pricing": ["product_id", "effective_from"],
        "inventory_opening_snapshot": ["snapshot_date", "store_id", "product_id"],
        "inventory_movements": ["movement_id"],
        "pos_sales": ["transaction_id", "line_number"],
    }

    def __init__(self, spark: Any):
        self.spark = spark

    def get_checkpoint(
        self, checkpoint_table: str, dataset_name: str
    ) -> tuple[datetime, str] | None:
        rec = self.get_checkpoint_record(checkpoint_table, dataset_name)
        if not rec or rec.get("last_ingested_at_utc") is None:
            return None
        return (rec["last_ingested_at_utc"], rec["last_bronze_record_id"])

    def get_checkpoint_record(
        self, checkpoint_table: str, dataset_name: str
    ) -> dict[str, Any] | None:
        from pyspark.sql import functions as F

        if not self.spark.catalog.tableExists(checkpoint_table):
            return None
        rows = (
            self.spark.table(checkpoint_table)
            .filter(F.col("dataset_name") == dataset_name)
            .collect()
        )
        return rows[0].asDict() if rows else None

    def get_stale_started_runs(
        self, run_log_table: str, dataset_name: str
    ) -> list[dict[str, Any]]:
        from pyspark.sql import functions as F

        if not self.spark.catalog.tableExists(run_log_table):
            return []
        rows = (
            self.spark.table(run_log_table)
            .filter((F.col("dataset_name") == dataset_name) & (F.col("status") == "STARTED"))
            .collect()
        )
        return [r.asDict() for r in rows]

    def read_bronze_chunk(
        self,
        bronze_table: str,
        after_cursor: tuple[datetime, str] | None,
        audit_table: str | None = None,
        chunk_size: int = 10000,
    ) -> list[dict[str, Any]]:
        from pyspark.sql import functions as F

        if not self.spark.catalog.tableExists(bronze_table):
            return []

        df = self.spark.table(bronze_table)

        if audit_table is not None:
            if not self.spark.catalog.tableExists(audit_table):
                return []
            successful_batches = (
                self.spark.table(audit_table)
                .filter(F.col("status") == "SUCCESS")
                .select(F.col("extract_batch_id").alias("_extract_batch_id"))
                .distinct()
            )
            df = df.join(successful_batches, on="_extract_batch_id", how="left_semi")

        if after_cursor is not None:
            last_ts, last_id = after_cursor
            df = df.filter(
                (F.col("_ingested_at_utc") > F.lit(last_ts))
                | (
                    (F.col("_ingested_at_utc") == F.lit(last_ts))
                    & (F.col("_bronze_record_id") > F.lit(last_id))
                )
            )

        df = df.orderBy(F.col("_ingested_at_utc").asc(), F.col("_bronze_record_id").asc())
        if chunk_size > 0:
            df = df.limit(chunk_size)
        return [r.asDict() for r in df.collect()]

    def get_existing_dimension_keys(
        self, dim_table: str, key_col: str, keys: set[str]
    ) -> set[str]:
        from pyspark.sql import functions as F

        if not keys or not self.spark.catalog.tableExists(dim_table):
            return set()
        rows = (
            self.spark.table(dim_table)
            .select(key_col)
            .filter(F.col(key_col).isin(list(keys)))
            .distinct()
            .collect()
        )
        return {r[key_col] for r in rows}

    def get_existing_silver_records(
        self, silver_table: str, key_cols: list[str], keys: list[tuple[Any, ...]]
    ) -> dict[tuple[Any, ...], dict[str, Any]]:
        if not keys or not self.spark.catalog.tableExists(silver_table):
            return {}
        key_set = set(keys)
        result: dict[tuple[Any, ...], dict[str, Any]] = {}
        for row in self.spark.table(silver_table).collect():
            d = row.asDict()
            k = tuple(d[c] for c in key_cols)
            if k in key_set:
                result[k] = d
        return result

    def get_existing_scd2_timeline(
        self, dim_table: str, entity_col: str, entity_ids: set[str]
    ) -> dict[str, list[dict[str, Any]]]:
        from pyspark.sql import functions as F

        if not entity_ids or not self.spark.catalog.tableExists(dim_table):
            return {}
        rows = (
            self.spark.table(dim_table)
            .filter(F.col(entity_col).isin(list(entity_ids)))
            .collect()
        )
        grouped: dict[str, list[dict[str, Any]]] = {}
        for r in rows:
            d = r.asDict()
            grouped.setdefault(d[entity_col], []).append(d)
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
        spec = SILVER_SCHEMA_SPECS[dataset_name]
        schema = build_struct_type(spec)
        projected = project_records_to_spec(records, spec)
        df = self.spark.createDataFrame(projected, schema=schema)
        if not self.spark.catalog.tableExists(silver_table):
            (
                df.limit(0)
                .write.format("delta")
                .option("delta.feature.timestampNtz", "supported")
                .saveAsTable(silver_table)
            )
        df.createOrReplaceTempView("_incoming_silver_records")
        key_cols = self.KEY_COLS[dataset_name]
        join_cond = " AND ".join(f"target.{c} = source.{c}" for c in key_cols)
        self.spark.sql(
            f"""
            MERGE INTO {silver_table} AS target
            USING _incoming_silver_records AS source
            ON {join_cond}
            WHEN MATCHED THEN UPDATE SET *
            WHEN NOT MATCHED THEN INSERT *
            """
        )

    def merge_quarantine_records(
        self,
        quarantine_table: str,
        records: list[dict[str, Any]],
    ) -> None:
        schema = build_struct_type(QUARANTINE_SCHEMA_SPEC)
        projected = project_records_to_spec(records, QUARANTINE_SCHEMA_SPEC)
        df = self.spark.createDataFrame(projected, schema=schema)
        df.createOrReplaceTempView("_incoming_quarantine_records")
        self.spark.sql(
            f"""
            MERGE INTO {quarantine_table} AS target
            USING _incoming_quarantine_records AS source
            ON target.bronze_record_id = source.bronze_record_id
               AND target.dataset_name = source.dataset_name
               AND target.rule_code = source.rule_code
            WHEN NOT MATCHED THEN INSERT *
            """
        )

    def advance_checkpoint(
        self,
        checkpoint_table: str,
        dataset_name: str,
        last_ingested_at_utc: datetime,
        last_bronze_record_id: str,
        rows_processed: int,
        updated_at_utc: datetime,
    ) -> None:
        schema = build_struct_type(CHECKPOINT_SCHEMA_SPEC)
        row = {
            "dataset_name": dataset_name,
            "last_ingested_at_utc": last_ingested_at_utc,
            "last_bronze_record_id": last_bronze_record_id,
            "rows_processed": rows_processed,
            "updated_at_utc": updated_at_utc,
        }
        df = self.spark.createDataFrame([row], schema=schema)
        df.createOrReplaceTempView("_incoming_silver_checkpoint")
        self.spark.sql(
            f"""
            MERGE INTO {checkpoint_table} AS target
            USING _incoming_silver_checkpoint AS source
            ON target.dataset_name = source.dataset_name
            WHEN MATCHED THEN UPDATE SET *
            WHEN NOT MATCHED THEN INSERT *
            """
        )

    def upsert_silver_run_log(
        self, run_log_table: str, record: dict[str, Any]
    ) -> None:
        schema = build_struct_type(SILVER_RUN_LOG_SCHEMA_SPEC)
        projected = project_records_to_spec([record], SILVER_RUN_LOG_SCHEMA_SPEC)
        df = self.spark.createDataFrame(projected, schema=schema)
        df.createOrReplaceTempView("_incoming_silver_run_log")
        self.spark.sql(
            f"""
            MERGE INTO {run_log_table} AS target
            USING _incoming_silver_run_log AS source
            ON target.silver_run_id = source.silver_run_id
            WHEN MATCHED THEN UPDATE SET *
            WHEN NOT MATCHED THEN INSERT *
            """
        )
