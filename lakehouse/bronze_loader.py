from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, Protocol


class BronzeBatchError(RuntimeError):
    """Base error for invalid, incomplete, or conflicting Bronze batches."""


class IncompleteBatchError(BronzeBatchError):
    """Raised when a batch directory lacks _SUCCESS or required files."""


class InvalidManifestError(BronzeBatchError):
    """Raised when _MANIFEST.json is malformed or fails identity/schema checks."""


class ChecksumMismatchError(BronzeBatchError):
    """Raised when Parquet SHA-256 or row count does not match _MANIFEST.json."""


class ConflictingBatchError(BronzeBatchError):
    """Raised when an extract_batch_id conflicts with an already committed batch."""


class SparkBatchExecutor(Protocol):
    """Abstraction over PySpark/Delta operations for testability and Databricks execution."""

    def list_batch_dirs(self, dataset_volume_root: str) -> list[str]: ...

    def file_exists(self, path: str) -> bool: ...

    def read_text(self, path: str) -> str: ...

    def sha256_file(self, path: str) -> str: ...

    def ensure_bronze_table(
        self,
        bronze_table: str,
        parquet_path: str,
        sample_schema_df: Any | None = None,
    ) -> None: ...

    def load_dedup_and_merge_bronze(
        self,
        parquet_path: str,
        bronze_table: str,
        dataset_name: str,
        extract_batch_id: str,
        ingest_run_id: str,
        ingested_at_utc: datetime,
    ) -> tuple[int, int]:
        """
        Read Parquet with TIMESTAMP_NTZ preserved, deduplicate by _bronze_record_id,
        MERGE (WHEN NOT MATCHED THEN INSERT *), and return
        (deduped_incoming_count, committed_batch_count_in_delta).
        """
        ...

    def get_committed_audit_batch(
        self,
        audit_table: str,
        extract_batch_id: str,
    ) -> dict[str, Any] | None: ...

    def get_bronze_watermark(
        self,
        watermark_table: str,
        dataset_name: str,
    ) -> dict[str, Any] | None: ...

    def upsert_audit_batch(
        self,
        audit_table: str,
        record: dict[str, Any],
    ) -> None: ...

    def advance_bronze_watermark(
        self,
        watermark_table: str,
        dataset_name: str,
        watermark_end: str | None,
        extract_batch_id: str,
        updated_at_utc: datetime,
    ) -> None: ...


@dataclass(frozen=True)
class BatchLoadResult:
    dataset_name: str
    extract_batch_id: str
    status: str
    deduped_rows: int
    committed_rows: int
    skipped_already_committed: bool = False


def validate_volume_batch(
    executor: SparkBatchExecutor,
    batch_dir: str,
    expected_dataset: str,
) -> dict[str, Any]:
    """
    Validate _SUCCESS, _MANIFEST.json, batch/dataset identity, and Parquet SHA-256
    before reading into Spark.
    """

    success_path = f"{batch_dir}/_SUCCESS"
    manifest_path = f"{batch_dir}/_MANIFEST.json"

    if not executor.file_exists(success_path):
        raise IncompleteBatchError(f"Missing _SUCCESS marker in '{batch_dir}'.")
    if not executor.file_exists(manifest_path):
        raise InvalidManifestError(f"Missing _MANIFEST.json in '{batch_dir}'.")

    try:
        manifest = json.loads(executor.read_text(manifest_path))
    except json.JSONDecodeError as exc:
        raise InvalidManifestError(f"Malformed _MANIFEST.json in '{batch_dir}': {exc}") from exc

    required_keys = {
        "extract_batch_id",
        "dataset_name",
        "parquet_file",
        "parquet_sha256",
        "expected_row_count",
        "schema_columns",
    }
    missing = required_keys - set(manifest.keys())
    if missing:
        raise InvalidManifestError(
            f"_MANIFEST.json in '{batch_dir}' missing required keys: {sorted(missing)}"
        )

    dir_batch_id = batch_dir.rstrip("/\\").replace("\\", "/").rsplit("/", 1)[-1]
    if manifest["extract_batch_id"] != dir_batch_id:
        raise InvalidManifestError(
            f"Manifest extract_batch_id '{manifest['extract_batch_id']}' "
            f"does not match folder '{dir_batch_id}'."
        )
    if manifest["dataset_name"] != expected_dataset:
        raise InvalidManifestError(
            f"Manifest dataset_name '{manifest['dataset_name']}' != '{expected_dataset}'."
        )

    parquet_path = f"{batch_dir}/{manifest['parquet_file']}"
    if not executor.file_exists(parquet_path):
        raise IncompleteBatchError(f"Missing Parquet file '{parquet_path}'.")

    actual_sha256 = executor.sha256_file(parquet_path)
    if actual_sha256 != manifest["parquet_sha256"]:
        raise ChecksumMismatchError(
            f"Checksum mismatch for '{parquet_path}': "
            f"expected {manifest['parquet_sha256']}, got {actual_sha256}."
        )

    return manifest


def process_bronze_batch(
    executor: SparkBatchExecutor,
    batch_dir: str,
    dataset_name: str,
    bronze_table: str,
    ingest_run_id: str,
    catalog: str = "retail_lakehouse",
    now_utc: datetime | None = None,
) -> BatchLoadResult:
    """
    Execute replay-safe Bronze ingestion for a single completed Volume batch:
      1. Validate _SUCCESS, _MANIFEST.json, and Parquet checksum.
      2. Check audit.ingestion_batch_log for conflicting checksum or prior SUCCESS.
      3. Record audit STARTED.
      4. Read Parquet (TIMESTAMP_NTZ), deduplicate by _bronze_record_id, Delta MERGE.
      5. Verify committed Delta row count, mark audit SUCCESS, advance bronze_watermarks.
    """

    audit_table = f"{catalog}.audit.ingestion_batch_log"
    watermark_table = f"{catalog}.control.bronze_watermarks"
    started_at = now_utc or datetime.now(UTC)

    manifest = validate_volume_batch(executor, batch_dir, dataset_name)
    batch_id = manifest["extract_batch_id"]
    parquet_path = f"{batch_dir}/{manifest['parquet_file']}"
    expected_rows = int(manifest["expected_row_count"])

    existing_audit = executor.get_committed_audit_batch(audit_table, batch_id)
    if existing_audit is not None and existing_audit.get("status") == "SUCCESS":
        if existing_audit.get("parquet_sha256") and (
            existing_audit["parquet_sha256"] != manifest["parquet_sha256"]
        ):
            raise ConflictingBatchError(
                f"Batch '{batch_id}' already committed in audit with different checksum."
            )
        # Repair watermark if prior run succeeded audit but failed before watermark update.
        current_wm = executor.get_bronze_watermark(watermark_table, dataset_name)
        incoming_wm = manifest.get("watermark_end")
        should_repair_wm = current_wm is None or (
            current_wm.get("last_extract_batch_id") != batch_id
            and (
                current_wm.get("last_watermark") is None
                or (
                    incoming_wm is not None
                    and str(incoming_wm) >= str(current_wm["last_watermark"])
                )
            )
        )
        if should_repair_wm:
            executor.advance_bronze_watermark(
                watermark_table=watermark_table,
                dataset_name=dataset_name,
                watermark_end=incoming_wm,
                extract_batch_id=batch_id,
                updated_at_utc=datetime.now(UTC),
            )
        return BatchLoadResult(
            dataset_name=dataset_name,
            extract_batch_id=batch_id,
            status="SUCCESS",
            deduped_rows=int(existing_audit.get("committed_row_count", expected_rows)),
            committed_rows=int(existing_audit.get("committed_row_count", expected_rows)),
            skipped_already_committed=True,
        )

    started_record = {
        "extract_batch_id": batch_id,
        "dataset_name": dataset_name,
        "extract_mode": manifest.get("extract_mode", "incremental"),
        "watermark_start": manifest.get("watermark_start"),
        "watermark_end": manifest.get("watermark_end"),
        "expected_row_count": expected_rows,
        "committed_row_count": None,
        "parquet_sha256": manifest["parquet_sha256"],
        "status": "STARTED",
        "error_message": None,
        "started_at_utc": started_at,
        "completed_at_utc": None,
    }
    executor.upsert_audit_batch(audit_table, started_record)

    try:
        deduped_count, committed_count = executor.load_dedup_and_merge_bronze(
            parquet_path=parquet_path,
            bronze_table=bronze_table,
            dataset_name=dataset_name,
            extract_batch_id=batch_id,
            ingest_run_id=ingest_run_id,
            ingested_at_utc=started_at,
        )
        if committed_count < deduped_count:
            raise BronzeBatchError(
                f"Delta commit verification failed for batch '{batch_id}': "
                f"expected >= {deduped_count} committed rows, found {committed_count}."
            )
    except Exception as exc:
        executor.upsert_audit_batch(
            audit_table,
            {
                **started_record,
                "status": "FAILED",
                "error_message": str(exc)[:1000],
                "completed_at_utc": datetime.now(UTC),
            },
        )
        raise

    completed_at = datetime.now(UTC)
    executor.upsert_audit_batch(
        audit_table,
        {
            **started_record,
            "committed_row_count": committed_count,
            "status": "SUCCESS",
            "error_message": None,
            "completed_at_utc": completed_at,
        },
    )
    executor.advance_bronze_watermark(
        watermark_table=watermark_table,
        dataset_name=dataset_name,
        watermark_end=manifest.get("watermark_end"),
        extract_batch_id=batch_id,
        updated_at_utc=completed_at,
    )
    return BatchLoadResult(
        dataset_name=dataset_name,
        extract_batch_id=batch_id,
        status="SUCCESS",
        deduped_rows=deduped_count,
        committed_rows=committed_count,
        skipped_already_committed=False,
    )


class DatabricksSparkBatchExecutor:
    """PySpark + Delta implementation of SparkBatchExecutor for Databricks Serverless."""

    def __init__(self, spark: Any):
        self.spark = spark
        # Databricks Serverless (Spark Connect) restricts spark.sql.timestampType;
        # PyArrow tz=None Parquet columns already map to TIMESTAMP_NTZ natively.
        try:
            self.spark.conf.set("spark.sql.parquet.inferTimestampNTZ.enabled", "true")
        except Exception:
            pass

    def list_batch_dirs(self, dataset_volume_root: str) -> list[str]:
        p = Path(dataset_volume_root)
        if not p.exists():
            return []
        return sorted(str(d) for d in p.iterdir() if d.is_dir())

    def file_exists(self, path: str) -> bool:
        return Path(path).exists()

    def read_text(self, path: str) -> str:
        return Path(path).read_text(encoding="utf-8")

    def sha256_file(self, path: str) -> str:
        digest = hashlib.sha256()
        with Path(path).open("rb") as fh:
            for chunk in iter(lambda: fh.read(65536), b""):
                digest.update(chunk)
        return digest.hexdigest()

    def ensure_bronze_table(
        self,
        bronze_table: str,
        parquet_path: str,
        sample_schema_df: Any | None = None,
    ) -> None:
        if self.spark.catalog.tableExists(bronze_table):
            return
        df = (
            sample_schema_df
            if sample_schema_df is not None
            else self.spark.read.parquet(parquet_path)
        )
        (
            df.limit(0)
            .write.format("delta")
            .option("delta.feature.timestampNtz", "supported")
            .saveAsTable(bronze_table)
        )

    def load_dedup_and_merge_bronze(
        self,
        parquet_path: str,
        bronze_table: str,
        dataset_name: str,
        extract_batch_id: str,
        ingest_run_id: str,
        ingested_at_utc: datetime,
    ) -> tuple[int, int]:
        from pyspark.sql import functions as F

        raw_df = self.spark.read.parquet(parquet_path)
        enriched_df = (
            raw_df.withColumn("_dataset_name", F.lit(dataset_name))
            .withColumn("_ingest_run_id", F.lit(ingest_run_id))
            .withColumn("_source_file_name", F.lit(parquet_path))
            .withColumn("_ingested_at_utc", F.lit(ingested_at_utc).cast("timestamp"))
            .dropDuplicates(["_bronze_record_id"])
        )

        self.ensure_bronze_table(bronze_table, parquet_path, sample_schema_df=enriched_df)
        deduped_count = enriched_df.count()

        enriched_df.createOrReplaceTempView("_incoming_bronze_batch")
        self.spark.sql(
            f"""
            MERGE INTO {bronze_table} AS target
            USING _incoming_bronze_batch AS source
            ON target._bronze_record_id = source._bronze_record_id
            WHEN NOT MATCHED THEN INSERT *
            """
        )

        incoming_ids = enriched_df.select("_bronze_record_id").distinct()
        existing_ids = self.spark.table(bronze_table).select("_bronze_record_id").distinct()
        committed_count = incoming_ids.join(
            existing_ids, on="_bronze_record_id", how="left_semi"
        ).count()
        return deduped_count, committed_count

    def get_committed_audit_batch(
        self,
        audit_table: str,
        extract_batch_id: str,
    ) -> dict[str, Any] | None:
        from pyspark.sql import functions as F

        if not self.spark.catalog.tableExists(audit_table):
            return None
        rows = (
            self.spark.table(audit_table)
            .filter(F.col("extract_batch_id") == extract_batch_id)
            .collect()
        )
        return rows[0].asDict() if rows else None

    def get_bronze_watermark(
        self,
        watermark_table: str,
        dataset_name: str,
    ) -> dict[str, Any] | None:
        from pyspark.sql import functions as F

        if not self.spark.catalog.tableExists(watermark_table):
            return None
        rows = (
            self.spark.table(watermark_table)
            .filter(F.col("dataset_name") == dataset_name)
            .collect()
        )
        return rows[0].asDict() if rows else None

    def upsert_audit_batch(
        self,
        audit_table: str,
        record: dict[str, Any],
    ) -> None:
        from pyspark.sql import types as T

        schema = T.StructType([
            T.StructField("extract_batch_id", T.StringType(), False),
            T.StructField("dataset_name", T.StringType(), False),
            T.StructField("extract_mode", T.StringType(), False),
            T.StructField("watermark_start", T.TimestampNTZType(), True),
            T.StructField("watermark_end", T.TimestampNTZType(), True),
            T.StructField("expected_row_count", T.LongType(), False),
            T.StructField("committed_row_count", T.LongType(), True),
            T.StructField("parquet_sha256", T.StringType(), False),
            T.StructField("status", T.StringType(), False),
            T.StructField("error_message", T.StringType(), True),
            T.StructField("started_at_utc", T.TimestampType(), False),
            T.StructField("completed_at_utc", T.TimestampType(), True),
        ])
        parsed = {
            **record,
            "watermark_start": (
                datetime.fromisoformat(record["watermark_start"])
                if isinstance(record.get("watermark_start"), str)
                else record.get("watermark_start")
            ),
            "watermark_end": (
                datetime.fromisoformat(record["watermark_end"])
                if isinstance(record.get("watermark_end"), str)
                else record.get("watermark_end")
            ),
        }
        df = self.spark.createDataFrame([parsed], schema=schema)
        df.createOrReplaceTempView("_incoming_audit_batch")
        self.spark.sql(
            f"""
            MERGE INTO {audit_table} AS target
            USING _incoming_audit_batch AS source
            ON target.extract_batch_id = source.extract_batch_id
            WHEN MATCHED THEN UPDATE SET *
            WHEN NOT MATCHED THEN INSERT *
            """
        )

    def advance_bronze_watermark(
        self,
        watermark_table: str,
        dataset_name: str,
        watermark_end: str | None,
        extract_batch_id: str,
        updated_at_utc: datetime,
    ) -> None:
        from pyspark.sql import types as T

        schema = T.StructType([
            T.StructField("dataset_name", T.StringType(), False),
            T.StructField("last_watermark", T.TimestampNTZType(), True),
            T.StructField("last_extract_batch_id", T.StringType(), True),
            T.StructField("updated_at_utc", T.TimestampType(), False),
        ])
        row = {
            "dataset_name": dataset_name,
            "last_watermark": datetime.fromisoformat(watermark_end) if watermark_end else None,
            "last_extract_batch_id": extract_batch_id,
            "updated_at_utc": updated_at_utc,
        }
        df = self.spark.createDataFrame([row], schema=schema)
        df.createOrReplaceTempView("_incoming_bronze_watermark")
        self.spark.sql(
            f"""
            MERGE INTO {watermark_table} AS target
            USING _incoming_bronze_watermark AS source
            ON target.dataset_name = source.dataset_name
            WHEN MATCHED THEN UPDATE SET *
            WHEN NOT MATCHED THEN INSERT *
            """
        )
