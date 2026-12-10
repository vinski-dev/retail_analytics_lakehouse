# Data Flow, Replay Safety & Reliability

This document details how the Retail Analytics Lakehouse guarantees deterministic batch identity, replay-safe ingestion, late-arriving data capture, and safe recovery across partial failures.

---

## 1. Deterministic Batch & Record Identity

### Extraction Batch ID (`extract_batch_id`)
- Computed by `compute_extract_batch_id()` in `ingestion/postgres_extractor.py` as a deterministic **UUIDv5** over:
  ```text
  dataset_name | extract_mode | effective_start | watermark_end | logical_run_key
  ```
- `scripts/run_e2e.py` passes `logical_run_key = f"e2e-{target}"` (e.g., `e2e-dev`) rather than the per-run `pipeline_run_id` UUID (`e2e-<hex>`).
- `ingestion/airflow_planner.py` (Airflow DAG) passes `logical_run_key = f"airflow-{target}-{pipeline_run_id}"`, persisted in `staging/runs/<pipeline_run_id>/ingestion_plan.json` so retries within the same `dag_run_id` reuse the same batch IDs.
- **Result:** Re-running the same dataset and watermark window produces the exact same `extract_batch_id`, enabling idempotent local staging, Volume upload, and Bronze audit checks, while distinct watermark windows produce distinct `extract_batch_id` values.

### Bronze Record ID (`_bronze_record_id`)
- Computed as a deterministic **UUIDv5** over:
  ```text
  source_system | source_schema | source_table | business_key | version_column | watermark_column | _record_hash
  ```
- `_extract_batch_id` is intentionally **excluded** from `_bronze_record_id` and `_record_hash`.
- **Result:** The same source record version always maps to the same `_bronze_record_id` regardless of which batch extracted it, whereas a corrected or updated source version receives a new `_bronze_record_id`.

---

## 2. Staging Integrity, Checksums & `_SUCCESS` Markers

Every local batch directory (`staging/<dataset>/<extract_batch_id>/`) is written atomically:

1. Parquet data is written to a temporary file (`part-00000.parquet.tmp`) and hashed (SHA-256) before being moved to `part-00000.parquet`.
2. `_MANIFEST.json` records `extract_batch_id`, `dataset_name`, `watermark_start`, `watermark_end`, `expected_row_count`, `parquet_sha256`, `data_fingerprint`, `schema_fingerprint`, and `schema_columns`.
3. `_SUCCESS` (0-byte completion marker) is **always written last**.

Before uploading (`validate_local_batch()`) and before Spark reads a batch (`validate_volume_batch()`), both `_SUCCESS` and `_MANIFEST.json` must exist, and the Parquet file's SHA-256 and row count must match the manifest.

### Conflict Protection (`BatchConflictError` / `ConflictingBatchError`)
- If an already-committed batch (`_SUCCESS` + `_MANIFEST.json`) exists locally, remotely in the UC Volume, or in `audit.ingestion_batch_log` with the **same** `extract_batch_id` but a **different** `data_fingerprint` or `parquet_sha256`, the pipeline raises an error and aborts without overwriting committed data.
- If the checksum matches, local staging, Volume upload, and Bronze audit short-circuit idempotently.

---

## 3. Watermarks & Three-Day Overlap Window

```mermaid
flowchart TD
    WM["Query control.bronze_watermarks"] --> MODE{"extract_mode?"}
    MODE -->|"full_snapshot"| FULL["watermark_start = None<br/>watermark_end = None"]
    MODE -->|"incremental"| INC["wm_start = last_watermark (or None)<br/>wm_end = PG MAX(source_updated_at)"]
    INC --> OV{"wm_start present?"}
    OV -->|"Yes"| SUB["effective_start = wm_start - 3 days"]
    OV -->|"No (initial)"| INIT["effective_start = None"]
    SUB --> EXT["Extract rows in [effective_start, wm_end]"]
    INIT --> EXT
    FULL --> EXT
    EXT --> EMPTY{"wm_start != None AND<br/>row_count == 0?"}
    EMPTY -->|"Yes"| SKIP["Mark NO_CHANGES<br/>Skip upload & watermark advance"]
    EMPTY -->|"No"| UP["Upload to UC Volume -> Bronze MERGE"]
```

- **Incremental datasets (5):** `store_master`, `product_master`, `product_pricing`, `inventory_movements`, `pos_sales` use `watermark_column: source_updated_at` and `watermark_overlap_days: 3`.
- **Full snapshot dataset (1):** `inventory_opening_snapshot` sets `extract_mode: full_snapshot`, `watermark_column: null`, and `watermark_overlap_days: 0`; it does not use incremental watermarks.
- **Late-arriving records:** `run_e2e.py` does **not** skip extraction when `wm_end <= wm_start`, because the 3-day lookback (`[wm_start - 3 days, wm_end]`) still captures late-arriving records committed within the overlap window.
- **Empty incremental runs:** If `wm_start` is populated and extraction returns `0` rows, `run_e2e.py` marks the dataset `NO_CHANGES`, skips Volume upload, and leaves `control.bronze_watermarks` unchanged.

---

## 4. Bronze Replay Safety & Audit Lifecycle

`process_bronze_batch()` in `lakehouse/bronze_loader.py` executes the following sequence per batch:

1. Validate `_SUCCESS`, `_MANIFEST.json`, and Parquet SHA-256.
2. Check `audit.ingestion_batch_log` for `extract_batch_id`:
   - If `status == 'SUCCESS'` and checksum matches, repair `control.bronze_watermarks` if needed and skip re-merging.
   - If `status == 'SUCCESS'` and checksum differs, raise `ConflictingBatchError`.
3. Upsert `audit.ingestion_batch_log` with `status = 'STARTED'`.
4. Read Parquet (`TIMESTAMP_NTZ` preserved), deduplicate incoming rows by `_bronze_record_id`, and execute:
   ```sql
   MERGE INTO <bronze_table> AS target
   USING _incoming_bronze_batch AS source
   ON target._bronze_record_id = source._bronze_record_id
   WHEN NOT MATCHED THEN INSERT *
   ```
5. **Post-MERGE verification:** Perform a `left_semi` join between distinct incoming `_bronze_record_id` values and `<bronze_table>` to confirm every incoming record exists in Bronze.
   - *Why `left_semi` on `_bronze_record_id` instead of filtering by `_extract_batch_id`:* Overlapping 3-day windows and cross-batch replays introduce rows whose `_bronze_record_id` was already committed under an earlier `_extract_batch_id`. Those rows are not re-inserted by `WHEN NOT MATCHED THEN INSERT *`, so verifying `_bronze_record_id` presence guarantees both zero duplicates and safe overlap replays.
6. Upsert `audit.ingestion_batch_log` to `SUCCESS` and advance `control.bronze_watermarks` to `manifest["watermark_end"]`.

---

## 5. Silver Checkpointing, SCD2, Pricing & Quarantine

`process_silver_dataset()` in `lakehouse/silver_processor.py` processes datasets in `DATASET_ORDER` (`store_master` → `product_master` → `product_pricing` → `inventory_opening_snapshot` → `inventory_movements` → `pos_sales`) in 10,000-row chunks:

1. **Bronze Audit Gate:** `read_bronze_chunk()` joins Bronze records against `audit.ingestion_batch_log` (`status = 'SUCCESS'`) using a `left_semi` join, ensuring Silver never consumes uncommitted or failed Bronze batches.
2. **Cursor Checkpointing:** Reads after `(last_ingested_at_utc, last_bronze_record_id)` from `control.silver_checkpoints` in deterministic order.
3. **Rule Validation & Quarantine:** Invalid records (missing keys, invalid statuses, negative prices/quantities, overlapping pricing/SCD2 intervals) are routed to `quarantine.silver_rejected_records` (`MERGE` deduplicated by `(bronze_record_id, dataset_name, rule_code)`).
4. **SCD2 & Pricing Integrity:**
   - `dim_store_history` and `dim_product_history` maintain gapless `effective_from` / `effective_to` chains and `is_current` flags.
   - `dim_product_pricing` enforces non-overlapping `[effective_from, effective_to)` intervals per `product_id`.
5. **Audit & Checkpoint Advance:** Records `STARTED` → `SUCCESS`/`FAILED` in `audit.silver_run_log` and advances `control.silver_checkpoints` only after both Silver and Quarantine `MERGE` operations succeed. The Databricks job loops until `records_read == 0` (a zero-row termination pass).

---

## 6. Batch Row Counts vs. Final Table Row Counts

On incremental overlap runs, **extracted batch row counts** differ from **final table row counts**:
- Example from E2E run `e2e-a66221894335`:
  - `inventory_movements` extracted `1,489` rows for the 3-day overlap window `[2026-03-28T12:00:00, 2026-03-31T12:00:00]`, while `bronze.raw_inventory_movements` and `silver.fact_inventory_movements` hold all `32,992` rows.
  - `pos_sales` extracted `1,442` rows for the same 3-day overlap window, while `bronze.raw_pos_sales` and `silver.fact_pos_sales` hold all `32,209` rows.
- Because all `1,489` and `1,442` overlapping `_bronze_record_id` values already existed in Bronze, Delta `MERGE` inserted `0` duplicate rows and Silver's cursor read `0` new rows.

---

## 7. Failure & Recovery Behavior

- **Fail-Fast Stage Propagation:** Failure in `preflight_databricks`, `watermark_lookup`, `extract_parquet`, `upload_volume`, `databricks_bronze_silver`, `dbt_build`, or `metricflow_validate` halts downstream stages immediately.
- **Lock & Report Guarantees:** For `run_e2e.py`, `staging/.e2e_pipeline.lock` is always released and `staging/runs/<pipeline_run_id>.json` (with secret redaction) is always written in `finally:`, including on `TimeoutError` (`TIMED_OUT`) and `KeyboardInterrupt` (`CANCELED`, exit code `130`). For Airflow runs, `publish_execution_summary` (`trigger_rule="all_done"`) writes `staging/runs/<pipeline_run_id>/execution_summary.json`.
- **Databricks Cancellation:** On timeout or interrupt during the Databricks job stage, `run_e2e.py` requests `jobs.cancel_run()`, waits up to 30 seconds for terminal confirmation, and records `cancellation_requested` and `cancellation_confirmed` in the JSON report.
- **Safe Rerun:** Because Bronze `MERGE`, Volume upload, Silver checkpoints, and `dbt build` are all idempotent, re-running `python -m scripts.run_e2e` after resolving a transient failure safely resumes without duplicating records.

---

## Related Documentation

- [Project Overview](../../README.md)
- [System Architecture](architecture.md)
- [Metric Governance Matrix](metric_governance_matrix.md)
- [Deployment & Operations Guide](../deployment/README.md)
- [Airflow Operational Runbook](../operations/airflow_runbook.md)
- [Artifact Retention](../operations/artifact_retention.md)
