# Retail Analytics Lakehouse

End-to-end analytical lakehouse built on **PostgreSQL**, **Python 3.11**, **Databricks Serverless**, **Delta Lake**, **PySpark**, **dbt-databricks**, **dbt Semantic Layer / MetricFlow**, and **Power BI Desktop**.

The platform ingests operational retail data (stores, products, pricing, inventory opening snapshots, inventory movements, and POS sales) from a read-only PostgreSQL source (`retail_source`) into a governed Databricks Unity Catalog lakehouse (`retail_lakehouse`) using replay-safe batching, Medallion layers, automated data quality tests, and governed semantic metrics.

---

## Architecture Summary

A local Python orchestrator (`scripts/run_e2e.py`) coordinates all seven stages of the pipeline:

1. **Preflight & Concurrency Guard** — Validates local configuration, `.venv` executables, exclusive local staging lock, and checks for active Databricks job runs.
2. **Watermark Lookup** — Queries `control.bronze_watermarks` via the Databricks SQL Warehouse for incremental datasets.
3. **Local Extraction** — Extracts PostgreSQL tables via `psycopg3` into explicitly typed PyArrow Parquet batches (`TIMESTAMP_NTZ` preserved) with `_MANIFEST.json` (SHA-256 + row count + fingerprints) and `_SUCCESS` markers.
4. **Unity Catalog Volume Upload** — Idempotently uploads staged batches to `/Volumes/<catalog>/bronze/raw_extracts/` using `databricks-sdk`.
5. **Databricks Bronze & Silver Job** — Triggers the deployed Databricks Serverless Asset Bundle job (`lakehouse/jobs/run_bronze_and_silver.py`) to run Delta Lake Bronze ingestion and chunked Silver curation.
6. **dbt Gold Build & Tests** — Runs `dbt build` to materialize staging/intermediate views, 13 Gold tables, and 30 data/reconciliation tests.
7. **MetricFlow Semantic Validation** — Runs `mf validate-configs` against the live SQL Warehouse to verify semantic models, time spine, and governed metrics.

For the full system diagram, local-vs-Databricks execution boundaries, and design decisions, see [docs/architecture/architecture.md](docs/architecture/architecture.md).

---

## Technology Stack & Responsibilities

| Technology | Responsibility |
|---|---|
| **PostgreSQL (`retail_source`)** | Read-only operational source system (`master_data`, `inventory`, `pos` schemas). |
| **Python 3.11 (`psycopg3`, `pyarrow`, `pydantic`)** | Schema-drift checks, deterministic batch/record hashing, Parquet generation, and E2E orchestration (`ingestion/`, `scripts/run_e2e.py`). |
| **Apache Airflow (`2.10.4`, Docker Compose)** | Containerized `LocalExecutor` DAG (`dags/retail_analytics_lakehouse_dag.py`) with retry-stable ingestion planning, `DatabricksRunNowOperator`, isolated `dbt_venv`, and execution summaries. |
| **Databricks Unity Catalog Volumes** | Immutable landing zone for staged Parquet batches, manifests, and `_SUCCESS` markers. |
| **Databricks Serverless & Delta Lake (PySpark)** | Replay-safe Bronze `MERGE` ingestion, Silver SCD2/pricing/fact curation, quarantine routing, and checkpointing (`lakehouse/`). |
| **dbt-databricks** | SQL-first Gold layer (`staging` views → `intermediate` views → `marts` tables) and automated schema/reconciliation tests (`dbt/`). |
| **dbt Semantic Layer & MetricFlow** | Governed metric definitions and live warehouse semantic validation (`dbt/models/marts/semantic_models/`). |
| **Power BI Desktop** | Analytical reporting layer importing the 13 Gold tables in Import mode (`bi_serving/powerbi/`). |

---

## Medallion Architecture & Gold Data Model

- **Bronze (`retail_lakehouse.bronze.raw_*`):** Six raw Delta tables mirroring source contracts with audit metadata (`_bronze_record_id`, `_extract_batch_id`, `_record_hash`, `_ingest_run_id`, `_ingested_at_utc`). Append-only and replay-safe via `MERGE ON _bronze_record_id`.
- **Silver (`retail_lakehouse.silver.*` + `quarantine.silver_rejected_records`):** Six curated Delta tables enforcing business-key uniqueness, SCD2 gapless history (`dim_store_history`, `dim_product_history`), non-overlapping pricing intervals (`dim_product_pricing`), movement sign conventions (`fact_inventory_movements`), and per-line `ROUND_HALF_EVEN` POS calculations (`fact_pos_sales`).
- **Gold (`retail_lakehouse.gold.*`):** 13 materialized tables built by dbt:
  - **Core (6):** `dim_date`, `dim_store`, `dim_product`, `dim_product_pricing`, `fct_pos_sales`, `fct_inventory_movements`
  - **Analytical Marts (7):** `mart_daily_sales`, `mart_store_performance`, `mart_product_performance`, `mart_inventory_position`, `mart_inventory_movement_analysis`, `mart_stock_replenishment`, `mart_price_realization`

---

## Governed Semantic Metrics

Defined in `dbt/models/marts/semantic_models/` across **4 semantic models** (`dim_store`, `dim_product`, `inventory_movements`, `pos_sales`) and **1 time spine** (`dim_date`):

- **Sales Metrics:** `total_gross_sales`, `total_net_sales`, `total_units_sold`, `sales_transaction_count`, `average_selling_price`
- **Inventory Movement Metrics:** `inventory_receipts_units`, `inventory_returns_units`, `inventory_sales_depletion_units`

Full metric definitions, filters, additivity rules, and Power BI equivalents are documented in [docs/architecture/metric_governance_matrix.md](docs/architecture/metric_governance_matrix.md).

---

## Reliability Patterns & Data Quality

- **Deterministic Identity & Idempotency:** UUIDv5 `extract_batch_id` (derived from dataset, mode, watermark window, and logical run key) and `_bronze_record_id` prevent duplicate Bronze records across retries and overlapping windows.
- **Staging Integrity:** `_MANIFEST.json` stores SHA-256 checksums, row counts, and data/schema fingerprints; `_SUCCESS` is written last and checked before upload and Bronze ingestion.
- **Incremental Watermarks & Overlap:** Five incremental datasets use `source_updated_at` with a 3-day overlap window to capture late-arriving records; `inventory_opening_snapshot` runs as `full_snapshot` without an incremental watermark.
- **Audit Logs, Checkpoints & Quarantine:** `audit.ingestion_batch_log`, `control.bronze_watermarks`, `audit.silver_run_log`, `control.silver_checkpoints`, and `quarantine.silver_rejected_records` provide end-to-end traceability and crash recovery.

See [docs/architecture/data_flow_and_reliability.md](docs/architecture/data_flow_and_reliability.md) for the complete reliability design.

---

## Verified End-to-End Execution Results

Verified on E2E run **`e2e-a66221894335`** (`SUCCESS`, `424.18s`, all 7 stages passed):

| Layer / Check | Verified Result |
|---|---|
| **Source & Bronze (6 tables)** | `85,081` total rows (`store_master`: 20, `product_master`: 1,000, `product_pricing`: 943, `inventory_opening_snapshot`: 17,917, `inventory_movements`: 32,992, `pos_sales`: 32,209); `0` duplicate `_bronze_record_id` values; `0` failed/stale ingestion batches |
| **Silver (6 tables)** | `85,081` total rows; `0` quarantined records; `0` duplicate business keys, SCD2 overlaps, pricing overlaps, or critical NULLs |
| **Gold (`dbt build`)** | 13 core/mart tables, 8 staging/intermediate views, 30 data tests (`PASS=51 WARN=0 ERROR=0`) |
| **MetricFlow (`mf validate-configs`)** | 4 semantic models, 8 governed metrics, 1 time spine (`ERRORS=0, FUTURE_ERRORS=0, WARNINGS=0`) |
| **Inventory Reconciliation** | Opening `4,488,866.00` + Receipts `913.84` + Returns `11.00` - Sales Depletion `240,490.58` + Adjustments `0.00` = **Remaining Inventory `4,249,300.26`** |
| **POS Reconciliation** | `32,209` recognized sales lines; `240,490.58` units sold; Gross & Net Sales **`66,950,600.25`** (preserves documented `+0.0086` per-line `ROUND_HALF_EVEN` delta vs. unrounded `66,950,600.2414`) |

---

## Running Locally

Follow [docs/deployment/README.md](docs/deployment/README.md) to set up `.venv`, copy `.env.example` to `.env`, configure `dbt/.profiles/profiles.yml`, and deploy the Databricks Asset Bundle (`deployment/databricks.yml`). For containerized Airflow orchestration, see [docs/operations/airflow_quickstart.md](docs/operations/airflow_quickstart.md).

```powershell
# Offline validation (lint + unit tests)
.\.venv\Scripts\ruff.exe check .
.\.venv\Scripts\pytest.exe tests\unit -v

# Dry-run the end-to-end orchestrator (no external connections or writes)
.\.venv\Scripts\python.exe -m scripts.run_e2e --dry-run

# Full end-to-end run against a deployed dev bundle job
.\.venv\Scripts\python.exe -m scripts.run_e2e --target dev --job-id <databricks_job_id> --profiles-dir <path_to_profiles_dir>
```

---

## Known Limitations & Qualifications

- **Static Opening Snapshot:** `inventory_opening_snapshot` is a static opening baseline (`2026-01-01`), not a daily historical snapshot.
- **As-Of Inventory Mart:** `mart_inventory_position` models current as-of inventory balances rather than historical daily inventory time-series.
- **No Cost / Margin Metrics:** Source contracts do not include unit cost, COGS, gross profit, or margin metrics.
- **BI Connectivity:** Power BI Desktop imports the 13 Gold tables directly in Import mode and is not directly connected to MetricFlow; Power BI table import is complete, while full dashboard visual authoring is separate from the data pipeline.
- **Environment Scope:** Validated on Databricks Free Edition (Serverless compute and Serverless SQL Warehouse); the successful E2E run verifies the implemented functional scope and reconciliation invariants rather than enterprise SLAs or high-volume production scale.

---

## Documentation Index

- [Architecture & Component Design](docs/architecture/architecture.md)
- [Data Flow, Replay Safety & Reliability](docs/architecture/data_flow_and_reliability.md)
- [Metric Governance Matrix](docs/architecture/metric_governance_matrix.md)
- [Deployment & Operations Guide](docs/deployment/README.md)
- [Airflow Quickstart](docs/operations/airflow_quickstart.md)
- [Airflow Operational Runbook](docs/operations/airflow_runbook.md)
- [Airflow & Staging Artifact Retention](docs/operations/artifact_retention.md)
- [Power BI Serving Guide](bi_serving/powerbi/README.md)
