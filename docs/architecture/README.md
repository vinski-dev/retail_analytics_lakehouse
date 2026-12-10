# Retail Analytics Lakehouse — Architecture & Design

## Overview

Downstream analytical lakehouse consuming from PostgreSQL `retail_source` (read-only) into Databricks Unity Catalog (`retail_lakehouse`) with Delta Lake, PySpark, `dbt-databricks`, and Power BI.

## Key Architectural Decisions

1. **Connectivity:** Local Python (`psycopg3`) extracts `retail_source` to `TIMESTAMP_NTZ`-safe Parquet batches (`_MANIFEST.json` + `_SUCCESS` marker) and uploads via `databricks-sdk` to Unity Catalog Volumes (`/Volumes/retail_lakehouse/bronze/raw_extracts/`).
2. **Bronze Layer (`retail_lakehouse.bronze.raw_<dataset>`):** Separate Delta tables per dataset, append/replay-safe via Delta `MERGE ON _bronze_record_id`, explicit `STARTED -> SUCCESS/FAILED` audit lifecycle, independent from Silver checkpoints.
3. **Silver Layer (`retail_lakehouse.silver.*` + `quarantine.silver_rejected_records`):** PySpark 5-step chunked sequence (`Read Bronze -> Validate -> MERGE Silver -> MERGE Quarantine -> Advance silver_checkpoints`). Uses `bround(..., 2)` (`ROUND_HALF_EVEN`) for POS line amounts to preserve exact reconciliation (`66,950,600.25` vs unrounded `66,950,600.2414`, `+0.0086` delta).
4. **Gold Layer (`retail_lakehouse.gold.*`):** `dbt-databricks` (`staging` views -> `intermediate` views -> `marts` core & analytical tables) plus MetricFlow semantic validation (`dbt/models/marts/semantic_models/`). Includes `mart_price_realization` (no COGS/margin/synthetic cost) and explicit as-of inventory calculation (`4,249,300.26` units as of `2026-03-31`).
5. **Timestamps:** Source-local `TIMESTAMP WITHOUT TIME ZONE` preserved end-to-end as `TIMESTAMP_NTZ`, separated from UTC platform audit timestamps (`_extracted_at_utc`, `_ingested_at_utc`, `_silver_processed_at`).
6. **Orchestration:** Coordinated via local CLI (`scripts/run_e2e.py`) or containerized Apache Airflow `2.10.4` (`dags/retail_analytics_lakehouse_dag.py`).

For full system diagrams, execution boundaries, reliability patterns, and metric governance, see [architecture.md](architecture.md), [data_flow_and_reliability.md](data_flow_and_reliability.md), and [metric_governance_matrix.md](metric_governance_matrix.md).
