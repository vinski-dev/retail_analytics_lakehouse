# System Architecture — Retail Analytics Lakehouse

## 1. End-to-End Architecture

The pipeline separates **local control-plane and extraction work** (Python 3.11) from **cloud compute and storage** (Databricks Serverless, Unity Catalog, Delta Lake, and Serverless SQL Warehouse), coordinated either by the local CLI (`scripts/run_e2e.py`) or containerized Apache Airflow `2.10.4` (`dags/retail_analytics_lakehouse_dag.py`).

```mermaid
flowchart LR
    subgraph Local["Local Execution Environment (Python 3.11)"]
        ORCH["E2E Orchestrator<br/>(scripts/run_e2e.py)"]
        PG[("PostgreSQL<br/>retail_source")]
        EXT["Extractor<br/>(postgres_extractor.py)"]
        STG["Local Staging<br/>Parquet + _MANIFEST.json + _SUCCESS"]
        UPL["Volume Uploader<br/>(volume_uploader.py)"]
        DBT["dbt-databricks<br/>(dbt build)"]
        MF["MetricFlow CLI<br/>(mf validate-configs)"]
        PBI["Power BI Desktop<br/>(Import Mode)"]
    end

    subgraph Databricks["Databricks Workspace & Unity Catalog (retail_lakehouse)"]
        VOL["UC Volume<br/>bronze.raw_extracts"]
        JOB["Serverless Job<br/>(run_bronze_and_silver.py)"]
        BRZ[("Bronze Delta<br/>6 raw_* tables")]
        SLV[("Silver Delta<br/>6 dim/fact tables")]
        QUAR[("Quarantine Delta<br/>silver_rejected_records")]
        CTRL[("Audit & Control<br/>watermarks, checkpoints, logs")]
        GLD[("Gold Delta<br/>13 core & mart tables")]
        SQLWH["Serverless SQL Warehouse"]
    end

    ORCH -->|"1. Query watermarks"| SQLWH
    SQLWH -.->|"control.bronze_watermarks"| CTRL
    ORCH -->|"2. Trigger extract"| EXT
    PG -->|"Read-only SELECT"| EXT
    EXT --> STG
    STG --> UPL
    ORCH -->|"3. Trigger upload"| UPL
    UPL -->|"databricks-sdk Files API"| VOL
    ORCH -->|"4. jobs.run_now & wait"| JOB
    VOL --> JOB
    JOB --> BRZ
    JOB --> SLV
    JOB --> QUAR
    JOB --> CTRL
    ORCH -->|"5. dbt build"| DBT
    DBT -->|"SQL over Warehouse"| SQLWH
    SQLWH --> GLD
    ORCH -->|"6. validate-configs"| MF
    MF -->|"Live DW validation"| SQLWH
    GLD -->|"Import 13 Gold tables"| PBI
```

---

## 2. Local vs. Databricks Execution Boundaries

| Boundary | Components | Responsibilities |
|---|---|---|
| **Local Orchestrator (`scripts/run_e2e.py` or `dags/retail_analytics_lakehouse_dag.py`)** | Preflight, lock/planner, watermark lookup, extraction, upload, job orchestration, subprocess runner | `scripts/run_e2e.py` acquires `staging/.e2e_pipeline.lock`; Airflow (`docker-compose.yml`, `LocalExecutor`) uses `ingestion/airflow_planner.py`, `DatabricksRunNowOperator`, and `/opt/airflow/dbt_venv`. Both check active Databricks runs, resolve watermarks, invoke `extract_dataset_to_parquet()` and `upload_batch_to_volume()`, run Databricks Bronze/Silver, and execute `dbt build` + `mf validate-configs` with secret redaction. |
| **Databricks Serverless Job (`lakehouse/jobs/run_bronze_and_silver.py`)** | `DatabricksSparkBatchExecutor`, `DatabricksSparkSilverExecutor` | Runs inside Databricks Serverless (`client: "2"`). Uses `resolve_repo_root()` (supporting both `__file__` and `ipykernel` `exec` contexts without `__file__`) and executes Bronze `MERGE` + chunked Silver curation across `DATASET_ORDER`. |
| **Databricks Serverless SQL Warehouse** | `dbt-databricks`, `mf validate-configs`, Power BI Desktop, watermark lookup | Serves SQL execution for `control.bronze_watermarks` reads, Gold table materialization, 30 dbt tests, MetricFlow live warehouse validation, and Power BI Import refreshes. |

---

## 3. Key Design Decisions

### Separate Orchestration & Compute
- **Why:** PostgreSQL (`retail_source`) runs locally while Bronze/Silver transformations require Spark/Delta on Databricks. Extracting locally to typed Parquet batches with `_MANIFEST.json` and `_SUCCESS` markers decouples source connectivity from cloud Spark compute and makes Volume delivery atomic and resumable.
- **Asset Bundle Deployment:** [deployment/databricks.yml](../../deployment/databricks.yml) syncs `lakehouse/`, `ingestion/`, and `config/` to Databricks and enforces `max_concurrent_runs: 1` and `timeout_seconds: 1800`. The orchestrator requires the bundle to be pre-deployed and does not deploy bundles at runtime.

### Timestamp Handling (`TIMESTAMP_NTZ` vs. UTC)
- **Business Timestamps (`TIMESTAMP_NTZ`):** Source columns such as `source_updated_at`, `movement_timestamp`, `transaction_timestamp`, `effective_from`, and `effective_to` represent store-local wall-clock times (`TIMESTAMP WITHOUT TIME ZONE` in PostgreSQL).
  - `postgres_extractor.py` explicitly rejects timezone-aware business timestamps and writes PyArrow `timestamp("us", tz=None)`.
  - Delta tables enable `'delta.feature.timestampNtz' = 'supported'` so `TIMESTAMP_NTZ` values round-trip without UTC shifting across DST boundaries.
- **Operational Audit Timestamps (`UTC`):** Platform audit and control columns (`_extracted_at_utc`, `_ingested_at_utc`, `_silver_processed_at`, `started_at_utc`, `completed_at_utc`, `updated_at_utc`) are stored as timezone-aware UTC timestamps (`TIMESTAMP`).

### Why `mart_inventory_position` Is Modeled As-Of (Not Historical Time-Series)
- `inventory_opening_snapshot` provides a single static opening baseline (`2026-01-01`), not daily historical inventory snapshots.
- `mart_inventory_position` combines `fact_inventory_opening_snapshot` with aggregated `fact_inventory_movements` at the `(store_id, product_id)` grain to compute current as-of `on_hand_quantity` (`4,249,300.26` total units as of `2026-03-31`).
- Because there is no daily snapshot fact table (`fct_inventory_daily_snapshot`), `on_hand_quantity` is semi-additive across `(store_id, product_id)` and is intentionally governed in Gold/Power BI rather than as a time-series MetricFlow metric. See [metric_governance_matrix.md](metric_governance_matrix.md).

### POS Line-Item Rounding (`ROUND_HALF_EVEN`)
- Silver `fact_pos_sales` computes `gross_line_amount` and `net_line_amount` per line using Python `Decimal.quantize(Decimal("0.01"))` (`ROUND_HALF_EVEN`), matching the validated `66,950,600.25` baseline (preserving the documented `+0.0086` delta vs. unrounded `66,950,600.2414`).

---

## Related Documentation

- [Project Overview](../../README.md)
- [Data Flow, Replay Safety & Reliability](data_flow_and_reliability.md)
- [Metric Governance Matrix](metric_governance_matrix.md)
- [Deployment & Operations Guide](../deployment/README.md)
- [Airflow Quickstart](../operations/airflow_quickstart.md)
- [Airflow Operational Runbook](../operations/airflow_runbook.md)
- [Power BI Serving Guide](../../bi_serving/powerbi/README.md)
