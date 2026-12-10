# Deployment & Operations Guide

## 1. Local Setup (Windows / Python 3.11)

```powershell
py -3.11 -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install --upgrade pip
pip install -e ".[dev]"
```

## 2. Required Environment Variables

Copy `.env.example` to `.env` (never commit `.env` or `dbt/.profiles/profiles.yml`, copied from `dbt/profiles.yml.example`):

| Variable | Purpose |
|---|---|
| `PGHOST`, `PGPORT`, `PGDATABASE`, `PGUSER`, `PGPASSWORD` | Read-only PostgreSQL source (`retail_reader`) |
| `DATABRICKS_HOST` | Workspace URL (e.g. `https://<workspace>.cloud.databricks.com`) |
| `DATABRICKS_TOKEN` | Databricks PAT or OAuth token (`unity-catalog`, `files`, `sql` scopes) |
| `DATABRICKS_HTTP_PATH` | SQL Warehouse HTTP path (`/sql/1.0/warehouses/<warehouse_id>`) |
| `DATABRICKS_CATALOG` | Target Unity Catalog catalog (`retail_lakehouse`) |
| `DATABRICKS_VOLUME_SCHEMA` | Landing Volume schema (`bronze`) |
| `DATABRICKS_VOLUME_NAME` | Landing Volume name (`raw_extracts`) |

## 3. CI Workflow Behavior (`.github/workflows/ci.yml`)

Triggered on `push` and `pull_request` to `main` / `master`:
- Creates an isolated Python 3.11 `.venv` and runs `pip install -e ".[dev]"`.
- Runs `ruff check .` (linting).
- Runs `pytest tests/unit -v` (all offline unit tests; no PostgreSQL or Databricks required).
- Runs `dbt parse --no-partial-parse` offline against `dbt/profiles.yml.example` using placeholder environment variables (no production credentials) and verifies `dbt/target/semantic_manifest.json` (`4` semantic models, `8` metrics, `1` time spine).

## 4. Databricks Authentication & Permissions

- **Authentication:** Use `databricks auth login --host https://<workspace>.cloud.databricks.com` (OAuth U2M) or a scoped PAT in `.env` / `~/.databrickscfg`. Never hardcode tokens.
- **Required Unity Catalog & Compute Permissions:**
  - `USE CATALOG` on `retail_lakehouse`
  - `USE SCHEMA`, `CREATE TABLE`, `SELECT`, `MODIFY` on `bronze`, `silver`, `gold`, `quarantine`, `audit`, `control`
  - `READ VOLUME`, `WRITE VOLUME` on `retail_lakehouse.bronze.raw_extracts`
  - `CAN USE` on the Serverless SQL Warehouse

## 5. Asset Bundle Deployment Commands (`deployment/databricks.yml`)

```powershell
databricks bundle validate -c deployment\databricks.yml
databricks bundle deploy -c deployment\databricks.yml -t dev
```

## 6. Running the Pipeline

1. **Automated Local End-to-End Orchestrator:**
   ```powershell
   .\.venv\Scripts\python.exe -m scripts.run_e2e --dry-run
   .\.venv\Scripts\python.exe -m scripts.run_e2e --target dev
   ```
   Coordinates watermark lookup (`control.bronze_watermarks`), PostgreSQL extraction, UC Volume upload, Databricks Bronze/Silver job execution, `dbt build`, and `mf validate-configs`, writing a local JSON summary under `staging/runs/`.

2. **Manual Step-by-Step Execution:**
   - **Extract & Upload from PostgreSQL to UC Volume:**
     ```powershell
     .\.venv\Scripts\python.exe -m ingestion.cli --dataset all --upload
     ```
   - **Run Bronze & Silver on Databricks Serverless:**
     Trigger the `[dev] Retail Lakehouse Bronze & Silver` job (`lakehouse/jobs/run_bronze_and_silver.py`).
   - **Build & Test Gold via dbt-databricks:**
     ```powershell
     dbt build --project-dir dbt --profiles-dir <path_to_profiles_dir>
     ```

3. **Containerized Apache Airflow Orchestration:**
   See [Airflow Quickstart](../operations/airflow_quickstart.md), [Airflow Operational Runbook](../operations/airflow_runbook.md), and [Artifact Retention](../operations/artifact_retention.md) for Docker Compose setup, DAG execution, and retention cleanup.

## 7. Validation Commands & Checks

- **Local offline validation:**
  ```powershell
  .\.venv\Scripts\ruff.exe check .
  .\.venv\Scripts\pytest.exe tests\unit -v
  dbt parse --project-dir dbt --profiles-dir <ci_profiles_dir>
  ```
- **Live semantic validation (when SQL Warehouse is configured):**
  ```powershell
  .\.venv\Scripts\mf.exe validate-configs --project-dir dbt --profiles-dir <path_to_profiles_dir>
  ```
- **Bronze / Silver / Gold reconciliation invariants:**
  - `audit.ingestion_batch_log`: all 6 datasets `status = 'SUCCESS'`
  - `quarantine.silver_rejected_records`: `0` unexpected rejections
  - Inventory balance (`gold.mart_inventory_position`): `4,249,300.26` units (`assert_inventory_balance_reconciles`)
  - POS recognized sales (`gold.fct_pos_sales`): `240,490.58` units, `66,950,600.25` gross (`assert_pos_sales_reconciles`)
