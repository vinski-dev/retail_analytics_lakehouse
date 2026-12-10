# Apache Airflow Operational Runbook (`retail_analytics_lakehouse`)

This runbook documents safe operation, diagnostics, recovery, data integrity verification, and security maintenance for the **Retail Analytics Lakehouse** Apache Airflow `2.10.4` (`LocalExecutor`) Docker Compose deployment.

- **DAG IDs:** `retail_analytics_lakehouse` (main pipeline, `schedule=None`, paused by default) and `retail_analytics_failure_observability_test` (isolated failure-path validation DAG, `schedule=None`, paused by default)
- **Host Airflow UI:** `http://localhost:<AIRFLOW_WEBSERVER_PORT>` (`8080` default in `.env.example`, or e.g. `8082` if overridden in `.env`)
- **Supporting docs:** [airflow_quickstart.md](airflow_quickstart.md) | [artifact_retention.md](artifact_retention.md)

> **Production Warning:** Do **not** enable automatic scheduling (`schedule=None`) or attempt `target="prod"` runs until a dedicated production Databricks job ID, production catalog/warehouse credentials, secret manager integration, and automated retention are configured. The DAG intentionally blocks `target="prod"` in `resolve_databricks_job_id_for_target` and `validate_dbt_target`.

---

## 1. Starting and Stopping Airflow

From `D:\dev\retail\retail_analytics_lakehouse`:

```powershell
# [Read-only] Validate compose configuration before starting
docker compose config --quiet

# [State-changing] Start PostgreSQL, airflow-scheduler, and airflow-webserver (preserves metadata DB volume)
docker compose up -d

# [State-changing] Stop services without removing containers or volumes
docker compose stop
```

> **Destructive Warning:** Never run `docker compose down -v` in normal operations. `-v` permanently deletes `retail_analytics_lakehouse_airflow-postgres-db-volume` (all Airflow users, run history, and XComs).

---

## 2. Checking Docker Compose & Airflow Service Health

```powershell
# [Read-only] Check container statuses and healthchecks
docker compose ps -a

# [Read-only] Check webserver (port 8080 inside container -> AIRFLOW_WEBSERVER_PORT on host) and scheduler (8974)
docker compose exec -T airflow-webserver curl -f http://localhost:8080/health
docker compose exec -T airflow-scheduler curl -f http://localhost:8974/health

# [Read-only] Confirm zero DAG import errors
docker compose exec -T airflow-scheduler airflow dags list-import-errors
```

Expected healthy state: `postgres` (`healthy`), `airflow-scheduler` (`healthy`), `airflow-webserver` (`healthy`), and `airflow-init` (`Exited (0)`).

---

## 3. Triggering a Controlled Manual Development Run

Always verify service health and confirm no active run is in progress before unpausing:

```powershell
# [Read-only] Confirm zero import errors and check recent runs
docker compose exec -T airflow-scheduler airflow dags list-import-errors
docker compose exec -T airflow-scheduler airflow dags list-runs --dag-id retail_analytics_lakehouse

# [State-changing] Unpause, trigger exactly ONE manual dev run, then re-pause after completion
docker compose exec -T airflow-scheduler airflow dags unpause retail_analytics_lakehouse
docker compose exec -T airflow-scheduler airflow dags trigger retail_analytics_lakehouse
```

Once the run reaches `success` or `failed`, pause the DAG again:

```powershell
# [State-changing] Re-pause the DAG
docker compose exec -T airflow-scheduler airflow dags pause retail_analytics_lakehouse
```

---

## 4. Recent DAG Run Diagnostics (Read-Only)

```powershell
# [Read-only] List all/recent DAG runs
docker compose exec -T airflow-scheduler airflow dags list-runs --dag-id retail_analytics_lakehouse

# [Read-only] List failed DAG runs
docker compose exec -T airflow-scheduler airflow dags list-runs --dag-id retail_analytics_lakehouse --state failed

# [Read-only] Inspect a specific DAG run (filter by run_id)
docker compose exec -T airflow-scheduler airflow dags list-runs --dag-id retail_analytics_lakehouse | Select-String "<dag_run_id>"

# [Read-only] Inspect task instances for a specific DAG run (use run_id or execution_date)
docker compose exec -T airflow-scheduler airflow tasks states-for-dag-run retail_analytics_lakehouse "<dag_run_id>"

# [Read-only] Filter for failed or upstream_failed tasks in a DAG run
docker compose exec -T airflow-scheduler airflow tasks states-for-dag-run retail_analytics_lakehouse "<dag_run_id>" | Select-String -Pattern "failed|upstream_failed"
```

---

## 5. Execution Summary Inspection

`publish_execution_summary` uses `trigger_rule="all_done"`, so it executes on both `SUCCESS` and `FAILED` runs and atomically writes a redacted summary to:

`./staging/runs/<pipeline_run_id>/execution_summary.json`

> **Missing Summary Note:** A missing `execution_summary.json` does **not** mean the pipeline succeeded or failed cleanly—it may indicate an early failure before `pipeline_run_id` resolution, a scheduler interruption, or a summary-generation error. Always check `airflow dags list-runs` and `airflow tasks states-for-dag-run` as well.

### Inspect Persisted Summary JSON (PowerShell)

```powershell
# [Read-only] Derive pipeline_run_id from dag_run_id and inspect key fields
$dagRunId = "<dag_run_id>"
$pipelineRunId = .\.venv\Scripts\python.exe -c "from ingestion.airflow_planner import build_pipeline_run_id; print(build_pipeline_run_id('$dagRunId'))"
Get-Content ".\staging\runs\$pipelineRunId\execution_summary.json" -Raw | ConvertFrom-Json | Select-Object dag_id, dag_run_id, pipeline_run_id, target, status, total_duration_seconds, failed_tasks, databricks_run_id, databricks_run_page_url, dbt_invocation_id, dbt_models_passed, dbt_tests_passed, mf_status

# [Read-only] Inspect per-task status and duration telemetry
(Get-Content ".\staging\runs\$pipelineRunId\execution_summary.json" -Raw | ConvertFrom-Json).task_statuses | Format-List

# [Read-only] Inspect per-dataset extraction counts
(Get-Content ".\staging\runs\$pipelineRunId\execution_summary.json" -Raw | ConvertFrom-Json).dataset_results | Format-Table
```

### Inspect Summary XCom (Airflow UI or CLI)

- **Airflow UI:** `http://localhost:<AIRFLOW_WEBSERVER_PORT>` -> **DAGs** -> `retail_analytics_lakehouse` -> select run -> `publish_execution_summary` -> **XCom** tab.
- **CLI (Read-only):**

```powershell
docker compose exec -T airflow-scheduler python -c "import json; from airflow.models import XCom; print(json.dumps(XCom.get_one(run_id='<dag_run_id>', task_id='publish_execution_summary', dag_id='retail_analytics_lakehouse', key='return_value'), indent=2, default=str))"
```

### Operational Summary CLI (`scripts/airflow_run_report.py`)

`scripts/airflow_run_report.py` is a read-only Python standard-library CLI that inspects **local persisted `execution_summary.json` files only** (it does **not** query Airflow metadata or Databricks directly; missing summaries or incomplete runs without `execution_summary.json` will not appear as normal executions):

```powershell
# [Read-only] Aggregate summary across persisted runs
.\.venv\Scripts\python.exe scripts/airflow_run_report.py summary

# [Read-only] List newest runs (optionally filter by status and limit)
.\.venv\Scripts\python.exe scripts/airflow_run_report.py list --limit 10
.\.venv\Scripts\python.exe scripts/airflow_run_report.py list --status FAILED

# [Read-only] Show full formatted details for one run
.\.venv\Scripts\python.exe scripts/airflow_run_report.py show "<pipeline_run_id>"

# [Read-only] Print formatted JSON for one run
.\.venv\Scripts\python.exe scripts/airflow_run_report.py json "<pipeline_run_id>"
```

---

## 6. Interrupted Ingestion Plan Recovery

- **Storage path:** `./staging/runs/<pipeline_run_id>/ingestion_plan.json`.
- **Identity mapping:** `pipeline_run_id` is deterministically hashed from `dag_run_id` (`e2e-<12-hex>` via `build_pipeline_run_id(dag_run_id)`). Leave `pipeline_run_id` blank when triggering from the Airflow UI—do **not** pass literal `"null"`, which writes artifacts to `staging/runs/null/`.
- **Plan reuse:** On task retry within the **same** `dag_run_id`, `resolve_or_load_ingestion_plan()` loads and validates the existing `ingestion_plan.json` (`validate_persisted_plan`) rather than re-querying watermarks.
- **New DAG run:** Triggering a **new** manual DAG run generates a new `dag_run_id` -> new `pipeline_run_id` -> new `ingestion_plan.json` queried from current `bronze_watermarks` and `MAX(source_updated_at)`.
- **Do not manually edit `ingestion_plan.json`:** `validate_persisted_plan()` recomputes `effective_watermark_start` and `expected_extract_batch_id` (UUIDv5) and raises `ValueError` on any mismatch.
- **Interval backfill limitation:** The planner queries current `bronze_watermarks` and source `MAX(watermark_column)` rather than Airflow `logical_date`/`data_interval_start`, so interval-based historical backfills are **not** supported.
- **Retry vs. new run:**
  - If extraction/upload fails on a transient error (network/timeout), clearing `extract_and_upload_sources` in the **same** DAG run is safe: deterministic batch IDs and `upload_batch_to_volume` checksum checks skip already-committed identical files and fail fast on `BatchConflictError`.
  - If Databricks succeeds (e.g., `<databricks_run_id>`) and a later task (`run_dbt_build_and_test` or `run_metricflow_validation`) fails, clear **only** the failed downstream task—do not re-trigger a full DAG run unless new source data needs extraction.

---

## 7. Stuck-Run Diagnosis (Step-by-Step)

Do **not** manually edit rows in the Airflow metadata database. Run these read-only checks in order:

```powershell
# 1. [Read-only] Docker Compose container health
docker compose ps -a

# 2. [Read-only] Airflow scheduler & webserver health endpoints
docker compose exec -T airflow-scheduler curl -f http://localhost:8974/health
docker compose exec -T airflow-webserver curl -f http://localhost:8080/health

# 3. [Read-only] Active/running DAG runs
docker compose exec -T airflow-scheduler airflow dags list-runs --dag-id retail_analytics_lakehouse --state running

# 4. [Read-only] Task states and timestamps for the active run
docker compose exec -T airflow-scheduler airflow tasks states-for-dag-run retail_analytics_lakehouse "<dag_run_id>"
```

5. **Distinguish root cause:**
   - **Failed run:** `DagRun.state == failed`; inspect `execution_summary.json` (`failed_tasks`) and Airflow task logs (`./airflow/logs/dag_id=retail_analytics_lakehouse/`).
   - **Databricks job still running:** `run_databricks_bronze_silver` is `running` (<40m); check the `run_page_url` in the task log or XCom. Databricks timeout is `1800s` (30m) and Airflow `execution_timeout` is `2400s` (40m).
   - **Genuinely stuck task:** A task exceeds expected duration (`extract_and_upload_sources` >15m, `run_databricks_bronze_silver` >40m, `run_dbt_build_and_test` >20m, `run_metricflow_validation` >10m) without `execution_timeout` firing.
   - **Scheduler not processing tasks:** `airflow-scheduler` health check fails on `http://localhost:8974/health` or tasks stay `queued`/`scheduled` indefinitely.
   - **Completed pipeline with failed notification:** `publish_execution_summary` succeeded (`execution_summary.json` shows `status: SUCCESS` or `FAILED`), while `airflow-scheduler` task logs show `WARNING - Webhook notification failed`.

---

## 8. Safe Recovery Procedures by Failure Stage

> **General Rule:** Never clear successful upstream tasks (`validate_config`, `resolve_ingestion_plan`, `extract_and_upload_sources`, `run_databricks_bronze_silver`) unless a specific technical failure requires re-running from that stage.

| Failure Case | Inspect First | Safe to Clear Failed Task? | When to Trigger New DAG Run / Escalate |
|---|---|---|---|
| **Extraction / Upload (`extract_and_upload_sources`)** | Task log (`on_task_failure_callback`), `ingestion_plan.json`, `_MANIFEST.json` | **Yes** for transient PG/network errors; **No** if `BatchConflictError` | On `BatchConflictError`, investigate checksum/watermark mismatch in Databricks `ingestion_batch_log` before any new run. |
| **Databricks (`run_databricks_bronze_silver`)** | Task log `run_id` / `run_page_url`, Databricks job `878131971175656` UI | **Verify Databricks state first.** If Airflow lost polling connection while Databricks succeeded, do not re-run unnecessarily; if Databricks failed, clear after fixing root cause. | Uses `idempotency_token` = `pipeline_run_id`. Trigger a new DAG run only if a fresh `pipeline_run_id` is needed after resolving upstream issues. |
| **dbt (`run_dbt_build_and_test`)** | `./staging/runs/<pipeline_run_id>/dbt/logs/dbt.log`, `dbt/target/run_results.json` | **Yes** (`retries=0`, `execution_timeout=20m`, subprocess `900s`). | Only after fixing dbt/warehouse issue; Bronze/Silver data is already committed. |
| **MetricFlow (`run_metricflow_validation`)** | `./staging/runs/<pipeline_run_id>/metricflow/stdout.log`, `stderr.log`, `logs/metricflow.log` | **Yes** (read-only warehouse validation; `execution_timeout=10m`, subprocess `300s`). | Only if Gold models need rebuilding via dbt first. |
| **Summary (`publish_execution_summary`)** | Task log & `./staging/runs/<pipeline_run_id>/execution_summary.json` | **Yes** (`all_done`, read-only XCom aggregation). | Does not affect Bronze/Silver/Gold data. |
| **Scheduler / Webserver Restart** | `docker compose ps -a`, container logs | Restart/recreate only Airflow containers (`--no-deps --force-recreate`). | Never run `docker compose down -v`. |
| **Docker Service Failure (`Errno 5` / `500`)** | `docker version`, `docker info`, `docker compose ps -a` | Restart Docker Desktop, then verify `postgres` -> `airflow-scheduler` -> `airflow-webserver` become `healthy`. | Recreate Airflow containers with `--no-deps --force-recreate` if needed. |

Example safe single-task clear command (run only after diagnosis):

```powershell
# [State-changing] Clear ONLY the failed task (without downstream/upstream cascade unless intended)
docker compose exec -T airflow-scheduler airflow tasks clear retail_analytics_lakehouse --task-regex "^<task_id>$" --start-date "<execution_date>" --end-date "<execution_date>" --yes
```

---

## 9. Post-Recovery Data Integrity Verification (Read-Only SQL)

Run these read-only `SELECT` queries against Databricks SQL Warehouse (`retail_lakehouse`) after recovery:

```sql
-- 1. Verify no unexpected FAILED or STARTED ingestion batches
SELECT status, COUNT(*) AS batch_count
FROM retail_lakehouse.audit.ingestion_batch_log
GROUP BY status
ORDER BY status;

-- 2. Inspect latest ingestion batches and row counts
SELECT extract_batch_id, dataset_name, extract_mode, expected_row_count, committed_row_count, status, completed_at_utc
FROM retail_lakehouse.audit.ingestion_batch_log
ORDER BY started_at_utc DESC
LIMIT 12;

-- 3. Verify no duplicate batch IDs or row-count mismatches
SELECT extract_batch_id, COUNT(*) AS occurrences
FROM retail_lakehouse.audit.ingestion_batch_log
GROUP BY extract_batch_id
HAVING COUNT(*) > 1;

SELECT extract_batch_id, dataset_name, expected_row_count, committed_row_count, status
FROM retail_lakehouse.audit.ingestion_batch_log
WHERE status = 'SUCCESS' AND expected_row_count <> committed_row_count;

-- 4. Verify Bronze watermarks are consistent and monotonically advanced
SELECT dataset_name, last_watermark, last_extract_batch_id, updated_at_utc
FROM retail_lakehouse.control.bronze_watermarks
ORDER BY dataset_name;

-- 5. Verify Silver run log has no unexpected FAILED or STARTED runs
SELECT status, COUNT(*) AS run_count
FROM retail_lakehouse.audit.silver_run_log
GROUP BY status
ORDER BY status;

-- 6. Verify Silver checkpoints across all 6 datasets
SELECT dataset_name, last_ingested_at_utc, last_bronze_record_id, rows_processed, updated_at_utc
FROM retail_lakehouse.control.silver_checkpoints
ORDER BY dataset_name;

-- 7. Verify quarantine record count (expected 0 on clean runs)
SELECT COUNT(*) AS quarantined_rows
FROM retail_lakehouse.quarantine.silver_rejected_records;
```

---

## 10. Webhook Operations (`AIRFLOW_ALERT_WEBHOOK_URL`)

- **Configuration:** `AIRFLOW_ALERT_WEBHOOK_URL` in `.env` (gitignored). Empty or unset disables notifications (`DISABLED` status, no HTTP requests).
- **Best-effort:** Failure (`pipeline_failure`) and completion (`pipeline_completion`) notifications use a 5-second timeout and never mask task errors, alter DAG status, or block `execution_summary.json` persistence.
- **Source of truth:** The Airflow UI (`http://localhost:<AIRFLOW_WEBSERVER_PORT>`), Airflow task logs, and `./staging/runs/<pipeline_run_id>/execution_summary.json` remain the authoritative source of truth.
- **Disabling notifications:** Clear `AIRFLOW_ALERT_WEBHOOK_URL=` in `.env` and recreate the Airflow services:

```powershell
# [State-changing] Apply cleared AIRFLOW_ALERT_WEBHOOK_URL without touching volumes
docker compose up -d --no-deps --force-recreate airflow-scheduler airflow-webserver
```

---

## 11. Artifact Retention Safety

See [artifact_retention.md](artifact_retention.md) for full details on `scripts/cleanup_airflow_artifacts.py`:
- **Dry-run is the default:** Run `.\.venv\Scripts\python.exe scripts/cleanup_airflow_artifacts.py --dry-run` to inspect candidates safely.
- **Explicit confirmation required:** Actual deletion (`--apply --yes` or interactive `DELETE`) must never be run without reviewing the exact dry-run candidate list and obtaining approval.
- **Protected artifacts:** Dataset batch directories (`staging/<dataset>/<batch_id>/`), failed/active/queued/orphaned/unknown runs, and `retail_analytics_lakehouse_airflow-postgres-db-volume` are always protected.

---

## 12. Security & Metadata DB Maintenance

- **Fernet & Webserver keys:** `AIRFLOW__CORE__FERNET_KEY` and `AIRFLOW__WEBSERVER__SECRET_KEY` live only in `.env` (gitignored). Never rotate `FERNET_KEY` casually on an active database without re-encrypting stored values.
- **Administrator password rotation:** The local `airflow` password was rotated away from the initial default. Rotate interactively via:

```powershell
# [State-changing] Interactive password rotation (never pass password as CLI argument)
docker compose exec airflow-webserver airflow users reset-password -u airflow
```

Keep `AIRFLOW_WWW_USER_PASSWORD` in `.env` aligned after rotation so future fresh initializations match. If `.env` and `ab_user` diverge, `ab_user` in the metadata DB is the source of truth—reset via `airflow users reset-password -u airflow` and update `.env`.

- **Metadata DB backup (before major upgrades/rotations):**

```powershell
# [Read-only export] Back up Airflow metadata DB outside tracked Git paths
docker compose exec -T postgres pg_dump -U airflow -d airflow > .\staging\airflow_metadata_backup.sql
```
