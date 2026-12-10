# Apache Airflow Quickstart

This guide covers starting, stopping, health-checking, and validating the local Docker Compose Apache Airflow environment for **Retail Analytics Lakehouse**.

For full operational procedures (manual `dev` runs, failure diagnosis, task recovery, password rotation, and metadata DB backups), see [airflow_runbook.md](airflow_runbook.md).

> **Isolation Note:** Airflow runs strictly inside Docker containers (`apache/airflow:2.10.4-python3.11` with `LocalExecutor` and PostgreSQL 16). It is **not** installed into the Windows `.venv` used for Python ingestion, `dbt`, and `pytest`.

---

## 1. Prerequisites

1. **Docker Desktop** running on Windows (Linux containers enabled).
2. Local `.env` file at the repository root (copied from `.env.example` if not already present) with Airflow variables populated:
   - `AIRFLOW_DB_USER`, `AIRFLOW_DB_PASSWORD`, `AIRFLOW_DB_NAME`
   - `AIRFLOW_WWW_USER_USERNAME`, `AIRFLOW_WWW_USER_PASSWORD` (set a strong local password; never commit `.env`)
   - `AIRFLOW__CORE__FERNET_KEY` (generate via `python -c "import base64, os; print(base64.urlsafe_b64encode(os.urandom(32)).decode())"`)
   - `AIRFLOW__WEBSERVER__SECRET_KEY` (generate via `python -c "import secrets; print(secrets.token_urlsafe(48))"`)
   - **Connections:** Set `DATABRICKS_HOST`, `DATABRICKS_TOKEN`, `DATABRICKS_HTTP_PATH`, `DATABRICKS_CATALOG`, and `PG*` (`PGHOST`, `PGPORT`, `PGDATABASE`, `PGUSER`, `PGPASSWORD`) in `.env`. `docker-compose.yml` automatically derives `AIRFLOW_CONN_DATABRICKS_DEFAULT` from `DATABRICKS_HOST`/`DATABRICKS_TOKEN` and defaults container `PGHOST` to `${AIRFLOW_PGHOST:-host.docker.internal}`. Never commit secrets.

---

## 2. Starting Airflow

From the repository root (`D:\dev\retail\retail_analytics_lakehouse`):

```powershell
# 1. Validate compose configuration
docker compose config --quiet

# 2. Initialize metadata DB (only if needed) + start postgres, webserver, and scheduler
docker compose up -d
```

- **Airflow Web UI:** `http://localhost:<AIRFLOW_WEBSERVER_PORT>` (e.g., `http://localhost:8082` when `AIRFLOW_WEBSERVER_PORT=8082` in `.env`, or `8080` by default).
- **DAG IDs:** `retail_analytics_lakehouse` (main pipeline, paused by default; `schedule=None`) and `retail_analytics_failure_observability_test` (isolated failure-path validation DAG, paused by default; `schedule=None`).

---

## 3. Health Checks & DAG Import Validation

```powershell
# Check container statuses and healthchecks (postgres, airflow-webserver, airflow-scheduler)
docker compose ps -a

# Check webserver and scheduler /health endpoints
docker compose exec -T airflow-webserver curl -f http://localhost:8080/health
docker compose exec -T airflow-scheduler curl -f http://localhost:8974/health

# Validate DAG imports (must report zero import errors)
docker compose exec -T airflow-scheduler airflow dags list-import-errors
docker compose exec -T airflow-scheduler airflow dags list
```

---

## 4. Stopping Airflow

```powershell
# Stop containers while preserving the PostgreSQL metadata volume
docker compose stop

# Or stop and remove containers while preserving the named PostgreSQL volume
docker compose down
```

> **Warning:** Never run `docker compose down -v` unless you intend to permanently destroy the Airflow metadata database volume.
