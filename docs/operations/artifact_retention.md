# Airflow & Staging Artifact Retention Utility

`scripts/cleanup_airflow_artifacts.py` is a standalone, **dry-run-first** retention utility for Airflow logs and staging run artifacts.

## Safety Rules

- **Dry-run by default:** `--dry-run` (or omitting `--apply`) lists candidates and sizes without modifying the filesystem.
- **Guarded `--apply` mode:** Requires `--apply` together with `--yes` (or interactive `DELETE` confirmation). Conflicting `--dry-run --apply` or `--yes` without `--apply` is rejected with exit code `2`.
- **Mandatory pre-deletion revalidation:** Before deleting any directory, `--apply` re-queries Airflow `DagRun` metadata, rebuilds the candidate list from current filesystem state, revalidates root containment and symlink status, and aborts (`exit code 1`) if any check fails.
- **Authoritative Airflow metadata:** Queries `DagRun` state read-only via `docker compose exec -T airflow-scheduler` (or `--metadata-json`). Scoped strictly to `dag_id=retail_analytics_lakehouse` and keyed solely on `ingestion_plan.json` `dag_run_id` (never falls back to `pipeline_run_id`). Duplicate, missing, or ambiguous mappings are classified `UNKNOWN` and protected. If the metadata DB cannot be queried, staging cleanup aborts immediately.
- **Protected runs:** Active (`running`/`queued`), failed, orphaned (no matching `DagRun`), and unknown-state runs are never eligible (no `--include-failed` option exists).
- **Conservative successful run retention:** Retains any successful run within `--success-days` (default `14`) **or** within `--keep-success-count` (default `10`). `dbt/` and `metricflow/` are evaluated only as children of their parent run.
- **Dataset batches protected:** All dataset batch directories under `staging/<dataset>/<batch_id>/` remain untouched (`UNSUPPORTED_PROTECTED`).
- **Symlink & root containment:** Never follows symlinks (such as `airflow/logs/scheduler/latest`) or paths outside `staging/` and `airflow/logs/`.

## Usage (PowerShell)

```powershell
# Default dry-run inspection against live Airflow metadata DB
.\.venv\Scripts\python.exe scripts/cleanup_airflow_artifacts.py --dry-run

# Guarded deletion (only after reviewing dry-run output)
.\.venv\Scripts\python.exe scripts/cleanup_airflow_artifacts.py --apply --yes
```
