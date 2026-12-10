"""Top-level Apache Airflow DAG for the Retail Analytics Lakehouse.

Orchestration stages:
- Validates runtime configuration (`validate_config`) with dev/prod job safety guard.
- Resolves and atomically persists a retry-stable ingestion plan
  (`resolve_ingestion_plan`) under `staging/runs/<pipeline_run_id>/`.
- Executes sequential PostgreSQL extraction and Unity Catalog Volume upload
  (`extract_and_upload_sources`) via `ingestion/airflow_planner.py`.
- Invokes the existing Databricks Bronze/Silver job (`878131971175656`) via
  `DatabricksRunNowOperator` with deterministic `idempotency_token`.
- Executes `dbt build` in an isolated `/opt/airflow/dbt_venv` (`run_dbt_build_and_test`)
  with per-run artifact paths under `/opt/airflow/staging/runs/<pipeline_run_id>/dbt/`.
- Executes `mf validate-configs` in `/opt/airflow/dbt_venv` (`run_metricflow_validation`)
  with per-run artifact paths under `/opt/airflow/staging/runs/<pipeline_run_id>/metricflow/`
  and emits the final execution summary (`publish_execution_summary`).
"""

from __future__ import annotations

import json
import logging
import os
import subprocess
import time
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

from airflow.decorators import dag, task
from airflow.models.param import Param
from airflow.operators.python import get_current_context
from airflow.providers.databricks.operators.databricks import DatabricksRunNowOperator

from ingestion.airflow_notifications import (
    build_completion_notification_payload,
    build_failure_notification_payload,
    send_webhook_notification,
)
from ingestion.airflow_planner import (
    build_pipeline_run_id,
    collect_secrets,
    execute_ingestion_plan,
    redact_secrets,
    resolve_or_load_ingestion_plan,
    resolve_selected_datasets,
    resolve_warehouse_id,
)
from ingestion.config import DatabricksSettings, PostgresSettings, load_datasets_config

LOGGER = logging.getLogger(__name__)

DATABRICKS_BRONZE_SILVER_JOB_ID = 878131971175656
DEFAULT_STAGING_DIR = os.environ.get("AIRFLOW_STAGING_DIR", "/opt/airflow/staging")
DBT_VENV_BIN = os.environ.get("DBT_BIN", "/opt/airflow/dbt_venv/bin/dbt")
MF_VENV_BIN = os.environ.get("MF_BIN", "/opt/airflow/dbt_venv/bin/mf")
DBT_PROJECT_DIR = os.environ.get("DBT_PROJECT_DIR", "/opt/airflow/dbt")
DBT_PROFILES_DIR = os.environ.get("DBT_PROFILES_DIR", "/opt/airflow/dbt/.profiles")
DBT_BUILD_TIMEOUT_SECONDS = 900
MF_TIMEOUT_SECONDS = 300
MF_DW_TIMEOUT_SECONDS = 120


def resolve_databricks_job_id_for_target(target: str) -> int:
    """Return the validated Databricks job ID for target, blocking prod from dev job."""
    if target == "dev":
        return DATABRICKS_BRONZE_SILVER_JOB_ID
    if target == "prod":
        raise ValueError(
            "Target 'prod' cannot use dev-scoped Databricks job ID "
            f"{DATABRICKS_BRONZE_SILVER_JOB_ID}; no production job ID is configured."
        )
    raise ValueError(f"Unsupported target '{target}'. Expected 'dev' or 'prod'.")


def validate_dbt_target(target: str | None) -> str:
    """Enforce dev-only execution for dbt build before invoking subprocess."""
    if not isinstance(target, str) or not target.strip():
        raise ValueError("Missing or empty dbt target; only 'dev' is permitted.")
    cleaned = target.strip()
    if cleaned == "prod":
        raise ValueError("Target 'prod' is blocked for dbt build in this milestone.")
    if cleaned != "dev":
        raise ValueError(f"Unsupported dbt target '{cleaned}'. Only 'dev' is permitted.")
    return cleaned


def _coerce_output_tail(raw: str | bytes | None, secrets: list[str], limit: int = 2000) -> str:
    if raw is None:
        return ""
    text = raw.decode("utf-8", errors="replace") if isinstance(raw, bytes) else raw
    return redact_secrets(text[-limit:], secrets)


def execute_dbt_build(
    *,
    pipeline_run_id: str,
    target: str | None,
    staging_dir: str | Path,
    secrets: list[str] | None = None,
    dbt_bin: str = DBT_VENV_BIN,
    project_dir: str = DBT_PROJECT_DIR,
    profiles_dir: str = DBT_PROFILES_DIR,
    timeout_seconds: int = DBT_BUILD_TIMEOUT_SECONDS,
) -> dict[str, Any]:
    """Run `dbt build` in the isolated dbt venv with per-run artifact paths and redaction."""
    validated_target = validate_dbt_target(target)
    if timeout_seconds < 900:
        raise ValueError(f"dbt timeout must be >= 900s, got {timeout_seconds}s.")

    dbt_run_dir = Path(staging_dir) / "runs" / pipeline_run_id / "dbt"
    target_path = dbt_run_dir / "target"
    log_path = dbt_run_dir / "logs"
    target_path.mkdir(parents=True, exist_ok=True)
    log_path.mkdir(parents=True, exist_ok=True)

    cmd = [
        dbt_bin,
        "build",
        "--project-dir",
        project_dir,
        "--profiles-dir",
        profiles_dir,
        "--target",
        validated_target,
        "--target-path",
        str(target_path),
        "--log-path",
        str(log_path),
    ]
    secret_list = secrets if secrets is not None else []
    started = time.monotonic()
    try:
        proc = subprocess.run(
            cmd,
            cwd=project_dir,
            env=os.environ.copy(),
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",
            timeout=timeout_seconds,
            shell=False,
            check=False,
        )
    except subprocess.TimeoutExpired as exc:
        stdout_tail = _coerce_output_tail(exc.stdout, secret_list)
        stderr_tail = _coerce_output_tail(exc.stderr, secret_list)
        raise RuntimeError(
            f"dbt build timed out after {timeout_seconds}s for pipeline_run_id={pipeline_run_id}.\n"
            f"STDOUT:\n{stdout_tail}\nSTDERR:\n{stderr_tail}"
        ) from exc

    duration_seconds = round(time.monotonic() - started, 3)
    if proc.returncode != 0:
        stdout_tail = _coerce_output_tail(proc.stdout, secret_list)
        stderr_tail = _coerce_output_tail(proc.stderr, secret_list)
        raise RuntimeError(
            f"dbt build failed with exit code {proc.returncode} "
            f"for pipeline_run_id={pipeline_run_id}.\n"
            f"STDOUT:\n{stdout_tail}\nSTDERR:\n{stderr_tail}"
        )

    dbt_version: str | None = None
    dbt_invocation_id: str | None = None
    results_count: int | None = None
    models_count: int | None = None
    models_passed: int | None = None
    tests_count: int | None = None
    tests_passed: int | None = None
    run_results_path = target_path / "run_results.json"
    if run_results_path.exists():
        run_results = json.loads(run_results_path.read_text(encoding="utf-8"))
        metadata = run_results.get("metadata") or {}
        dbt_version = metadata.get("dbt_version")
        dbt_invocation_id = metadata.get("invocation_id")
        raw_results = run_results.get("results")
        if isinstance(raw_results, list):
            results_count = len(raw_results)
            models = [r for r in raw_results if str(r.get("unique_id", "")).startswith("model.")]
            tests = [r for r in raw_results if str(r.get("unique_id", "")).startswith("test.")]
            models_count = len(models)
            models_passed = sum(1 for r in models if r.get("status") in ("success", "pass"))
            tests_count = len(tests)
            tests_passed = sum(1 for r in tests if r.get("status") in ("success", "pass"))

    return {
        "stage": "run_dbt_build_and_test",
        "status": "SUCCESS",
        "pipeline_run_id": pipeline_run_id,
        "target": validated_target,
        "dbt_version": dbt_version,
        "dbt_invocation_id": dbt_invocation_id,
        "returncode": proc.returncode,
        "duration_seconds": duration_seconds,
        "target_path": str(target_path),
        "log_path": str(log_path),
        "results_count": results_count,
        "models_count": models_count,
        "models_passed": models_passed,
        "tests_count": tests_count,
        "tests_passed": tests_passed,
    }


def execute_metricflow_validation(
    *,
    pipeline_run_id: str,
    target: str | None,
    staging_dir: str | Path,
    secrets: list[str] | None = None,
    mf_bin: str = MF_VENV_BIN,
    project_dir: str = DBT_PROJECT_DIR,
    profiles_dir: str = DBT_PROFILES_DIR,
    timeout_seconds: int = MF_TIMEOUT_SECONDS,
    dw_timeout_seconds: int = MF_DW_TIMEOUT_SECONDS,
) -> dict[str, Any]:
    """Run `mf validate-configs` in the isolated dbt venv with per-run artifact paths."""
    validated_target = validate_dbt_target(target)

    mf_run_dir = Path(staging_dir) / "runs" / pipeline_run_id / "metricflow"
    target_path = mf_run_dir / "target"
    log_path = mf_run_dir / "logs"
    stdout_path = mf_run_dir / "stdout.log"
    stderr_path = mf_run_dir / "stderr.log"
    target_path.mkdir(parents=True, exist_ok=True)
    log_path.mkdir(parents=True, exist_ok=True)

    env = os.environ.copy()
    env["DBT_PROJECT_DIR"] = project_dir
    env["DBT_PROFILES_DIR"] = profiles_dir
    env["DBT_TARGET_PATH"] = str(target_path)
    env["DBT_LOG_PATH"] = str(log_path)

    cmd = [
        mf_bin,
        "validate-configs",
        "--dw-timeout",
        str(dw_timeout_seconds),
    ]
    secret_list = secrets if secrets is not None else []
    started = time.monotonic()
    try:
        proc = subprocess.run(
            cmd,
            cwd=project_dir,
            env=env,
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",
            timeout=timeout_seconds,
            shell=False,
            check=False,
        )
    except subprocess.TimeoutExpired as exc:
        stdout_tail = _coerce_output_tail(exc.stdout, secret_list)
        stderr_tail = _coerce_output_tail(exc.stderr, secret_list)
        stdout_path.write_text(stdout_tail, encoding="utf-8")
        stderr_path.write_text(stderr_tail, encoding="utf-8")
        raise RuntimeError(
            f"MetricFlow validate-configs timed out after {timeout_seconds}s "
            f"for pipeline_run_id={pipeline_run_id}.\n"
            f"STDOUT:\n{stdout_tail}\nSTDERR:\n{stderr_tail}"
        ) from exc

    duration_seconds = round(time.monotonic() - started, 3)
    redacted_stdout = redact_secrets(proc.stdout or "", secret_list)
    redacted_stderr = redact_secrets(proc.stderr or "", secret_list)
    stdout_path.write_text(redacted_stdout, encoding="utf-8")
    stderr_path.write_text(redacted_stderr, encoding="utf-8")

    if proc.returncode != 0:
        raise RuntimeError(
            f"MetricFlow validate-configs failed with exit code {proc.returncode} "
            f"for pipeline_run_id={pipeline_run_id}.\n"
            f"STDOUT:\n{redacted_stdout[-2000:]}\nSTDERR:\n{redacted_stderr[-2000:]}"
        )

    return {
        "stage": "run_metricflow_validation",
        "status": "SUCCESS",
        "pipeline_run_id": pipeline_run_id,
        "target": validated_target,
        "returncode": proc.returncode,
        "duration_seconds": duration_seconds,
        "target_path": str(target_path),
        "log_path": str(log_path),
        "stdout_path": str(stdout_path),
        "stderr_path": str(stderr_path),
    }


def build_execution_summary(
    run_context: dict[str, Any],
    *,
    db_run_id: Any = None,
    db_run_page_url: Any = None,
    dag_id: str = "retail_analytics_lakehouse",
    run_started_at_utc: str | None = None,
    summary_emitted_at_utc: str | None = None,
    total_duration_seconds: float | None = None,
    task_statuses: dict[str, dict[str, Any]] | None = None,
    failed_tasks: list[str] | None = None,
    summary_path: str | None = None,
) -> dict[str, Any]:
    """Build final pipeline execution summary from Databricks, dbt, and MetricFlow metadata."""
    dbt_meta = run_context.get("dbt_result") or {}
    mf_meta = run_context.get("mf_result") or {}
    ingestion_results = run_context.get("ingestion_results") or []
    dataset_results = [
        {
            "dataset_name": item.get("dataset_name"),
            "extract_mode": item.get("extract_mode"),
            "row_count": item.get("row_count"),
            "status": item.get("status"),
        }
        for item in ingestion_results
        if isinstance(item, dict)
    ]
    failed_list = list(failed_tasks or [])
    overall_status = (
        "FAILED"
        if failed_list
        or (dbt_meta.get("status") not in ("SUCCESS", None))
        or (mf_meta.get("status") not in ("SUCCESS", None))
        else "SUCCESS"
    )

    return {
        "dag_id": dag_id,
        "pipeline_run_id": run_context.get("pipeline_run_id"),
        "dag_run_id": run_context.get("dag_run_id"),
        "logical_run_key": run_context.get("logical_run_key"),
        "target": run_context.get("target"),
        "run_started_at_utc": run_started_at_utc,
        "summary_emitted_at_utc": summary_emitted_at_utc,
        "total_duration_seconds": total_duration_seconds,
        "databricks_job_id": run_context.get("databricks_job_id"),
        "databricks_run_id": db_run_id,
        "databricks_run_page_url": db_run_page_url,
        "databricks_status": "SUCCESS" if db_run_id is not None else "UNKNOWN",
        "dbt_status": dbt_meta.get("status", "UNKNOWN"),
        "dbt_target": dbt_meta.get("target"),
        "dbt_version": dbt_meta.get("dbt_version"),
        "dbt_invocation_id": dbt_meta.get("dbt_invocation_id"),
        "dbt_returncode": dbt_meta.get("returncode"),
        "dbt_duration_seconds": dbt_meta.get("duration_seconds"),
        "dbt_target_path": dbt_meta.get("target_path"),
        "dbt_log_path": dbt_meta.get("log_path"),
        "dbt_results_count": dbt_meta.get("results_count"),
        "dbt_models_count": dbt_meta.get("models_count"),
        "dbt_models_passed": dbt_meta.get("models_passed"),
        "dbt_tests_count": dbt_meta.get("tests_count"),
        "dbt_tests_passed": dbt_meta.get("tests_passed"),
        "mf_status": mf_meta.get("status", "UNKNOWN"),
        "mf_returncode": mf_meta.get("returncode"),
        "mf_duration_seconds": mf_meta.get("duration_seconds"),
        "mf_log_path": mf_meta.get("log_path"),
        "mf_stdout_path": mf_meta.get("stdout_path"),
        "mf_stderr_path": mf_meta.get("stderr_path"),
        "mf_target": mf_meta.get("target"),
        "ingestion_datasets": len(ingestion_results),
        "dataset_results": dataset_results,
        "task_statuses": task_statuses or {},
        "failed_tasks": failed_list,
        "summary_path": summary_path,
        "status": overall_status,
    }


def persist_execution_summary(
    summary: dict[str, Any],
    *,
    staging_dir: str | Path,
    pipeline_run_id: str,
    secrets: list[str] | None = None,
) -> Path:
    """Atomically write redacted execution_summary.json under the per-run staging directory."""
    run_dir = Path(staging_dir) / "runs" / pipeline_run_id
    run_dir.mkdir(parents=True, exist_ok=True)
    summary_file = run_dir / "execution_summary.json"
    tmp_file = summary_file.with_name(f"{summary_file.name}.tmp")
    payload = redact_secrets(json.dumps(summary, indent=2, default=str), secrets or [])
    tmp_file.write_text(payload, encoding="utf-8")
    tmp_file.replace(summary_file)
    return summary_file


def finalize_execution_summary(
    summary: dict[str, Any],
    *,
    staging_dir: str | Path,
    pipeline_run_id: str,
    secrets: list[str] | None = None,
) -> dict[str, Any]:
    """Persist summary, send best-effort completion notification, and raise if pipeline failed."""
    summary_file = persist_execution_summary(
        summary,
        staging_dir=staging_dir,
        pipeline_run_id=pipeline_run_id,
        secrets=secrets,
    )
    completion_payload = build_completion_notification_payload(
        summary,
        summary_path=str(summary_file),
    )
    send_webhook_notification(completion_payload, secrets=secrets)
    if summary.get("status") == "FAILED" or summary.get("failed_tasks"):
        failed_ids = (
            ", ".join(str(t) for t in (summary.get("failed_tasks") or [])) or "upstream_task"
        )
        raise RuntimeError(f"Pipeline failed in upstream task(s): {failed_ids}")
    return summary


def on_task_failure_callback(context: dict[str, Any]) -> None:
    """Log redacted failure diagnostics without hiding the original task exception."""
    try:
        dag_obj = context.get("dag")
        dag_run = context.get("dag_run")
        ti = context.get("task_instance")
        dag_id = getattr(dag_obj, "dag_id", None) or getattr(ti, "dag_id", "unknown")
        dag_run_id = getattr(dag_run, "run_id", None) or getattr(ti, "run_id", "unknown")
        task_id = getattr(ti, "task_id", "unknown")
        logical_date = context.get("logical_date") or getattr(dag_run, "logical_date", None)

        exc = context.get("exception")
        exc_summary = ""
        secrets: list[str] = []
        try:
            secrets = collect_secrets(PostgresSettings(), DatabricksSettings())
        except Exception:
            secrets = []

        if exc is not None:
            exc_summary = redact_secrets(f"{type(exc).__name__}: {exc}", secrets)[:500]

        logical_str = str(logical_date) if logical_date is not None else "unknown"
        LOGGER.error(
            "Airflow task failure dag_id=%s dag_run_id=%s task_id=%s logical_date=%s error=%s",
            dag_id,
            dag_run_id,
            task_id,
            logical_str,
            exc_summary or "unavailable",
        )
        pipeline_run_id = (
            build_pipeline_run_id(dag_run_id)
            if isinstance(dag_run_id, str) and dag_run_id != "unknown"
            else None
        )
        failure_payload = build_failure_notification_payload(
            dag_id=str(dag_id),
            dag_run_id=str(dag_run_id),
            task_id=str(task_id),
            logical_date=logical_str if logical_str != "unknown" else None,
            pipeline_run_id=pipeline_run_id,
            error_summary=exc_summary or "unavailable",
            secrets=secrets,
        )
        send_webhook_notification(failure_payload, secrets=secrets)
    except Exception as callback_exc:  # pragma: no cover - defensive guard
        LOGGER.warning("on_task_failure_callback suppressed error: %s", type(callback_exc).__name__)


@dag(
    dag_id="retail_analytics_lakehouse",
    description=(
        "Orchestration DAG for Python ingestion, Databricks Bronze/Silver, "
        "dbt Gold, and MetricFlow validation."
    ),
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    tags=["retail-lakehouse", "milestone-4b", "dbt", "metricflow"],
    params={
        "target": Param("dev", type="string", enum=["dev", "prod"]),
        "dataset": Param("all", type="string"),
        "pipeline_run_id": Param("", type="string"),
    },
    default_args={
        "owner": "data-engineering",
        "depends_on_past": False,
        "retries": 0,
        "on_failure_callback": on_task_failure_callback,
    },
)
def retail_analytics_lakehouse_dag() -> None:
    """Define the 7-stage lakehouse orchestration DAG."""

    @task(execution_timeout=timedelta(minutes=5))
    def validate_config() -> dict[str, Any]:
        """Validate runtime configuration, target safety, dataset scope, and credentials."""
        context = get_current_context()
        dag_run = context["dag_run"]
        params = context["params"]

        target = params.get("target", "dev")
        databricks_job_id = resolve_databricks_job_id_for_target(target)
        dataset_scope = params.get("dataset", "all")

        datasets = load_datasets_config()
        selected = resolve_selected_datasets(dataset_scope, datasets)

        pg_settings = PostgresSettings()
        db_settings = DatabricksSettings()
        missing_pg = [
            name
            for name, val in (
                ("PGHOST", pg_settings.pghost),
                ("PGDATABASE", pg_settings.pgdatabase),
                ("PGUSER", pg_settings.pguser),
                ("PGPASSWORD", pg_settings.pgpassword),
            )
            if not val
        ]
        if missing_pg:
            raise ValueError(f"Missing required PostgreSQL settings: {', '.join(missing_pg)}")
        if not db_settings.databricks_host:
            raise ValueError("Missing required DATABRICKS_HOST setting.")

        warehouse_id = resolve_warehouse_id(os.environ.get("DATABRICKS_HTTP_PATH"))
        catalog = db_settings.databricks_catalog
        pipeline_run_id = build_pipeline_run_id(
            dag_run_id=dag_run.run_id,
            override=params.get("pipeline_run_id"),
        )

        run_context = {
            "pipeline_run_id": pipeline_run_id,
            "dag_run_id": dag_run.run_id,
            "target": target,
            "catalog": catalog,
            "warehouse_id": warehouse_id,
            "dataset": dataset_scope,
            "selected_datasets": selected,
            "staging_dir": DEFAULT_STAGING_DIR,
            "databricks_job_id": databricks_job_id,
        }
        LOGGER.info(
            "validate_config complete pipeline_run_id=%s target=%s catalog=%s "
            "job_id=%s datasets=%s",
            pipeline_run_id,
            target,
            catalog,
            databricks_job_id,
            selected,
        )
        return run_context

    @task(execution_timeout=timedelta(minutes=5))
    def resolve_ingestion_plan(run_context: dict[str, Any]) -> dict[str, Any]:
        """Derive pipeline_run_id and resolve/persist an atomic, retry-stable ingestion plan."""
        context = get_current_context()
        dag_run = context["dag_run"]
        params = context["params"]

        pipeline_run_id = build_pipeline_run_id(
            dag_run_id=dag_run.run_id,
            override=params.get("pipeline_run_id"),
        )
        staging_root = Path(run_context["staging_dir"])

        pg_settings = PostgresSettings()
        db_settings = DatabricksSettings()
        secrets = collect_secrets(pg_settings, db_settings)

        try:
            plan, plan_path, plan_reused = resolve_or_load_ingestion_plan(
                pipeline_run_id=pipeline_run_id,
                dag_run_id=dag_run.run_id,
                target=run_context["target"],
                catalog=run_context["catalog"],
                dataset_scope=run_context["dataset"],
                warehouse_id=run_context["warehouse_id"],
                staging_root=staging_root,
                pg_settings=pg_settings,
                db_settings=db_settings,
            )
        except Exception as exc:
            raise RuntimeError(redact_secrets(str(exc), secrets)) from exc

        plan_context = {
            **run_context,
            "pipeline_run_id": plan.pipeline_run_id,
            "logical_run_key": plan.logical_run_key,
            "plan_path": str(plan_path),
            "plan_reused": plan_reused,
            "dataset_count": len(plan.datasets),
            "planned_batches": [
                {
                    "dataset_name": item.dataset_name,
                    "extract_mode": item.extract_mode,
                    "expected_extract_batch_id": item.expected_extract_batch_id,
                }
                for item in plan.datasets
            ],
        }
        LOGGER.info(
            "resolve_ingestion_plan complete pipeline_run_id=%s plan_reused=%s datasets=%d",
            plan.pipeline_run_id,
            plan_reused,
            len(plan.datasets),
        )
        return plan_context

    @task(execution_timeout=timedelta(minutes=15))
    def extract_and_upload_sources(plan_context: dict[str, Any]) -> dict[str, Any]:
        """Execute sequential PostgreSQL extraction and UC Volume upload from persisted plan."""
        dataset_results = execute_ingestion_plan(
            plan_path=Path(plan_context["plan_path"]),
            pipeline_run_id=plan_context["pipeline_run_id"],
            dag_run_id=plan_context["dag_run_id"],
            target=plan_context["target"],
            catalog=plan_context["catalog"],
            dataset_scope=plan_context["dataset"],
            staging_root=Path(plan_context["staging_dir"]),
        )
        LOGGER.info(
            "extract_and_upload_sources complete pipeline_run_id=%s count=%d",
            plan_context["pipeline_run_id"],
            len(dataset_results),
        )
        return {
            **plan_context,
            "stage": "extract_and_upload_sources",
            "status": "SUCCESS",
            "ingestion_results": dataset_results,
        }

    run_databricks_bronze_silver = DatabricksRunNowOperator(
        task_id="run_databricks_bronze_silver",
        job_id=DATABRICKS_BRONZE_SILVER_JOB_ID,
        databricks_conn_id="databricks_default",
        python_params=[
            "--catalog",
            "{{ ti.xcom_pull(task_ids='extract_and_upload_sources')['catalog'] }}",
            "--dataset",
            "{{ ti.xcom_pull(task_ids='extract_and_upload_sources')['dataset'] }}",
        ],
        idempotency_token=(
            "{{ ti.xcom_pull(task_ids='extract_and_upload_sources')['pipeline_run_id'] }}"
        ),
        wait_for_termination=True,
        deferrable=False,
        polling_period_seconds=30,
        do_xcom_push=True,
        retries=0,
        execution_timeout=timedelta(minutes=40),
    )

    @task(retries=0, execution_timeout=timedelta(minutes=20))
    def run_dbt_build_and_test() -> dict[str, Any]:
        """Execute `dbt build` inside isolated /opt/airflow/dbt_venv for dev target."""
        context = get_current_context()
        run_context = context["ti"].xcom_pull(task_ids="extract_and_upload_sources")
        secrets = collect_secrets(PostgresSettings(), DatabricksSettings())

        dbt_meta = execute_dbt_build(
            pipeline_run_id=run_context["pipeline_run_id"],
            target=run_context.get("target"),
            staging_dir=run_context["staging_dir"],
            secrets=secrets,
        )
        LOGGER.info(
            "run_dbt_build_and_test complete pipeline_run_id=%s target=%s duration_s=%s results=%s",
            dbt_meta["pipeline_run_id"],
            dbt_meta["target"],
            dbt_meta["duration_seconds"],
            dbt_meta["results_count"],
        )
        return {**run_context, **dbt_meta, "dbt_result": dbt_meta}

    @task(retries=0, execution_timeout=timedelta(minutes=10))
    def run_metricflow_validation(run_context: dict[str, Any]) -> dict[str, Any]:
        """Execute MetricFlow semantic config validation in isolated dbt_venv."""
        secrets = collect_secrets(PostgresSettings(), DatabricksSettings())
        mf_meta = execute_metricflow_validation(
            pipeline_run_id=run_context["pipeline_run_id"],
            target=run_context.get("target"),
            staging_dir=run_context["staging_dir"],
            secrets=secrets,
        )
        LOGGER.info(
            "run_metricflow_validation complete pipeline_run_id=%s target=%s duration_s=%s",
            mf_meta["pipeline_run_id"],
            mf_meta["target"],
            mf_meta["duration_seconds"],
        )
        return {**run_context, **mf_meta, "mf_result": mf_meta}

    @task(execution_timeout=timedelta(minutes=5), trigger_rule="all_done")
    def publish_execution_summary() -> dict[str, Any]:
        """Emit and persist final pipeline execution summary on both success and failure."""
        context = get_current_context()
        ti = context["ti"]
        dag_run = context["dag_run"]

        merged_context: dict[str, Any] = {}
        for upstream_id in (
            "validate_config",
            "resolve_ingestion_plan",
            "extract_and_upload_sources",
            "run_dbt_build_and_test",
            "run_metricflow_validation",
        ):
            val = ti.xcom_pull(task_ids=upstream_id)
            if isinstance(val, dict):
                merged_context.update(val)

        merged_context.setdefault("dag_run_id", dag_run.run_id)
        if not merged_context.get("pipeline_run_id"):
            merged_context["pipeline_run_id"] = build_pipeline_run_id(dag_run.run_id)

        db_run_id = ti.xcom_pull(task_ids="run_databricks_bronze_silver", key="run_id")
        db_run_page_url = ti.xcom_pull(
            task_ids="run_databricks_bronze_silver", key="run_page_url"
        )

        now_utc = datetime.now(UTC)
        run_started_dt = getattr(dag_run, "start_date", None)
        total_duration: float | None = None
        if run_started_dt is not None:
            started_utc = (
                run_started_dt.replace(tzinfo=UTC)
                if run_started_dt.tzinfo is None
                else run_started_dt.astimezone(UTC)
            )
            total_duration = round((now_utc - started_utc).total_seconds(), 3)

        task_statuses: dict[str, dict[str, Any]] = {}
        failed_tasks: list[str] = []
        for task_inst in dag_run.get_task_instances():
            dur = (
                round(float(task_inst.duration), 3)
                if task_inst.duration is not None
                else None
            )
            t_start = getattr(task_inst, "start_date", None)
            t_end = getattr(task_inst, "end_date", None)
            task_statuses[task_inst.task_id] = {
                "task_id": task_inst.task_id,
                "state": task_inst.state,
                "start_date": t_start.isoformat() if t_start else None,
                "end_date": t_end.isoformat() if t_end else None,
                "duration_seconds": dur,
            }
            if task_inst.task_id != "publish_execution_summary" and task_inst.state in (
                "failed",
                "upstream_failed",
            ):
                failed_tasks.append(task_inst.task_id)

        staging_dir = merged_context.get("staging_dir", DEFAULT_STAGING_DIR)
        pipeline_run_id = str(merged_context["pipeline_run_id"])
        summary_file = Path(staging_dir) / "runs" / pipeline_run_id / "execution_summary.json"

        summary = build_execution_summary(
            merged_context,
            db_run_id=db_run_id,
            db_run_page_url=db_run_page_url,
            dag_id=dag_run.dag_id,
            run_started_at_utc=run_started_dt.isoformat() if run_started_dt else None,
            summary_emitted_at_utc=now_utc.isoformat(),
            total_duration_seconds=total_duration,
            task_statuses=task_statuses,
            failed_tasks=failed_tasks,
            summary_path=str(summary_file),
        )
        secrets = collect_secrets(PostgresSettings(), DatabricksSettings())
        finalize_execution_summary(
            summary,
            staging_dir=staging_dir,
            pipeline_run_id=pipeline_run_id,
            secrets=secrets,
        )
        LOGGER.info("publish_execution_summary=%s", summary)
        return summary

    ctx = validate_config()
    plan = resolve_ingestion_plan(ctx)
    extracted = extract_and_upload_sources(plan)
    dbt_gold = run_dbt_build_and_test()
    mf_valid = run_metricflow_validation(dbt_gold)
    summary_task = publish_execution_summary()

    extracted >> run_databricks_bronze_silver >> dbt_gold
    mf_valid >> summary_task


retail_analytics_lakehouse_dag()
