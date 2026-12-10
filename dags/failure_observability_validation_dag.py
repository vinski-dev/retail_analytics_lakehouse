"""Isolated test DAG for Milestone 5E.5 controlled failure-path validation."""

from __future__ import annotations

import ast
import json
import logging
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

from airflow.decorators import dag, task
from airflow.models.param import Param
from airflow.operators.python import get_current_context

from ingestion.airflow_notifications import (
    build_completion_notification_payload,
    build_failure_notification_payload,
    send_webhook_notification,
)
from ingestion.airflow_planner import build_pipeline_run_id, collect_secrets, redact_secrets
from ingestion.config import DatabricksSettings, PostgresSettings


def _load_prod_dag_helpers():
    dag_file = Path(__file__).resolve().with_name("retail_analytics_lakehouse_dag.py")
    tree = ast.parse(dag_file.read_text(encoding="utf-8"))
    wanted = {
        "build_execution_summary",
        "persist_execution_summary",
        "finalize_execution_summary",
        "on_task_failure_callback",
    }
    nodes = [n for n in tree.body if isinstance(n, ast.FunctionDef) and n.name in wanted]
    ns = {
        "json": json,
        "Path": Path,
        "Any": Any,
        "LOGGER": logging.getLogger("retail_analytics_failure_observability_test"),
        "PostgresSettings": PostgresSettings,
        "DatabricksSettings": DatabricksSettings,
        "collect_secrets": collect_secrets,
        "redact_secrets": redact_secrets,
        "build_pipeline_run_id": build_pipeline_run_id,
        "build_failure_notification_payload": build_failure_notification_payload,
        "build_completion_notification_payload": build_completion_notification_payload,
        "send_webhook_notification": send_webhook_notification,
    }
    exec(compile(ast.Module(body=nodes, type_ignores=[]), str(dag_file), "exec"), ns)
    return (
        ns["build_execution_summary"],
        ns["persist_execution_summary"],
        ns["finalize_execution_summary"],
        ns["on_task_failure_callback"],
    )


(
    build_execution_summary,
    persist_execution_summary,
    finalize_execution_summary,
    on_task_failure_callback,
) = _load_prod_dag_helpers()
DEFAULT_STAGING_DIR = "/opt/airflow/staging"


@dag(
    dag_id="retail_analytics_failure_observability_test",
    description="Isolated Milestone 5E.5 failure-path validation DAG.",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=True,
    params={"simulate_failure": Param(True, type="boolean")},
    default_args={
        "owner": "data-engineering",
        "depends_on_past": False,
        "retries": 0,
        "on_failure_callback": on_task_failure_callback,
    },
)
def failure_observability_validation_dag() -> None:
    @task(execution_timeout=timedelta(minutes=2))
    def prepare_probe_context() -> dict[str, Any]:
        dag_run = get_current_context()["dag_run"]
        pipeline_run_id = build_pipeline_run_id(dag_run.run_id)
        return {
            "pipeline_run_id": pipeline_run_id,
            "dag_run_id": dag_run.run_id,
            "logical_run_key": f"airflow-dev-{pipeline_run_id}",
            "target": "dev",
            "staging_dir": DEFAULT_STAGING_DIR,
            "databricks_job_id": 878131971175656,
        }

    @task(retries=0, execution_timeout=timedelta(minutes=2))
    def deliberate_failure_probe(ctx: dict[str, Any]) -> None:
        params = get_current_context()["params"]
        if params.get("simulate_failure", True):
            raise RuntimeError(
                "Controlled Milestone 5E.5 failure probe; token=dapi_probe_secret_999"
            )

    @task(execution_timeout=timedelta(minutes=2), trigger_rule="all_done")
    def publish_execution_summary() -> dict[str, Any]:
        context = get_current_context()
        ti = context["ti"]
        dag_run = context["dag_run"]
        prep = ti.xcom_pull(task_ids="prepare_probe_context") or {}
        pipeline_run_id = str(prep.get("pipeline_run_id") or build_pipeline_run_id(dag_run.run_id))
        staging_dir = prep.get("staging_dir", DEFAULT_STAGING_DIR)

        now_utc = datetime.now(UTC)
        run_started_dt = getattr(dag_run, "start_date", None)
        total_duration = (
            round(
                (
                    now_utc
                    - (
                        run_started_dt.replace(tzinfo=UTC)
                        if run_started_dt.tzinfo is None
                        else run_started_dt.astimezone(UTC)
                    )
                ).total_seconds(),
                3,
            )
            if run_started_dt is not None
            else None
        )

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

        summary_file = Path(staging_dir) / "runs" / pipeline_run_id / "execution_summary.json"
        summary = build_execution_summary(
            prep,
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
        return summary

    prep = prepare_probe_context()
    fail_probe = deliberate_failure_probe(prep)
    summary_task = publish_execution_summary()
    fail_probe >> summary_task


failure_observability_validation_dag()
