from __future__ import annotations

import ast
import logging
import subprocess
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest
import yaml

from ingestion.airflow_planner import redact_secrets

DAG_FILE = Path(__file__).resolve().parents[2] / "dags" / "retail_analytics_lakehouse_dag.py"
DBT_PROFILES_FILE = Path(__file__).resolve().parents[2] / "dbt" / ".profiles" / "profiles.yml"
DBT_PROFILES_EXAMPLE = Path(__file__).resolve().parents[2] / "dbt" / "profiles.yml.example"


def _load_mf_helpers():
    """Load MetricFlow, summary, and callback helpers from DAG file without requiring Airflow."""
    source = DAG_FILE.read_text(encoding="utf-8")
    tree = ast.parse(source)
    wanted = {
        "validate_dbt_target",
        "_coerce_output_tail",
        "execute_metricflow_validation",
        "build_execution_summary",
        "persist_execution_summary",
        "on_task_failure_callback",
    }
    nodes = [
        n
        for n in tree.body
        if isinstance(n, ast.FunctionDef) and n.name in wanted
    ]
    ns = {
        "json": __import__("json"),
        "os": __import__("os"),
        "subprocess": subprocess,
        "time": __import__("time"),
        "Path": Path,
        "Any": Any,
        "LOGGER": logging.getLogger("test_retail_dag"),
        "PostgresSettings": lambda: None,
        "DatabricksSettings": lambda: None,
        "collect_secrets": lambda *_: [],
        "redact_secrets": redact_secrets,
        "build_pipeline_run_id": lambda rid: f"e2e-{rid[:12]}",
        "build_failure_notification_payload": lambda **kw: kw,
        "send_webhook_notification": lambda *a, **kw: {"status": "DISABLED"},
        "MF_VENV_BIN": "/opt/airflow/dbt_venv/bin/mf",
        "DBT_PROJECT_DIR": "/opt/airflow/dbt",
        "DBT_PROFILES_DIR": "/opt/airflow/dbt/.profiles",
        "MF_TIMEOUT_SECONDS": 300,
        "MF_DW_TIMEOUT_SECONDS": 120,
    }
    exec(compile(ast.Module(body=nodes, type_ignores=[]), str(DAG_FILE), "exec"), ns)
    return (
        ns["validate_dbt_target"],
        ns["execute_metricflow_validation"],
        ns["build_execution_summary"],
        ns["on_task_failure_callback"],
        ns["persist_execution_summary"],
    )


def test_mf_command_env_paths_metadata_and_no_shell(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    _, execute_metricflow_validation, _, _, _ = _load_mf_helpers()
    captured: dict = {}

    def fake_run(cmd, **kwargs):
        captured["cmd"] = cmd
        captured["kwargs"] = kwargs
        return subprocess.CompletedProcess(
            args=cmd, returncode=0, stdout="All validations passed", stderr=""
        )

    monkeypatch.setattr(subprocess, "run", fake_run)

    res = execute_metricflow_validation(
        pipeline_run_id="e2e-112233445566",
        target="dev",
        staging_dir=tmp_path,
        secrets=["super_secret_token"],
    )

    expected_target = tmp_path / "runs" / "e2e-112233445566" / "metricflow" / "target"
    expected_log = tmp_path / "runs" / "e2e-112233445566" / "metricflow" / "logs"
    expected_stdout = tmp_path / "runs" / "e2e-112233445566" / "metricflow" / "stdout.log"
    expected_stderr = tmp_path / "runs" / "e2e-112233445566" / "metricflow" / "stderr.log"

    assert expected_target.is_dir()
    assert expected_log.is_dir()
    assert expected_stdout.is_file()
    assert expected_stderr.is_file()

    assert captured["cmd"] == [
        "/opt/airflow/dbt_venv/bin/mf",
        "validate-configs",
        "--dw-timeout",
        "120",
    ]
    assert captured["kwargs"]["shell"] is False
    assert captured["kwargs"]["timeout"] == 300
    assert captured["kwargs"]["cwd"] == "/opt/airflow/dbt"
    env = captured["kwargs"]["env"]
    assert env["DBT_PROJECT_DIR"] == "/opt/airflow/dbt"
    assert env["DBT_PROFILES_DIR"] == "/opt/airflow/dbt/.profiles"
    assert env["DBT_TARGET_PATH"] == str(expected_target)
    assert env["DBT_LOG_PATH"] == str(expected_log)

    assert res["stage"] == "run_metricflow_validation"
    assert res["status"] == "SUCCESS"
    assert res["pipeline_run_id"] == "e2e-112233445566"
    assert res["target"] == "dev"
    assert res["returncode"] == 0
    assert res["target_path"] == str(expected_target)
    assert res["log_path"] == str(expected_log)
    assert res["stdout_path"] == str(expected_stdout)
    assert res["stderr_path"] == str(expected_stderr)


@pytest.mark.parametrize("bad_target", ["prod", None, "", "   ", "staging"])
def test_mf_rejects_non_dev_targets_before_dir_or_subprocess(
    bad_target, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    _, execute_metricflow_validation, _, _, _ = _load_mf_helpers()
    called = False

    def fake_run(cmd, **kwargs):
        nonlocal called
        called = True
        return subprocess.CompletedProcess(args=cmd, returncode=0)

    monkeypatch.setattr(subprocess, "run", fake_run)

    with pytest.raises(ValueError):
        execute_metricflow_validation(
            pipeline_run_id="e2e-badtarget123",
            target=bad_target,
            staging_dir=tmp_path,
        )

    assert called is False
    assert not (tmp_path / "runs" / "e2e-badtarget123").exists()


def test_mf_redacts_secrets_on_nonzero_exit(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    _, execute_metricflow_validation, _, _, _ = _load_mf_helpers()
    secret = "dapi_mf_secret_98765"

    def fake_run(cmd, **kwargs):
        return subprocess.CompletedProcess(
            args=cmd,
            returncode=1,
            stdout=f"token={secret}",
            stderr=f"err={secret}",
        )

    monkeypatch.setattr(subprocess, "run", fake_run)

    with pytest.raises(RuntimeError) as exc_info:
        execute_metricflow_validation(
            pipeline_run_id="e2e-mffail123456",
            target="dev",
            staging_dir=tmp_path,
            secrets=[secret],
        )

    msg = str(exc_info.value)
    assert "exit code 1" in msg
    assert secret not in msg
    assert "[REDACTED]" in msg

    stdout_text = (tmp_path / "runs" / "e2e-mffail123456" / "metricflow" / "stdout.log").read_text(
        encoding="utf-8"
    )
    stderr_text = (tmp_path / "runs" / "e2e-mffail123456" / "metricflow" / "stderr.log").read_text(
        encoding="utf-8"
    )
    assert secret not in stdout_text and "[REDACTED]" in stdout_text
    assert secret not in stderr_text and "[REDACTED]" in stderr_text


def test_mf_handles_timeout_and_redacts_secrets(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    _, execute_metricflow_validation, _, _, _ = _load_mf_helpers()
    secret = "pg_secret_timeout_123"

    def fake_run(cmd, **kwargs):
        raise subprocess.TimeoutExpired(
            cmd=cmd,
            timeout=300,
            output=f"out {secret}".encode(),
            stderr=f"err {secret}".encode(),
        )

    monkeypatch.setattr(subprocess, "run", fake_run)

    with pytest.raises(RuntimeError) as exc_info:
        execute_metricflow_validation(
            pipeline_run_id="e2e-mftimeout123",
            target="dev",
            staging_dir=tmp_path,
            secrets=[secret],
        )

    msg = str(exc_info.value)
    assert "timed out" in msg
    assert secret not in msg
    assert "[REDACTED]" in msg

    stdout_text = (tmp_path / "runs" / "e2e-mftimeout123" / "metricflow" / "stdout.log").read_text(
        encoding="utf-8"
    )
    stderr_text = (tmp_path / "runs" / "e2e-mftimeout123" / "metricflow" / "stderr.log").read_text(
        encoding="utf-8"
    )
    assert secret not in stdout_text and "[REDACTED]" in stdout_text
    assert secret not in stderr_text and "[REDACTED]" in stderr_text


def test_execution_summary_includes_metricflow_metadata(tmp_path: Path):
    _, _, build_execution_summary, _, persist_execution_summary = _load_mf_helpers()
    run_context = {
        "pipeline_run_id": "e2e-summary123456",
        "dag_run_id": "manual__2026-12-10T00:00:00+00:00",
        "logical_run_key": "airflow-dev-e2e-summary123456",
        "target": "dev",
        "databricks_job_id": 878131971175656,
        "ingestion_results": [
            {
                "dataset_name": "pos_sales",
                "extract_mode": "incremental",
                "row_count": 1442,
                "status": "UPLOADED",
            }
        ],
        "dbt_result": {
            "status": "SUCCESS",
            "target": "dev",
            "dbt_version": "1.11.8",
            "dbt_invocation_id": "inv-abc-123",
            "returncode": 0,
            "duration_seconds": 12.3,
            "target_path": "/opt/airflow/staging/runs/e2e-summary123456/dbt/target",
            "log_path": "/opt/airflow/staging/runs/e2e-summary123456/dbt/logs",
            "results_count": 51,
            "models_count": 21,
            "models_passed": 21,
            "tests_count": 30,
            "tests_passed": 30,
        },
        "mf_result": {
            "stage": "run_metricflow_validation",
            "status": "SUCCESS",
            "pipeline_run_id": "e2e-summary123456",
            "target": "dev",
            "returncode": 0,
            "duration_seconds": 4.56,
            "target_path": "/opt/airflow/staging/runs/e2e-summary123456/metricflow/target",
            "log_path": "/opt/airflow/staging/runs/e2e-summary123456/metricflow/logs",
            "stdout_path": "/opt/airflow/staging/runs/e2e-summary123456/metricflow/stdout.log",
            "stderr_path": "/opt/airflow/staging/runs/e2e-summary123456/metricflow/stderr.log",
        },
    }

    summary = build_execution_summary(
        run_context,
        db_run_id=999001,
        db_run_page_url="https://example.databricks.com/run/999001?token=dapi_secret_tok_999",
        dag_id="retail_analytics_lakehouse",
        run_started_at_utc="2026-12-10T00:00:00+00:00",
        summary_emitted_at_utc="2026-12-10T00:10:00+00:00",
        total_duration_seconds=600.0,
        task_statuses={
            "run_dbt_build_and_test": {
                "task_id": "run_dbt_build_and_test",
                "state": "success",
                "start_date": "2026-12-10T00:05:00+00:00",
                "end_date": "2026-12-10T00:05:12+00:00",
                "duration_seconds": 12.3,
            }
        },
        failed_tasks=[],
        summary_path=str(tmp_path / "runs" / "e2e-summary123456" / "execution_summary.json"),
    )

    assert summary["dag_id"] == "retail_analytics_lakehouse"
    assert summary["logical_run_key"] == "airflow-dev-e2e-summary123456"
    assert summary["target"] == "dev"
    assert summary["total_duration_seconds"] == 600.0
    assert (
        summary["task_statuses"]["run_dbt_build_and_test"]["start_date"]
        == "2026-12-10T00:05:00+00:00"
    )
    assert summary["dbt_invocation_id"] == "inv-abc-123"
    assert summary["dbt_models_passed"] == 21
    assert summary["dbt_tests_passed"] == 30
    assert summary["dataset_results"][0]["row_count"] == 1442
    assert summary["mf_status"] == "SUCCESS"
    assert summary["mf_returncode"] == 0
    assert summary["mf_duration_seconds"] == 4.56
    assert summary["mf_log_path"] == "/opt/airflow/staging/runs/e2e-summary123456/metricflow/logs"
    assert (
        summary["mf_stdout_path"]
        == "/opt/airflow/staging/runs/e2e-summary123456/metricflow/stdout.log"
    )
    assert (
        summary["mf_stderr_path"]
        == "/opt/airflow/staging/runs/e2e-summary123456/metricflow/stderr.log"
    )
    assert summary["mf_target"] == "dev"
    assert summary["failed_tasks"] == []
    assert summary["status"] == "SUCCESS"

    written = persist_execution_summary(
        summary,
        staging_dir=tmp_path,
        pipeline_run_id="e2e-summary123456",
        secrets=["dapi_secret_tok_999"],
    )
    assert written.is_file()
    raw_text = written.read_text(encoding="utf-8")
    assert "dapi_secret_tok_999" not in raw_text
    assert "[REDACTED]" in raw_text

    failed_summary = build_execution_summary(
        {
            "pipeline_run_id": "e2e-fail123",
            "dag_run_id": "manual__fail",
            "databricks_job_id": 878131971175656,
        },
        failed_tasks=["run_metricflow_validation"],
    )
    assert failed_summary["status"] == "FAILED"
    assert failed_summary["failed_tasks"] == ["run_metricflow_validation"]
    assert failed_summary["mf_status"] == "UNKNOWN"
    assert failed_summary["mf_returncode"] is None
    assert failed_summary["mf_target"] is None


def test_dbt_profile_default_target_is_dev_for_metricflow():
    profile_path = DBT_PROFILES_FILE if DBT_PROFILES_FILE.exists() else DBT_PROFILES_EXAMPLE
    profiles = yaml.safe_load(profile_path.read_text(encoding="utf-8"))
    assert profiles["retail_analytics_lakehouse"]["target"] == "dev"
    assert "dev" in profiles["retail_analytics_lakehouse"]["outputs"]


def test_failure_callback_logs_redacted_diagnostics_and_never_raises(caplog):
    _, _, _, on_task_failure_callback, _ = _load_mf_helpers()
    secret = "dapi_super_secret_token_999"
    ns = on_task_failure_callback.__globals__
    ns["collect_secrets"] = lambda *_: [secret]

    ctx = {
        "dag": SimpleNamespace(dag_id="retail_analytics_lakehouse"),
        "dag_run": SimpleNamespace(
            run_id="manual__2026-12-10T00:00:00+00:00",
            logical_date="2026-12-10",
        ),
        "task_instance": SimpleNamespace(task_id="run_metricflow_validation"),
        "logical_date": "2026-12-10T00:00:00+00:00",
        "exception": RuntimeError(f"Connection failed with token={secret}"),
    }

    with caplog.at_level(logging.ERROR, logger="test_retail_dag"):
        on_task_failure_callback(ctx)

    assert "retail_analytics_lakehouse" in caplog.text
    assert "manual__2026-12-10T00:00:00+00:00" in caplog.text
    assert "run_metricflow_validation" in caplog.text
    assert secret not in caplog.text
    assert "[REDACTED]" in caplog.text

    # Callback must suppress internal errors so original task failure is never masked.
    def _boom(*_):
        raise OSError("settings unavailable")

    ns["collect_secrets"] = _boom
    on_task_failure_callback(ctx)


def test_dag_execution_timeouts_configured_for_all_tasks():
    source = DAG_FILE.read_text(encoding="utf-8")
    expected_snippets = [
        "execution_timeout=timedelta(minutes=5)",
        "execution_timeout=timedelta(minutes=15)",
        "execution_timeout=timedelta(minutes=40)",
        "execution_timeout=timedelta(minutes=20)",
        "execution_timeout=timedelta(minutes=10)",
    ]
    for snippet in expected_snippets:
        assert snippet in source, f"Missing expected timeout configuration: {snippet}"


def test_airflow_mf_task_retries_summary_and_databricks_operator_unchanged():
    pytest.importorskip("airflow.models")
    from airflow.models import DagBag
    from airflow.providers.databricks.operators.databricks import DatabricksRunNowOperator

    dag_bag = DagBag(dag_folder=str(DAG_FILE.parent), include_examples=False)
    assert dag_bag.import_errors == {}
    dag = dag_bag.get_dag("retail_analytics_lakehouse")
    assert dag is not None

    mf_task = dag.get_task("run_metricflow_validation")
    assert mf_task.retries == 0
    assert "run_dbt_build_and_test" in mf_task.upstream_task_ids
    assert "publish_execution_summary" in mf_task.downstream_task_ids

    db_op = dag.get_task("run_databricks_bronze_silver")
    assert isinstance(db_op, DatabricksRunNowOperator)
    assert str(db_op.json["job_id"]) == "878131971175656"
    assert db_op.databricks_conn_id == "databricks_default"
    assert db_op.wait_for_termination is True
    assert db_op.deferrable is False
    assert db_op.retries == 0
