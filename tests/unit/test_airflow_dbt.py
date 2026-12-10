from __future__ import annotations

import ast
import json
import subprocess
from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest

from ingestion.airflow_planner import redact_secrets

DAG_FILE = Path(__file__).resolve().parents[2] / "dags" / "retail_analytics_lakehouse_dag.py"


def _load_dbt_helpers():
    """Load dbt helper functions from DAG file without requiring Airflow on host .venv."""
    source = DAG_FILE.read_text(encoding="utf-8")
    tree = ast.parse(source)
    wanted = {"validate_dbt_target", "_coerce_output_tail", "execute_dbt_build"}
    nodes = [
        n
        for n in tree.body
        if isinstance(n, ast.FunctionDef) and n.name in wanted
    ]
    ns = {
        "json": json,
        "os": __import__("os"),
        "subprocess": subprocess,
        "time": __import__("time"),
        "Path": Path,
        "Any": __import__("typing").Any,
        "redact_secrets": redact_secrets,
        "DBT_VENV_BIN": "/opt/airflow/dbt_venv/bin/dbt",
        "DBT_PROJECT_DIR": "/opt/airflow/dbt",
        "DBT_PROFILES_DIR": "/opt/airflow/dbt/.profiles",
        "DBT_BUILD_TIMEOUT_SECONDS": 900,
    }
    exec(compile(ast.Module(body=nodes, type_ignores=[]), str(DAG_FILE), "exec"), ns)
    return ns["validate_dbt_target"], ns["execute_dbt_build"]


def test_dbt_target_enforces_dev_only():
    validate_dbt_target, _ = _load_dbt_helpers()
    assert validate_dbt_target("dev") == "dev"

    for bad in ("prod", "", "   ", None, "staging"):
        with pytest.raises(ValueError):
            validate_dbt_target(bad)


def test_execute_dbt_build_command_paths_metadata_and_no_shell(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    _, execute_dbt_build = _load_dbt_helpers()
    captured: dict = {}

    def fake_run(cmd, **kwargs):
        captured["cmd"] = cmd
        captured["kwargs"] = kwargs
        tp = Path(cmd[cmd.index("--target-path") + 1])
        (tp / "run_results.json").write_text(
            json.dumps(
                {
                    "metadata": {"dbt_version": "1.11.8"},
                    "results": [{"status": "pass"}, {"status": "success"}],
                }
            ),
            encoding="utf-8",
        )
        return subprocess.CompletedProcess(args=cmd, returncode=0, stdout="ok", stderr="")

    monkeypatch.setattr(subprocess, "run", fake_run)

    res = execute_dbt_build(
        pipeline_run_id="e2e-112233445566",
        target="dev",
        staging_dir=tmp_path,
        secrets=["super_secret_token"],
    )

    expected_target = tmp_path / "runs" / "e2e-112233445566" / "dbt" / "target"
    expected_log = tmp_path / "runs" / "e2e-112233445566" / "dbt" / "logs"
    assert expected_target.is_dir()
    assert expected_log.is_dir()

    assert captured["cmd"] == [
        "/opt/airflow/dbt_venv/bin/dbt",
        "build",
        "--project-dir",
        "/opt/airflow/dbt",
        "--profiles-dir",
        "/opt/airflow/dbt/.profiles",
        "--target",
        "dev",
        "--target-path",
        str(expected_target),
        "--log-path",
        str(expected_log),
    ]
    assert captured["kwargs"]["shell"] is False
    assert captured["kwargs"]["timeout"] == 900
    assert captured["kwargs"]["cwd"] == "/opt/airflow/dbt"

    assert res["stage"] == "run_dbt_build_and_test"
    assert res["status"] == "SUCCESS"
    assert res["pipeline_run_id"] == "e2e-112233445566"
    assert res["target"] == "dev"
    assert res["dbt_version"] == "1.11.8"
    assert res["returncode"] == 0
    assert res["target_path"] == str(expected_target)
    assert res["log_path"] == str(expected_log)
    assert res["results_count"] == 2


def test_execute_dbt_build_redacts_secrets_on_nonzero_exit(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    _, execute_dbt_build = _load_dbt_helpers()
    secret = "dapi_test_secret_12345"

    def fake_run(cmd, **kwargs):
        return subprocess.CompletedProcess(
            args=cmd,
            returncode=1,
            stdout=f"token={secret}",
            stderr=f"err={secret}",
        )

    monkeypatch.setattr(subprocess, "run", fake_run)

    with pytest.raises(RuntimeError) as exc_info:
        execute_dbt_build(
            pipeline_run_id="e2e-abcdef123456",
            target="dev",
            staging_dir=tmp_path,
            secrets=[secret],
        )

    msg = str(exc_info.value)
    assert "exit code 1" in msg
    assert secret not in msg
    assert "[REDACTED]" in msg


def test_execute_dbt_build_handles_timeout_and_redacts_secrets(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    _, execute_dbt_build = _load_dbt_helpers()
    secret = "my_pg_secret_999"

    def fake_run(cmd, **kwargs):
        raise subprocess.TimeoutExpired(
            cmd=cmd,
            timeout=900,
            output=f"partial {secret}".encode("utf-8"),
            stderr=f"err {secret}".encode("utf-8"),
        )

    monkeypatch.setattr(subprocess, "run", fake_run)

    with pytest.raises(RuntimeError) as exc_info:
        execute_dbt_build(
            pipeline_run_id="e2e-timeout12345",
            target="dev",
            staging_dir=tmp_path,
            secrets=[secret],
        )

    msg = str(exc_info.value)
    assert "timed out" in msg
    assert secret not in msg
    assert "[REDACTED]" in msg


def test_execute_dbt_build_rejects_prod_before_subprocess(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    _, execute_dbt_build = _load_dbt_helpers()
    called = False

    def fake_run(cmd, **kwargs):
        nonlocal called
        called = True
        return subprocess.CompletedProcess(args=cmd, returncode=0)

    monkeypatch.setattr(subprocess, "run", fake_run)

    with pytest.raises(ValueError, match="prod"):
        execute_dbt_build(
            pipeline_run_id="e2e-prodblock123",
            target="prod",
            staging_dir=tmp_path,
        )
    assert called is False


def test_airflow_dbt_task_retries_and_summary_wiring_with_mocks():
    pytest.importorskip("airflow.models")
    from airflow.models import DagBag

    dag_bag = DagBag(dag_folder=str(DAG_FILE.parent), include_examples=False)
    assert dag_bag.import_errors == {}
    dag = dag_bag.get_dag("retail_analytics_lakehouse")
    assert dag is not None

    dbt_task = dag.get_task("run_dbt_build_and_test")
    assert dbt_task.retries == 0

    summary_task = dag.get_task("publish_execution_summary")
    assert summary_task.retries == 0
