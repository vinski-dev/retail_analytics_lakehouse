from __future__ import annotations

import ast
from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest

from ingestion.airflow_planner import build_pipeline_run_id

DAG_FILE = Path(__file__).resolve().parents[2] / "dags" / "retail_analytics_lakehouse_dag.py"


def _load_guard_function():
    """Load resolve_databricks_job_id_for_target without requiring Airflow on host .venv."""
    source = DAG_FILE.read_text(encoding="utf-8")
    tree = ast.parse(source)
    for node in tree.body:
        if (
            isinstance(node, ast.FunctionDef)
            and node.name == "resolve_databricks_job_id_for_target"
        ):
            ns = {"DATABRICKS_BRONZE_SILVER_JOB_ID": 878131971175656}
            exec(compile(ast.Module(body=[node], type_ignores=[]), str(DAG_FILE), "exec"), ns)
            return ns["resolve_databricks_job_id_for_target"]
    raise AssertionError("resolve_databricks_job_id_for_target not found in DAG file.")


def test_dev_target_accepted_and_prod_or_unknown_rejected():
    guard = _load_guard_function()
    assert guard("dev") == 878131971175656

    with pytest.raises(ValueError, match="prod"):
        guard("prod")

    with pytest.raises(ValueError, match="Unsupported target"):
        guard("staging")


def test_idempotency_token_is_deterministic_and_within_databricks_limit():
    token1 = build_pipeline_run_id("manual__2026-12-08T12:06:28+00:00")
    token2 = build_pipeline_run_id("manual__2026-12-08T12:06:28+00:00")
    assert token1 == token2
    assert token1.startswith("e2e-")
    assert len(token1) <= 64


def test_airflow_databricks_operator_wiring_and_execution_with_mocks():
    pytest.importorskip("airflow.models")
    from airflow.exceptions import AirflowException
    from airflow.models import DagBag
    from airflow.providers.databricks.operators.databricks import DatabricksRunNowOperator

    dag_bag = DagBag(dag_folder=str(DAG_FILE.parent), include_examples=False)
    assert dag_bag.import_errors == {}
    dag = dag_bag.get_dag("retail_analytics_lakehouse")
    assert dag is not None

    expected_tasks = [
        "validate_config",
        "resolve_ingestion_plan",
        "extract_and_upload_sources",
        "run_databricks_bronze_silver",
        "run_dbt_build_and_test",
        "run_metricflow_validation",
        "publish_execution_summary",
    ]
    assert list(dag.task_ids) == expected_tasks or set(dag.task_ids) == set(expected_tasks)
    for upstream, downstream in zip(expected_tasks, expected_tasks[1:], strict=False):
        assert downstream in dag.get_task(upstream).downstream_task_ids

    op = dag.get_task("run_databricks_bronze_silver")
    assert isinstance(op, DatabricksRunNowOperator)
    assert str(op.json["job_id"]) == "878131971175656"
    assert op.databricks_conn_id == "databricks_default"
    assert op.wait_for_termination is True
    assert op.deferrable is False
    assert op.polling_period_seconds == 30
    assert op.do_xcom_push is True
    assert op.retries == 0
    assert op.json["python_params"] == [
        "--catalog",
        "{{ ti.xcom_pull(task_ids='extract_and_upload_sources')['catalog'] }}",
        "--dataset",
        "{{ ti.xcom_pull(task_ids='extract_and_upload_sources')['dataset'] }}",
    ]
    assert (
        op.json["idempotency_token"]
        == "{{ ti.xcom_pull(task_ids='extract_and_upload_sources')['pipeline_run_id'] }}"
    )

    # Render templates and verify mocked execution + XCom metadata push + failure propagation
    class _FakeTI:
        def __init__(self) -> None:
            self.pushed: dict[str, object] = {}

        def xcom_pull(self, task_ids: str, key: str = "return_value"):
            return {
                "catalog": "retail_lakehouse",
                "dataset": "all",
                "pipeline_run_id": "e2e-abc123def456",
            }

        def xcom_push(self, key: str, value: object) -> None:
            self.pushed[key] = value

    fake_ti = _FakeTI()
    context = {"ti": fake_ti}
    op.render_template_fields(context)
    assert op.json["python_params"] == ["--catalog", "retail_lakehouse", "--dataset", "all"]
    assert op.json["idempotency_token"] == "e2e-abc123def456"

    mock_hook = MagicMock()
    mock_hook.run_now.return_value = 998877
    mock_hook.get_run_page_url.return_value = "https://dbc.example.com/#job/878131971175656/run/998877"
    mock_hook.get_run.return_value = {
        "state": {"life_cycle_state": "TERMINATED", "result_state": "SUCCESS", "state_message": ""}
    }
    with patch.object(DatabricksRunNowOperator, "_hook", new=mock_hook):
        op.execute(context)

    mock_hook.run_now.assert_called_once()
    assert mock_hook.run_now.call_args.args[0]["idempotency_token"] == "e2e-abc123def456"
    assert fake_ti.pushed["run_id"] == 998877
    assert (
        fake_ti.pushed["run_page_url"]
        == "https://dbc.example.com/#job/878131971175656/run/998877"
    )

    # Failure propagation
    mock_hook.get_run.return_value = {
        "state": {
            "life_cycle_state": "TERMINATED",
            "result_state": "FAILED",
            "state_message": "Simulated failure",
        },
        "tasks": [],
    }
    with patch.object(DatabricksRunNowOperator, "_hook", new=mock_hook):
        with pytest.raises(AirflowException, match="FAILED"):
            op.execute(context)
