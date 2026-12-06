from __future__ import annotations

import sys
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest
import yaml

from lakehouse.jobs import run_bronze_and_silver
from lakehouse.silver_processor import DATASET_ORDER


def test_databricks_bundle_hardening_and_paths():
    repo_root = Path(__file__).resolve().parents[2]
    bundle_path = repo_root / "deployment" / "databricks.yml"
    raw_text = bundle_path.read_text(encoding="utf-8")
    data = yaml.safe_load(raw_text)

    assert data["bundle"]["name"] == "retail_analytics_lakehouse"
    assert set(data["sync"]["paths"]) == {"../lakehouse", "../ingestion", "../config"}
    assert data["variables"]["catalog"]["default"] == "retail_lakehouse"

    job = data["resources"]["jobs"]["retail_lakehouse_bronze_silver"]
    assert job["max_concurrent_runs"] == 1
    assert job["timeout_seconds"] == 1800

    env_spec = job["environments"][0]["spec"]
    assert env_spec["client"] == "2"
    assert any("pydantic-settings" in d for d in env_spec["dependencies"])
    assert any("PyYAML" in d for d in env_spec["dependencies"])

    task = job["tasks"][0]
    assert task["timeout_seconds"] == 1800
    py_file = task["spark_python_task"]["python_file"]
    assert py_file == "../lakehouse/jobs/run_bronze_and_silver.py"
    assert (bundle_path.parent / py_file).resolve().exists()

    # No Windows paths or embedded tokens
    assert "D:\\" not in raw_text and "C:\\" not in raw_text
    assert "dapi" not in raw_text

    assert data["targets"]["dev"]["variables"]["catalog"] == "retail_lakehouse"
    assert data["targets"]["prod"]["variables"]["catalog"] == "retail_lakehouse"


def test_run_pipeline_orchestrates_bronze_and_chunked_silver_in_order(monkeypatch):
    fake_spark_mod = SimpleNamespace(
        SparkSession=SimpleNamespace(builder=SimpleNamespace(getOrCreate=lambda: MagicMock()))
    )
    monkeypatch.setitem(sys.modules, "pyspark", SimpleNamespace(sql=fake_spark_mod))
    monkeypatch.setitem(sys.modules, "pyspark.sql", fake_spark_mod)

    b_exe = MagicMock()
    b_exe.list_batch_dirs.side_effect = lambda root: [f"{root}/batch-1", f"{root}/batch-incomplete"]
    b_exe.file_exists.side_effect = lambda p: p.endswith("batch-1/_SUCCESS")

    s_exe = MagicMock()
    bronze_calls: list[str] = []
    silver_calls: list[str] = []

    def fake_bronze(executor, batch_dir, dataset_name, bronze_table, ingest_run_id, catalog):
        bronze_calls.append(dataset_name)

    def fake_silver(executor, dataset_name, bronze_table, silver_table, catalog, chunk_size):
        # First call returns 5 rows, second call returns 0 to terminate chunk loop
        count = 5 if silver_calls.count(dataset_name) == 0 else 0
        silver_calls.append(dataset_name)
        return SimpleNamespace(records_read=count)

    monkeypatch.setattr(run_bronze_and_silver, "DatabricksSparkBatchExecutor", lambda s: b_exe)
    monkeypatch.setattr(run_bronze_and_silver, "DatabricksSparkSilverExecutor", lambda s: s_exe)
    monkeypatch.setattr(run_bronze_and_silver, "process_bronze_batch", fake_bronze)
    monkeypatch.setattr(run_bronze_and_silver, "process_silver_dataset", fake_silver)

    run_bronze_and_silver.run_pipeline(catalog="retail_lakehouse", dataset="all")

    assert bronze_calls == list(DATASET_ORDER)
    assert silver_calls == [ds for ds in DATASET_ORDER for _ in (0, 1)]


def test_run_pipeline_single_dataset_and_unknown_dataset(monkeypatch):
    fake_spark_mod = SimpleNamespace(
        SparkSession=SimpleNamespace(builder=SimpleNamespace(getOrCreate=lambda: MagicMock()))
    )
    monkeypatch.setitem(sys.modules, "pyspark", SimpleNamespace(sql=fake_spark_mod))
    monkeypatch.setitem(sys.modules, "pyspark.sql", fake_spark_mod)

    b_exe = MagicMock()
    b_exe.list_batch_dirs.return_value = []
    monkeypatch.setattr(run_bronze_and_silver, "DatabricksSparkBatchExecutor", lambda s: b_exe)
    monkeypatch.setattr(
        run_bronze_and_silver, "DatabricksSparkSilverExecutor", lambda s: MagicMock()
    )

    with pytest.raises(ValueError, match="Unknown dataset"):
        run_bronze_and_silver.run_pipeline(catalog="retail_lakehouse", dataset="nonexistent")


def _create_project_markers(root: Path) -> Path:
    (root / "config").mkdir(parents=True, exist_ok=True)
    (root / "config" / "datasets.yaml").write_text("datasets: {}\n", encoding="utf-8")
    (root / "ingestion").mkdir(parents=True, exist_ok=True)
    (root / "lakehouse" / "jobs").mkdir(parents=True, exist_ok=True)
    return root


def test_resolve_repo_root_with_file_available(tmp_path: Path):
    project_root = _create_project_markers(tmp_path / "repo")
    script_path = project_root / "lakehouse" / "jobs" / "run_bronze_and_silver.py"
    script_path.write_text("", encoding="utf-8")

    resolved = run_bronze_and_silver.resolve_repo_root(
        script_file=str(script_path),
        cwd=tmp_path,
    )
    assert resolved == project_root.resolve()


def test_resolve_repo_root_serverless_without_file_from_root_and_child(tmp_path: Path):
    project_root = _create_project_markers(tmp_path / "bundle_files")
    child_dir = project_root / "lakehouse" / "jobs"

    assert (
        run_bronze_and_silver.resolve_repo_root(script_file=None, cwd=project_root)
        == project_root.resolve()
    )
    assert (
        run_bronze_and_silver.resolve_repo_root(script_file=None, cwd=child_dir)
        == project_root.resolve()
    )


def test_resolve_repo_root_raises_when_no_valid_root_found(tmp_path: Path):
    isolated = tmp_path / "empty_dir"
    isolated.mkdir(parents=True, exist_ok=True)

    with pytest.raises(RuntimeError, match="Unable to locate project root"):
        run_bronze_and_silver.resolve_repo_root(script_file=None, cwd=isolated)
