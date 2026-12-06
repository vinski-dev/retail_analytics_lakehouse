from __future__ import annotations

import argparse
import sys
import uuid
from pathlib import Path


# Ensure repo root (containing ingestion/, lakehouse/, config/) is importable on Databricks.
def _has_project_markers(candidate: Path) -> bool:
    return (
        (candidate / "config" / "datasets.yaml").is_file()
        and (candidate / "ingestion").is_dir()
        and (candidate / "lakehouse").is_dir()
    )


def resolve_repo_root(
    script_file: str | None = None,
    cwd: Path | None = None,
) -> Path:
    """Resolve and validate project root using __file__ when present or cwd ancestors."""

    if script_file:
        script_path = Path(script_file).resolve()
        if len(script_path.parents) > 2:
            candidate = script_path.parents[2]
            if _has_project_markers(candidate):
                return candidate

    start_dir = (cwd or Path.cwd()).resolve()
    for candidate in (start_dir, *start_dir.parents):
        if _has_project_markers(candidate):
            return candidate

    raise RuntimeError(
        "Unable to locate project root containing config/datasets.yaml, "
        "ingestion/, and lakehouse/."
    )


_REPO_ROOT = str(resolve_repo_root(script_file=globals().get("__file__")))
if _REPO_ROOT not in sys.path:
    sys.path.insert(0, _REPO_ROOT)

from ingestion.config import load_datasets_config  # noqa: E402
from lakehouse.bronze_loader import DatabricksSparkBatchExecutor, process_bronze_batch  # noqa: E402
from lakehouse.silver_processor import DATASET_ORDER, process_silver_dataset  # noqa: E402
from lakehouse.silver_spark_executor import DatabricksSparkSilverExecutor  # noqa: E402


def run_pipeline(catalog: str = "retail_lakehouse", dataset: str = "all") -> None:
    from pyspark.sql import SparkSession

    spark = SparkSession.builder.getOrCreate()
    b_exe = DatabricksSparkBatchExecutor(spark)
    s_exe = DatabricksSparkSilverExecutor(spark)

    datasets = load_datasets_config()
    selected = list(DATASET_ORDER) if dataset == "all" else [dataset]
    run_id = f"job-{uuid.uuid4().hex[:12]}"

    for ds in selected:
        if ds not in datasets:
            raise ValueError(f"Unknown dataset '{ds}'.")
        cfg = datasets[ds]
        bronze_table = f"{catalog}.{cfg.bronze_table}"
        volume_root = f"/Volumes/{catalog}/bronze/raw_extracts/{ds}"
        for batch_dir in b_exe.list_batch_dirs(volume_root):
            if b_exe.file_exists(f"{batch_dir}/_SUCCESS"):
                process_bronze_batch(
                    executor=b_exe,
                    batch_dir=batch_dir,
                    dataset_name=ds,
                    bronze_table=bronze_table,
                    ingest_run_id=run_id,
                    catalog=catalog,
                )

    for ds in selected:
        cfg = datasets[ds]
        bronze_table = f"{catalog}.{cfg.bronze_table}"
        silver_table = f"{catalog}.{cfg.silver_table}"
        while True:
            res = process_silver_dataset(
                executor=s_exe,
                dataset_name=ds,
                bronze_table=bronze_table,
                silver_table=silver_table,
                catalog=catalog,
                chunk_size=10000,
            )
            if res.records_read == 0:
                break


def main() -> None:
    parser = argparse.ArgumentParser(description="Run Bronze and Silver Lakehouse pipeline.")
    parser.add_argument("--catalog", default="retail_lakehouse")
    parser.add_argument("--dataset", default="all")
    args = parser.parse_args()
    run_pipeline(catalog=args.catalog, dataset=args.dataset)


if __name__ == "__main__":
    main()
