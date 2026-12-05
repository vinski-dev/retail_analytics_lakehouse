from __future__ import annotations

import argparse
from datetime import datetime
from pathlib import Path

from ingestion.config import DatabricksSettings, PostgresSettings, load_datasets_config
from ingestion.postgres_extractor import extract_dataset_to_parquet
from ingestion.volume_uploader import upload_batch_to_volume


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Extract retail_source datasets to Parquet and optionally upload to UC Volumes."
    )
    parser.add_argument(
        "--dataset",
        default="all",
        help="Dataset name from config/datasets.yaml or 'all'.",
    )
    parser.add_argument(
        "--staging-dir",
        type=Path,
        default=Path("staging"),
        help="Local directory for staged Parquet batches.",
    )
    parser.add_argument(
        "--watermark-start",
        type=datetime.fromisoformat,
        default=None,
        help="Optional naive ISO timestamp lower bound (YYYY-MM-DDTHH:MM:SS).",
    )
    parser.add_argument(
        "--watermark-end",
        type=datetime.fromisoformat,
        default=None,
        help="Optional naive ISO timestamp upper bound (YYYY-MM-DDTHH:MM:SS).",
    )
    parser.add_argument(
        "--logical-run-key",
        default="initial",
        help="Logical run key for deterministic extract_batch_id generation.",
    )
    parser.add_argument(
        "--upload",
        action="store_true",
        help="Upload completed Parquet batches to Databricks Unity Catalog Volumes.",
    )
    args = parser.parse_args()

    datasets = load_datasets_config()
    selected = list(datasets.keys()) if args.dataset == "all" else [args.dataset]

    pg_settings = PostgresSettings()
    db_settings = DatabricksSettings()

    for name in selected:
        if name not in datasets:
            raise ValueError(f"Unknown dataset '{name}'. Available: {sorted(datasets.keys())}")
        batch_dir = extract_dataset_to_parquet(
            dataset_name=name,
            cfg=datasets[name],
            pg_settings=pg_settings,
            staging_root=args.staging_dir,
            watermark_start=args.watermark_start,
            watermark_end=args.watermark_end,
            logical_run_key=args.logical_run_key,
        )
        print(f"Extracted {name} -> {batch_dir}")
        if args.upload:
            remote_dir = upload_batch_to_volume(batch_dir, db_settings)
            print(f"Uploaded  {name} -> {remote_dir}")


if __name__ == "__main__":
    main()
