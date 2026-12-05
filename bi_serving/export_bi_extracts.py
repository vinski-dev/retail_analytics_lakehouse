from __future__ import annotations

import argparse
import csv
from pathlib import Path

from databricks import sql
from dotenv import dotenv_values

ALLOWED_MARTS_TABLES: tuple[str, ...] = (
    "dim_date",
    "dim_store",
    "dim_product",
    "dim_product_pricing",
    "fct_pos_sales",
    "fct_inventory_movements",
    "mart_daily_sales",
    "mart_store_performance",
    "mart_product_performance",
    "mart_inventory_position",
    "mart_inventory_movement_analysis",
    "mart_stock_replenishment",
    "mart_price_realization",
)


def export_gold_extracts(
    output_dir: Path,
    catalog: str = "retail_lakehouse",
    schema: str = "gold",
    env_file: Path = Path(".env"),
) -> dict[str, int]:
    """Export contracted Gold tables from Databricks SQL Warehouse to UTF-8 CSVs."""

    env = dotenv_values(env_file)
    host = (env.get("DATABRICKS_HOST") or "").replace("https://", "").rstrip("/")
    http_path = env.get("DATABRICKS_HTTP_PATH") or ""
    token = env.get("DATABRICKS_TOKEN") or ""
    if not host or not http_path or not token:
        raise ValueError(
            "DATABRICKS_HOST, DATABRICKS_HTTP_PATH, and DATABRICKS_TOKEN must be set in .env."
        )

    output_dir.mkdir(parents=True, exist_ok=True)
    counts: dict[str, int] = {}

    with sql.connect(server_hostname=host, http_path=http_path, access_token=token) as conn:
        with conn.cursor() as cur:
            for table in ALLOWED_MARTS_TABLES:
                cur.execute(f"SELECT * FROM {catalog}.{schema}.{table}")
                cols = [desc[0] for desc in cur.description]
                rows = cur.fetchall()
                out_path = output_dir / f"{table}.csv"
                with out_path.open("w", newline="", encoding="utf-8") as fh:
                    writer = csv.writer(fh)
                    writer.writerow(cols)
                    writer.writerows(rows)
                counts[table] = len(rows)
                print(f"Exported {catalog}.{schema}.{table} -> {out_path} ({len(rows)} rows)")

    return counts


def main() -> None:
    parser = argparse.ArgumentParser(description="Export Gold marts to local CSVs for Power BI.")
    parser.add_argument("--output-dir", type=Path, default=Path("data/bi_extracts"))
    parser.add_argument("--catalog", default="retail_lakehouse")
    parser.add_argument("--schema", default="gold")
    args = parser.parse_args()
    export_gold_extracts(args.output_dir, catalog=args.catalog, schema=args.schema)


if __name__ == "__main__":
    main()
