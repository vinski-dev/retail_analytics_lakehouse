"""Export Databricks SQL Warehouse query history for 90-day usage audits."""

from __future__ import annotations

import argparse
import json
import os
from datetime import UTC, datetime
from pathlib import Path
from typing import Any


def build_query_history_sql(catalog: str = "retail_lakehouse", days: int = 90) -> str:
    """Return read-only SQL querying system.query.history for the target catalog."""
    safe_catalog = catalog.replace("'", "''")
    return (
        "SELECT statement_id, executed_by, execution_status, start_time, end_time, "
        "total_duration_ms, read_rows, read_bytes, statement_text "
        "FROM system.query.history "
        f"WHERE start_time >= current_timestamp() - INTERVAL {int(days)} DAYS "
        f"AND lower(statement_text) LIKE '%{safe_catalog.lower()}%' "
        "ORDER BY start_time DESC"
    )


def export_query_history(
    *,
    warehouse_id: str,
    catalog: str = "retail_lakehouse",
    days: int = 90,
    output_path: Path = Path(".ai-reports/query_history.json"),
    dry_run: bool = False,
) -> dict[str, Any]:
    """Execute read-only system.query.history query and persist results to JSON."""
    sql = build_query_history_sql(catalog=catalog, days=days)
    if dry_run:
        return {
            "dry_run": True,
            "warehouse_id": warehouse_id,
            "catalog": catalog,
            "days": days,
            "output_path": str(output_path),
            "sql": sql,
        }

    from databricks.sdk import WorkspaceClient
    from databricks.sdk.service.sql import Disposition, Format

    client = WorkspaceClient()
    response = client.statement_execution.execute_statement(
        warehouse_id=warehouse_id,
        statement=sql,
        disposition=Disposition.INLINE,
        format=Format.JSON_ARRAY,
        wait_timeout="50s",
    )
    schema_cols = (
        response.manifest.schema.columns
        if response.manifest and response.manifest.schema
        else []
    )
    columns = [col.name for col in schema_cols]
    rows = response.result.data_array if response.result and response.result.data_array else []
    records = [dict(zip(columns, row, strict=False)) for row in rows]
    payload = {
        "exported_at_utc": datetime.now(UTC).isoformat(),
        "catalog": catalog,
        "days": days,
        "row_count": len(records),
        "records": records,
    }
    output_path.parent.mkdir(parents=True, exist_ok=True)
    output_path.write_text(json.dumps(payload, indent=2), encoding="utf-8")
    return payload


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Export Databricks SQL Warehouse query history.")
    parser.add_argument(
        "--days", type=int, default=90, help="Lookback window in days (default: 90)."
    )
    parser.add_argument(
        "--catalog",
        default=os.getenv("DATABRICKS_CATALOG", "retail_lakehouse"),
        help="Catalog name filter (default: DATABRICKS_CATALOG or retail_lakehouse).",
    )
    parser.add_argument(
        "--warehouse-id",
        default=os.getenv("DATABRICKS_HTTP_PATH", "").rstrip("/").split("/")[-1],
        help="Databricks SQL Warehouse ID (defaults to ID parsed from DATABRICKS_HTTP_PATH).",
    )
    parser.add_argument(
        "--output",
        type=Path,
        default=Path(".ai-reports/query_history.json"),
        help="Local JSON output path (default: .ai-reports/query_history.json).",
    )
    parser.add_argument(
        "--dry-run", action="store_true", help="Print query plan without executing."
    )
    args = parser.parse_args(argv)

    if not args.dry_run and not args.warehouse_id:
        parser.error(
            "--warehouse-id (or DATABRICKS_HTTP_PATH) is required unless --dry-run is set."
        )

    result = export_query_history(
        warehouse_id=args.warehouse_id or "<warehouse_id>",
        catalog=args.catalog,
        days=args.days,
        output_path=args.output,
        dry_run=args.dry_run,
    )
    print(json.dumps(result, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
