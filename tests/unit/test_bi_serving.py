import json
from pathlib import Path

from bi_serving.export_bi_extracts import ALLOWED_MARTS_TABLES


def test_allowed_marts_tables_covers_all_13_gold_models():
    assert len(ALLOWED_MARTS_TABLES) == 13
    assert "mart_price_realization" in ALLOWED_MARTS_TABLES
    assert "mart_inventory_position" in ALLOWED_MARTS_TABLES
    assert "mart_pricing_margin" not in ALLOWED_MARTS_TABLES


def test_pbids_file_is_valid_json_with_mode_null():
    pbids_path = (
        Path(__file__).resolve().parents[2]
        / "bi_serving"
        / "powerbi"
        / "retail_lakehouse_marts.pbids"
    )
    data = json.loads(pbids_path.read_text(encoding="utf-8"))
    assert data["version"] == "0.1"
    conn = data["connections"][0]
    assert conn["mode"] is None
    assert conn["details"]["protocol"] == "databricks"
