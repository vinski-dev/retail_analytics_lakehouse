from pathlib import Path

import yaml


def test_datasets_yaml_has_all_six_datasets():
    config_path = Path(__file__).resolve().parents[2] / "config" / "datasets.yaml"
    data = yaml.safe_load(config_path.read_text(encoding="utf-8"))
    datasets = data["datasets"]

    expected = {
        "store_master": 20,
        "product_master": 1000,
        "product_pricing": 943,
        "inventory_opening_snapshot": 17917,
        "inventory_movements": 32992,
        "pos_sales": 32209,
    }
    assert set(datasets.keys()) == set(expected.keys())
    for name, count in expected.items():
        assert datasets[name]["expected_baseline_rows"] == count
        assert datasets[name]["bronze_table"].startswith("bronze.raw_")
        assert datasets[name]["silver_table"].startswith("silver.")
