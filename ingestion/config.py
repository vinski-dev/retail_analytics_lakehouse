from pathlib import Path
from typing import Literal

import yaml
from pydantic import BaseModel, Field
from pydantic_settings import BaseSettings, SettingsConfigDict


class PostgresSettings(BaseSettings):
    """Read-only PostgreSQL source connection settings loaded from environment."""

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )

    pghost: str = "127.0.0.1"
    pgport: int = 5432
    pgdatabase: str = "retail_source"
    pguser: str = "retail_reader"
    pgpassword: str = ""

    def dsn(self) -> str:
        return (
            f"host={self.pghost} port={self.pgport} dbname={self.pgdatabase} "
            f"user={self.pguser} password={self.pgpassword}"
        )


class DatabricksSettings(BaseSettings):
    """Databricks workspace and Unity Catalog settings loaded from environment."""

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )

    databricks_host: str = ""
    databricks_token: str = ""
    databricks_catalog: str = "retail_lakehouse"
    databricks_volume_schema: str = "bronze"
    databricks_volume_name: str = "raw_extracts"


class DatasetConfig(BaseModel):
    """Contract configuration for a single source dataset."""

    source_system: str
    source_schema: str
    source_table: str
    extract_mode: Literal["incremental", "full_snapshot"]
    watermark_column: str | None = None
    watermark_overlap_days: int = 0
    business_key: list[str]
    version_column: str | None = None
    bronze_table: str
    silver_table: str
    expected_baseline_rows: int = Field(ge=0)


def load_datasets_config(config_path: Path | None = None) -> dict[str, DatasetConfig]:
    """Load and validate all dataset definitions from config/datasets.yaml."""

    path = config_path or Path(__file__).resolve().parents[1] / "config" / "datasets.yaml"
    raw = yaml.safe_load(path.read_text(encoding="utf-8"))
    return {name: DatasetConfig(**cfg) for name, cfg in raw["datasets"].items()}
