# Retail Analytics Lakehouse

Downstream Retail Analytics Lakehouse built on **Databricks**, **Delta Lake**, **PySpark**, **dbt-databricks**, and **Power BI**, consuming from the validated PostgreSQL `retail_source` database.

## Architecture Overview

```text
PostgreSQL (retail_source)
  -> Python (psycopg3) Incremental/Full Extract -> Parquet + _MANIFEST.json + _SUCCESS
  -> Databricks SDK Upload -> Unity Catalog Volumes
  -> PySpark Bronze Loader (Delta MERGE on _bronze_record_id)
  -> PySpark Silver Processor (Validation, Quarantine, SCD2, Pricing, Facts, Checkpoints)
  -> dbt-databricks Gold Layer (Staging Views -> Intermediate -> Gold Tables)
  -> Power BI Desktop (Import Mode)
```

## Local Setup (Python 3.11)

```powershell
py -3.11 -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install --upgrade pip
pip install -e ".[dev]"
```

Copy `.env.example` to `.env` and populate your local PostgreSQL and Databricks credentials.
