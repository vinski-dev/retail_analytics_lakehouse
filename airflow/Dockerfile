FROM apache/airflow:2.10.4-python3.11

ARG AIRFLOW_VERSION=2.10.4
ARG PYTHON_VERSION=3.11
ARG CONSTRAINTS_URL="https://raw.githubusercontent.com/apache/airflow/constraints-${AIRFLOW_VERSION}/constraints-${PYTHON_VERSION}.txt"

COPY airflow/requirements.txt /requirements.txt

RUN pip install --no-cache-dir \
    --constraint "${CONSTRAINTS_URL}" \
    -r /requirements.txt

RUN python -m venv /opt/airflow/dbt_venv \
    && /opt/airflow/dbt_venv/bin/pip install --no-cache-dir --upgrade pip \
    && /opt/airflow/dbt_venv/bin/pip install --no-cache-dir \
        dbt-core==1.11.8 \
        dbt-databricks==1.11.8 \
        dbt-metricflow==0.16.0
