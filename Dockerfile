FROM apache/airflow:2.10.5-python3.12

USER root
RUN python -m venv /opt/dbt-venv \
    && chown -R airflow:root /opt/dbt-venv

USER airflow
RUN pip install --no-cache-dir --no-deps \
      "duckdb==2.0.1" \
    && /opt/dbt-venv/bin/pip install --no-cache-dir \
      "dbt-core==1.9.2" \
      "dbt-duckdb==1.9.2"

WORKDIR /opt/airflow
