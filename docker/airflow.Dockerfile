# Airflow with the pipeline package installed, and dbt in its own virtual environment.
# dbt and Airflow pin different versions of shared libraries, so they are kept apart;
# the DAG calls dbt through its command line (DBT_BIN).
FROM apache/airflow:3.1.8-python3.12

RUN python -m venv /opt/airflow/dbt-venv \
 && /opt/airflow/dbt-venv/bin/pip install --no-cache-dir dbt-core==1.12.8 dbt-duckdb==1.11.1

COPY --chown=airflow:root pyproject.toml README.md /opt/pipeline/
COPY --chown=airflow:root src /opt/pipeline/src
RUN pip install --no-cache-dir "/opt/pipeline"

ENV SEOUL_DATA_DIR=/opt/airflow/data \
    DBT_PROJECT_DIR=/opt/pipeline/dbt \
    DBT_BIN=/opt/airflow/dbt-venv/bin/dbt
