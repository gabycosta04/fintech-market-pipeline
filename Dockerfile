FROM apache/airflow:3.4.0

# Instalamos las librerías que usa nuestro paquete src/fintech_pipeline
RUN pip install --no-cache-dir \
    pandas \
    pyarrow \
    psycopg2-binary \
    python-dotenv \
    requests

# Entorno aislado para dbt-core + dbt-redshift => para no tener conflicos coon los DAGS de Airflow
RUN python -m venv /opt/airflow/dbt_venv && \
    /opt/airflow/dbt_venv/bin/pip install --no-cache-dir --upgrade pip && \
    /opt/airflow/dbt_venv/bin/pip install --no-cache-dir dbt-core dbt-redshift