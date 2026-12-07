FROM apache/airflow:3.4.0

# Instalamos las librerías que usa nuestro paquete src/fintech_pipeline
RUN pip install --no-cache-dir \
    pandas \
    pyarrow \
    psycopg2-binary \
    python-dotenv \
    requests