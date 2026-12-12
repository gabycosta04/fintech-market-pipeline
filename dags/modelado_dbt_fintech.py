"""DAG 2: Modelado analítico en dbt sobre Redshift (disparado por Asset desde la ingesta Bronze)."""

from datetime import datetime, timedelta

from airflow.sdk import Asset, dag, task

BRONZE_READY_ASSET = Asset("fintech://redshift/bronze_ready")
DBT_CMD = "cd /opt/airflow/dbt && /opt/airflow/dbt_venv/bin/dbt"
DBT_FLAGS = "--profiles-dir /opt/airflow/dbt"


@dag(
    dag_id="modelado_dbt_fintech",
    description="Ejecuta seeds, staging, snapshot SCD2, Esquema Estrella, vistas Gold y dbt test en Redshift.",
    schedule=[BRONZE_READY_ASSET],
    start_date=datetime(2026, 12, 1),
    catchup=False,
    default_args={
        "owner": "data-engineering",
        "retries": 1,
        "retry_delay": timedelta(minutes=1),
    },
    tags=["fintech", "dbt", "silver", "gold"],
)
def modelado_dbt_fintech() -> None:
    """Orquesta el pipeline completo de transformación y testing en dbt."""

    @task.bash
    def dbt_seed_y_staging() -> str:
        """Carga el seed catalogo_activos y actualiza las vistas de staging (Silver 1)."""
        return f"{DBT_CMD} seed {DBT_FLAGS} && {DBT_CMD} run --select staging {DBT_FLAGS}"

    @task.bash
    def dbt_snapshot_scd2() -> str:
        """Actualiza el snapshot SCD Tipo 2 de tasas bancarias (snap_bancos_tasas)."""
        return f"{DBT_CMD} snapshot {DBT_FLAGS}"

    @task.bash
    def dbt_run_marts() -> str:
        """Construye el Esquema Estrella (marts/core) y las 4 vistas finales (marts/negocio)."""
        return f"{DBT_CMD} run --select marts {DBT_FLAGS}"

    @task.bash
    def dbt_test_calidad() -> str:
        """Ejecuta todos los tests genéricos y singulares de calidad de datos en Redshift."""
        return f"{DBT_CMD} test {DBT_FLAGS}"

    dbt_seed_y_staging() >> dbt_snapshot_scd2() >> dbt_run_marts() >> dbt_test_calidad()


modelado_dbt_fintech()