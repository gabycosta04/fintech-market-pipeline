"""DAG diario ELT multi-fuente (Binance + Frankfurter + ArgentinaDatos) hacia Redshift Bronze."""

from datetime import datetime, timedelta
from pathlib import Path

import pandas as pd
from airflow.sdk import dag, task

from fintech_pipeline.config import DEFAULT_SYMBOLS, get_redshift_config
from fintech_pipeline.extract import (
    extract_argentinadatos_to_staging,
    extract_binance_to_staging,
    extract_frankfurter_to_staging,
)
from fintech_pipeline.load import (
    load_argentinadatos_bronze,
    load_binance_bronze,
    load_frankfurter_bronze,
)

STAGING_DIR = Path("/opt/airflow/data/staging")


def _resolve_window(
    data_interval_start: datetime,
    data_interval_end: datetime,
) -> tuple[str, str]:
    """Devuelve la ventana [start_date, end_date) en formato YYYY-MM-DD."""
    start_str = data_interval_start.strftime("%Y-%m-%d")
    end_str = data_interval_end.strftime("%Y-%m-%d")
    if start_str >= end_str:
        end_str = (data_interval_start + timedelta(days=1)).strftime("%Y-%m-%d")
    return start_str, end_str


@dag(
    dag_id="elt_mercado_fintech",
    description="Ingesta diaria ELT en paralelo (Binance, Frankfurter y ArgentinaDatos) hacia Redshift Bronze.",
    schedule="@daily",
    start_date=datetime(2026, 12, 1),
    catchup=False,
    default_args={
        "owner": "data-engineering",
        "retries": 2,
        "retry_delay": timedelta(minutes=1),
    },
    tags=["fintech", "elt", "multi-fuente", "bronze"],
)
def elt_mercado_fintech() -> None:
    """Orquesta Extract (Parquet) -> Load (Redshift Bronze) en paralelo para las 3 APIs."""

    # --- Rama 1: Binance ---
    @task
    def extraer_binance(
        data_interval_start: datetime,
        data_interval_end: datetime,
    ) -> dict[str, str]:
        start_date, end_date = _resolve_window(data_interval_start, data_interval_end)
        path = extract_binance_to_staging(
            symbols=DEFAULT_SYMBOLS,
            start_date=start_date,
            end_date=end_date,
            output_dir=STAGING_DIR / "binance",
        )
        return {"path": str(path), "start_date": start_date, "end_date": end_date}

    @task
    def cargar_binance_bronze(meta: dict[str, str]) -> int:
        df = pd.read_parquet(meta["path"])
        return load_binance_bronze(
            df, get_redshift_config(), meta["start_date"], meta["end_date"]
        )

    # --- Rama 2: Frankfurter ---
    @task
    def extraer_frankfurter(
        data_interval_start: datetime,
        data_interval_end: datetime,
    ) -> dict[str, str]:
        start_date, end_date = _resolve_window(data_interval_start, data_interval_end)
        path = extract_frankfurter_to_staging(
            start_date=start_date,
            end_date=end_date,
            output_dir=STAGING_DIR / "frankfurter",
        )
        return {"path": str(path), "start_date": start_date, "end_date": end_date}

    @task
    def cargar_frankfurter_bronze(meta: dict[str, str]) -> int:
        df = pd.read_parquet(meta["path"])
        return load_frankfurter_bronze(
            df, get_redshift_config(), meta["start_date"], meta["end_date"]
        )

    # --- Rama 3: ArgentinaDatos ---
    @task
    def extraer_argentinadatos(data_interval_start: datetime) -> dict[str, str]:
        snapshot_date = data_interval_start.strftime("%Y-%m-%d")
        path = extract_argentinadatos_to_staging(
            snapshot_date=snapshot_date,
            output_dir=STAGING_DIR / "argentinadatos",
        )
        return {"path": str(path), "snapshot_date": snapshot_date}

    @task
    def cargar_argentinadatos_bronze(meta: dict[str, str]) -> int:
        df = pd.read_parquet(meta["path"])
        return load_argentinadatos_bronze(
            df, get_redshift_config(), meta["snapshot_date"]
        )

    @task.bash
    def ejecutar_dbt_build() -> str:
        """Ejecuta seed, staging, snapshot SCD2, marts y tests de calidad en Redshift."""
        return (
            "cd /opt/airflow/dbt && "
            "/opt/airflow/dbt_venv/bin/dbt build --profiles-dir /opt/airflow/dbt"
        )

    # Ejecución en paralelo de las 3 fuentes Bronze -> transformación y tests con dbt
    carga_binance = cargar_binance_bronze(extraer_binance())
    carga_frankfurter = cargar_frankfurter_bronze(extraer_frankfurter())
    carga_argentinadatos = cargar_argentinadatos_bronze(extraer_argentinadatos())

    [carga_binance, carga_frankfurter, carga_argentinadatos] >> ejecutar_dbt_build()


elt_mercado_fintech()