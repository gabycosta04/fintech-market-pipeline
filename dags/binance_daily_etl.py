"""DAG diario incremental e idempotente: Binance -> Staging Parquet -> Redshift."""

from datetime import datetime, timedelta
from pathlib import Path

import pandas as pd
from airflow.sdk import dag, task

from fintech_pipeline.config import DEFAULT_SYMBOLS, get_redshift_config
from fintech_pipeline.extract import extract_to_staging
from fintech_pipeline.load import load_klines_to_redshift
from fintech_pipeline.transform import transform_klines

STAGING_DIR = Path("/opt/airflow/data/staging/binance")
PROCESSED_DIR = Path("/opt/airflow/data/processed/binance")


def _resolve_window(
    data_interval_start: datetime,
    data_interval_end: datetime,
) -> tuple[str, str]:
    """Devuelve la ventana [start_date, end_date) en formato YYYY-MM-DD."""
    start_str = data_interval_start.strftime("%Y-%m-%d")
    end_str = data_interval_end.strftime("%Y-%m-%d")
    # En corridas manuales start y end pueden coincidir; aseguramos ventana de 1 día
    if start_str >= end_str:
        end_str = (data_interval_start + timedelta(days=1)).strftime("%Y-%m-%d")
    return start_str, end_str


@dag(
    dag_id="binance_daily_etl",
    description="Extrae velas horarias de Binance, transforma en Pandas y carga en Redshift.",
    schedule="@daily",
    start_date=datetime(2026, 12, 1),
    catchup=False,
    default_args={
        "owner": "data-engineering",
        "retries": 2,
        "retry_delay": timedelta(minutes=1),
    },
    tags=["fintech", "binance", "bronze"],
)
def binance_daily_etl() -> None:
    """Flujo ETL diario incremental e idempotente para velas horarias de Binance."""

    @task
    def extraer_binance(
        data_interval_start: datetime,
        data_interval_end: datetime,
    ) -> dict[str, str]:
        """Descarga la ventana desde Binance y guarda el Parquet crudo en staging."""
        start_date, end_date = _resolve_window(data_interval_start, data_interval_end)
        raw_path = extract_to_staging(
            symbols=DEFAULT_SYMBOLS,
            start_date=start_date,
            end_date=end_date,
            output_dir=STAGING_DIR,
        )
        return {
            "raw_path": str(raw_path),
            "start_date": start_date,
            "end_date": end_date,
        }

    @task
    def transformar_binance(meta: dict[str, str]) -> dict[str, str]:
        """Lee el Parquet crudo, limpia/transforma y guarda el Parquet procesado."""
        df_raw = pd.read_parquet(meta["raw_path"])
        df_clean = transform_klines(df_raw)

        PROCESSED_DIR.mkdir(parents=True, exist_ok=True)
        clean_path = (
            PROCESSED_DIR
            / f"klines_clean_{meta['start_date']}_to_{meta['end_date']}.parquet"
        )
        df_clean.to_parquet(clean_path, index=False)

        return {
            "clean_path": str(clean_path),
            "start_date": meta["start_date"],
            "end_date": meta["end_date"],
        }

    @task
    def cargar_redshift(meta: dict[str, str]) -> int:
        """Carga de forma idempotente (DELETE + INSERT) la ventana en Amazon Redshift."""
        df_clean = pd.read_parquet(meta["clean_path"])
        config = get_redshift_config()
        loaded_rows = load_klines_to_redshift(
            df=df_clean,
            config=config,
            start_date=meta["start_date"],
            end_date=meta["end_date"],
        )
        return loaded_rows

    datos_crudos = extraer_binance()
    datos_limpios = transformar_binance(datos_crudos)
    cargar_redshift(datos_limpios)


binance_daily_etl()