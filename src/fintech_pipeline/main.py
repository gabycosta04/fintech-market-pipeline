"""Punto de entrada del pipeline ETL de Binance hacia Redshift."""

import argparse

import pandas as pd

from fintech_pipeline.config import DEFAULT_SYMBOLS, get_redshift_config
from fintech_pipeline.extract import extract_to_staging
from fintech_pipeline.load import load_klines_to_redshift
from fintech_pipeline.transform import transform_klines


def run_pipeline(start_date: str, end_date: str) -> None:
    """Ejecuta Extracción -> Staging Parquet -> Transformación -> Carga a Redshift."""
    print(f"[1/3] Extrayendo Binance ({start_date} a {end_date})...")
    staging_path = extract_to_staging(DEFAULT_SYMBOLS, start_date, end_date)
    print(f"      Guardado en staging: {staging_path}")

    print("[2/3] Transformando datos...")
    df_raw = pd.read_parquet(staging_path)
    df_clean = transform_klines(df_raw)
    print(f"      Filas limpias listas para cargar: {len(df_clean)}")

    print("[3/3] Cargando en Amazon Redshift (idempotente)...")
    config = get_redshift_config()
    loaded = load_klines_to_redshift(df_clean, config, start_date, end_date)
    print(f"      Carga completada: {loaded} filas en {config.schema}.raw_binance_klines")


def main() -> None:
    parser = argparse.ArgumentParser(description="Pipeline ETL Binance -> Redshift")
    parser.add_argument("--start-date", default="2026-12-03", help="Fecha inicio YYYY-MM-DD")
    parser.add_argument("--end-date", default="2026-12-05", help="Fecha fin exclusiva YYYY-MM-DD")
    args = parser.parse_args()
    run_pipeline(args.start_date, args.end_date)


if __name__ == "__main__":
    main()