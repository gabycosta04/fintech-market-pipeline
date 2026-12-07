"""Punto de entrada del pipeline ETL de Binance hacia Redshift."""

import argparse
from pathlib import Path

import pandas as pd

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


def run_pipeline(start_date: str, end_date: str) -> None:
    """Ejecuta Extract (Parquet staging) + Load (Redshift Bronze) para las 3 fuentes."""
    config = get_redshift_config()
    base_dir = Path("data/staging")
    
    # 1. Binance
    binance_path = extract_binance_to_staging(
        DEFAULT_SYMBOLS, start_date, end_date, base_dir / "binance"
    )
    binance_rows = load_binance_bronze(
        pd.read_parquet(binance_path), config, start_date, end_date
    )
    print(f"[Binance] {binance_rows} filas cargadas en raw_binance_velas.")
    
    
    # 2. Frankfurter
    frank_path = extract_frankfurter_to_staging(
        start_date, end_date, base_dir / "frankfurter"
    )
    frank_rows = load_frankfurter_bronze(
        pd.read_parquet(frank_path), config, start_date, end_date
    )
    print(f"[Frankfurter] {frank_rows} filas cargadas en raw_frankfurter_divisas.")

    
    # 3. ArgentinaDatos
    arg_path = extract_argentinadatos_to_staging(
        start_date, base_dir / "argentinadatos"
    )
    arg_rows = load_argentinadatos_bronze(
        pd.read_parquet(arg_path), config, start_date
    )
    print(f"[ArgentinaDatos] {arg_rows} filas cargadas en raw_argentinadatos_plazo_fijo.")




def main() -> None:
    """Parsea argumentos CLI y ejecuta el pipeline ELT Bronze."""
    parser = argparse.ArgumentParser(
        description="Pipeline ELT Bronze multi-fuente (Binance, Frankfurter, ArgentinaDatos)."
    )
    parser.add_argument("--start-date", required=True, help="Fecha inicio YYYY-MM-DD")
    parser.add_argument("--end-date", required=True, help="Fecha fin exclusiva YYYY-MM-DD")
    args = parser.parse_args()
    run_pipeline(args.start_date, args.end_date)


if __name__ == "__main__":
    main()