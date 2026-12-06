"""Carga idempotente hacia Amazon Redshift (capa Bronze)."""

import pandas as pd
import psycopg2
from psycopg2.extras import execute_values

from fintech_pipeline.config import RedshiftConfig

TABLE_NAME = "raw_binance_klines"


def _to_native(val: object) -> object:
    """Convierte tipos de Pandas/NumPy a tipos nativos de Python para psycopg2."""
    if pd.isna(val):
        return None
    if hasattr(val, "to_pydatetime"):
        return val.to_pydatetime()
    if hasattr(val, "item"):
        return val.item()
    return val

def load_klines_to_redshift(
    df: pd.DataFrame,
    config: RedshiftConfig,
    start_date: str,
    end_date: str,
) -> int:
    """Crea la tabla si no existe y carga la ventana [start_date, end_date) de forma idempotente."""
    full_table = f'"{config.schema}"."{TABLE_NAME}"'

    create_table_sql = f"""
    CREATE TABLE IF NOT EXISTS {full_table} (
        symbol VARCHAR(20) NOT NULL,
        open_time_utc TIMESTAMP NOT NULL,
        close_time_utc TIMESTAMP NOT NULL,
        open_price DOUBLE PRECISION,
        high_price DOUBLE PRECISION,
        low_price DOUBLE PRECISION,
        close_price DOUBLE PRECISION,
        volume DOUBLE PRECISION,
        quote_asset_volume DOUBLE PRECISION,
        number_of_trades BIGINT,
        price_change_pct DOUBLE PRECISION,
        intraday_range_pct DOUBLE PRECISION,
        ingested_at_utc TIMESTAMP NOT NULL
    )
    SORTKEY (open_time_utc);
    """

    delete_window_sql = f"""
    DELETE FROM {full_table}
    WHERE open_time_utc >= %s AND open_time_utc < %s;
    """

    insert_sql = f"""
    INSERT INTO {full_table} (
        symbol, open_time_utc, close_time_utc, open_price, high_price, low_price, close_price,
        volume, quote_asset_volume, number_of_trades,
        price_change_pct, intraday_range_pct, ingested_at_utc
    ) VALUES %s;
    """

    rows = [
        tuple(_to_native(val) for val in row)
        for row in df.itertuples(index=False, name=None)
    ]

    with psycopg2.connect(
        host=config.host,
        port=config.port,
        dbname=config.dbname,
        user=config.user,
        password=config.password,
    ) as conn:
        with conn.cursor() as cur:
            cur.execute(create_table_sql)
            cur.execute(delete_window_sql, (start_date, end_date))
            if rows:
                execute_values(cur, insert_sql, rows, page_size=200)
        conn.commit()

    return len(rows)