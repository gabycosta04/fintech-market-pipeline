"""Carga idempotente hacia Amazon Redshift (capa Bronze) de las 3 APIS con los renombramientos de columnas"""

from typing import Any

import pandas as pd
import psycopg2
from psycopg2.extras import execute_values

from fintech_pipeline.config import RedshiftConfig

TABLA_BINANCE = "raw_binance_velas"
TABLA_FRANKFURTER = "raw_frankfurter_divisas"
TABLA_ARGENTINADATOS = "raw_argentinadatos_plazo_fijo"


def _to_native(val: object) -> object:
    """Convierte tipos de Pandas/NumPy a tipos nativos de Python para psycopg2."""
    if pd.isna(val):
        return None
    if hasattr(val, "to_pydatetime"):
        return val.to_pydatetime()
    if hasattr(val, "item"):
        return val.item()
    return val

def _load_idempotent(
    df: pd.DataFrame,
    config: RedshiftConfig,
    create_table_sql: str,
    delete_sql: str,
    delete_params: tuple[Any, ...],
    insert_sql: str,
) -> int:
    """Ejecuta creación de tabla, borrado de ventana e inserción masiva en una sola transacción de forma idempotente"""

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
            cur.execute(delete_sql, delete_params)
            if rows:
                execute_values(cur, insert_sql, rows, page_size=200)
        conn.commit()

    return len(rows)


def load_binance_bronze(
    df: pd.DataFrame,
    config: RedshiftConfig,
    start_date: str,
    end_date: str,
) -> int:
    """Carga idempotente de velas horarias en raw_binance_velas para [start_date, end_date)."""
    full_table = f'"{config.schema}"."{TABLA_BINANCE}"'

    create_sql = f"""
    CREATE TABLE IF NOT EXISTS {full_table} (
        par_cripto VARCHAR(20) NOT NULL,
        fecha_apertura_utc TIMESTAMP NOT NULL,
        fecha_cierre_utc TIMESTAMP NOT NULL,
        precio_apertura DOUBLE PRECISION,
        precio_maximo DOUBLE PRECISION,
        precio_minimo DOUBLE PRECISION,
        precio_cierre DOUBLE PRECISION,
        volumen_base DOUBLE PRECISION,
        volumen_cotizado DOUBLE PRECISION,
        cantidad_operaciones BIGINT,
        fecha_ingesta_utc TIMESTAMP NOT NULL
    )
    SORTKEY (fecha_apertura_utc);
    """

    delete_sql = f"""
    DELETE FROM {full_table}
    WHERE fecha_apertura_utc >= %s AND fecha_apertura_utc < %s;
    """

    insert_sql = f"""
    INSERT INTO {full_table} (
        par_cripto, fecha_apertura_utc, fecha_cierre_utc,
        precio_apertura, precio_maximo, precio_minimo, precio_cierre,
        volumen_base, volumen_cotizado, cantidad_operaciones, fecha_ingesta_utc
    ) VALUES %s;
    """
    
    return _load_idempotent(df, config, create_sql, delete_sql, (start_date, end_date), insert_sql)


def load_frankfurter_bronze(
    df: pd.DataFrame,
    config: RedshiftConfig,
    start_date: str,
    end_date: str,
) -> int:
    """Carga idempotente de cotizaciones fiat en raw_frankfurter_divisas para [start_date, end_date)."""
    full_table = f'"{config.schema}"."{TABLA_FRANKFURTER}"'

    create_sql = f"""
    CREATE TABLE IF NOT EXISTS {full_table} (
        fecha_cotizacion DATE NOT NULL,
        moneda_base VARCHAR(10) NOT NULL,
        moneda_destino VARCHAR(10) NOT NULL,
        tipo_cambio DOUBLE PRECISION,
        fecha_ingesta_utc TIMESTAMP NOT NULL
    )
    SORTKEY (fecha_cotizacion);
    """

    delete_sql = f"""
    DELETE FROM {full_table}
    WHERE fecha_cotizacion >= %s AND fecha_cotizacion < %s;
    """

    insert_sql = f"""
    INSERT INTO {full_table} (
        fecha_cotizacion, moneda_base, moneda_destino, tipo_cambio, fecha_ingesta_utc
    ) VALUES %s;
    """

    return _load_idempotent(df, config, create_sql, delete_sql, (start_date, end_date), insert_sql)


def load_argentinadatos_bronze(
    df: pd.DataFrame,
    config: RedshiftConfig,
    snapshot_date: str,
) -> int:
    """Carga idempotente del snapshot diario en raw_argentinadatos_plazo_fijo."""
    full_table = f'"{config.schema}"."{TABLA_ARGENTINADATOS}"'

    create_sql = f"""
    CREATE TABLE IF NOT EXISTS {full_table} (
        fecha_snapshot DATE NOT NULL,
        entidad VARCHAR(200),
        tna_clientes DOUBLE PRECISION,
        tna_no_clientes DOUBLE PRECISION,
        enlace VARCHAR(500),
        logo VARCHAR(500),
        fecha_ingesta_utc TIMESTAMP NOT NULL
    )
    SORTKEY (fecha_snapshot);
    """

    delete_sql = f"""
    DELETE FROM {full_table}
    WHERE fecha_snapshot = %s;
    """

    insert_sql = f"""
    INSERT INTO {full_table} (
        fecha_snapshot, entidad, tna_clientes, tna_no_clientes,
        enlace, logo, fecha_ingesta_utc
    ) VALUES %s;
    """

    return _load_idempotent(df, config, create_sql, delete_sql, (snapshot_date,), insert_sql)