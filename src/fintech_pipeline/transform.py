"""Transformación y limpieza de velas horarias de Binance."""

from datetime import datetime, timezone

import pandas as pd

NUMERIC_COLUMNS = [
    "open",
    "high",
    "low",
    "close",
    "volume",
    "quote_asset_volume",
    "taker_buy_base_volume",
    "taker_buy_quote_volume",
]


def transform_klines(df_raw: pd.DataFrame) -> pd.DataFrame:
    """Limpia, castea tipos, deduplica y agrega métricas derivadas y auditoría."""
    df = df_raw.copy()

    if "ignore" in df.columns:
        df = df.drop(columns=["ignore"])

    # Fechas en UTC sin tzinfo para compatibilidad directa con TIMESTAMP en Redshift
    df["open_time_utc"] = pd.to_datetime(
        df["open_time_ms"], unit="ms", utc=True
    ).dt.tz_localize(None)
    df["close_time_utc"] = pd.to_datetime(
        df["close_time_ms"], unit="ms", utc=True
    ).dt.tz_localize(None)

    for col in NUMERIC_COLUMNS:
        df[col] = pd.to_numeric(df[col], errors="coerce")

    df["number_of_trades"] = pd.to_numeric(
        df["number_of_trades"], errors="coerce"
    ).astype("Int64")

    # Renombramos precios para evitar palabras reservadas de Redshift (ej. OPEN)
    df = df.rename(
        columns={
            "open": "open_price",
            "high": "high_price",
            "low": "low_price",
            "close": "close_price",
        }
    )

    # Eliminamos filas sin claves críticas o con precios inválidos
    df = df.dropna(
        subset=["symbol", "open_time_utc", "open_price", "high_price", "low_price", "close_price"]
    )
    df = df[df["open_price"] > 0]

    # Deduplicamos por clave de negocio (symbol + open_time_utc)
    df = df.drop_duplicates(subset=["symbol", "open_time_utc"], keep="last")

    # Métricas derivadas básicas (estado A -> estado B)
    df["price_change_pct"] = ((df["close_price"] - df["open_price"]) / df["open_price"]) * 100
    df["intraday_range_pct"] = ((df["high_price"] - df["low_price"]) / df["open_price"]) * 100
    df["ingested_at_utc"] = datetime.now(timezone.utc).replace(tzinfo=None)

    final_columns = [
        "symbol",
        "open_time_utc",
        "close_time_utc",
        "open_price",
        "high_price",
        "low_price",
        "close_price",
        "volume",
        "quote_asset_volume",
        "number_of_trades",
        "price_change_pct",
        "intraday_range_pct",
        "ingested_at_utc",
    ]
    return df[final_columns].reset_index(drop=True)