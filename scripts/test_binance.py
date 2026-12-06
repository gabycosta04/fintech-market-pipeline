from datetime import datetime, timezone
from pathlib import Path

import pandas as pd
import requests

# 1. Parámetros (nada hardcodeado suelto en el medio del código)
BINANCE_URL = "https://api.binance.com/api/v3/klines"
SYMBOLS = ["BTCUSDT", "ETHUSDT", "SOLUSDT", "USDTARS"]
INTERVAL = "1h"

# Nombres oficiales de las 12 columnas que devuelve Binance
KLINE_COLUMNS = [
    "open_time_ms",
    "open",
    "high",
    "low",
    "close",
    "volume",
    "close_time_ms",
    "quote_asset_volume",
    "number_of_trades",
    "taker_buy_base_volume",
    "taker_buy_quote_volume",
    "ignore",
]


def fetch_klines(symbol: str, start_date: str, end_date: str) -> pd.DataFrame:
    """Descarga velas horarias de Binance para un símbolo y rango de fechas (YYYY-MM-DD)."""
    start_ms = int(
        datetime.strptime(start_date, "%Y-%m-%d")
        .replace(tzinfo=timezone.utc)
        .timestamp()
        * 1000
    )
    end_ms = int(
        datetime.strptime(end_date, "%Y-%m-%d")
        .replace(tzinfo=timezone.utc)
        .timestamp()
        * 1000
    )

    params = {
        "symbol": symbol,
        "interval": INTERVAL,
        "startTime": start_ms,
        "endTime": end_ms,
        "limit": 1000,
    }

    response = requests.get(BINANCE_URL, params=params, timeout=10)
    response.raise_for_status()  # Si la API devuelve error (400/500), frena y avisa

    raw_data = response.json()
    df = pd.DataFrame(raw_data, columns=KLINE_COLUMNS)

    # Descartamos la columna basura 'ignore' y agregamos el símbolo + auditoría
    df = df.drop(columns=["ignore"])
    df["symbol"] = symbol
    df["ingested_at_utc"] = datetime.now(timezone.utc)

    # Convertimos fechas de milisegundos a datetime legible en UTC
    df["open_time_utc"] = pd.to_datetime(df["open_time_ms"], unit="ms", utc=True)
    df["close_time_utc"] = pd.to_datetime(df["close_time_ms"], unit="ms", utc=True)

    # Convertimos columnas numéricas que vienen como texto a float
    numeric_cols = [
        "open",
        "high",
        "low",
        "close",
        "volume",
        "quote_asset_volume",
        "taker_buy_base_volume",
        "taker_buy_quote_volume",
    ]
    for col in numeric_cols:
        df[col] = df[col].astype(float)

    return df


def main() -> None:
    # Probamos bajar una ventana de 2 días completos (ej. 3 y 4 de diciembre de 2026)
    start_date = "2026-12-03"
    end_date = "2026-12-05"

    dataframes = []
    for symbol in SYMBOLS:
        print(f"Extrayendo {symbol} desde {start_date} hasta {end_date}...")
        df_symbol = fetch_klines(symbol, start_date, end_date)
        dataframes.append(df_symbol)

    # Unimos todos los símbolos en un solo DataFrame
    df_total = pd.concat(dataframes, ignore_index=True)

    print("\n--- RESUMEN DEL DATAFRAME ---")
    print(f"Filas y columnas: {df_total.shape}")
    print("\nPrimeras 5 filas:")
    print(df_total[["symbol", "open_time_utc", "open", "high", "low", "close", "volume"]].head())
    print("\nNulos por columna:")
    print(df_total.isna().sum())

    # Guardamos en formato Parquet (capa staging/raw local)
    output_dir = Path("data/staging/binance")
    output_dir.mkdir(parents=True, exist_ok=True)
    output_file = output_dir / f"klines_{start_date}_to_{end_date}.parquet"
    df_total.to_parquet(output_file, index=False)

    print(f"\nArchivo guardado con éxito en: {output_file}")


if __name__ == "__main__":
    main()