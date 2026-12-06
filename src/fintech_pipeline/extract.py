"""Extracción incremental de velas horarias desde la API pública de Binance"""

import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import pandas as pd
import requests

from fintech_pipeline.config import (
    BASE_BACKOFF_SECONDS,
    BINANCE_URL,
    DEFAULT_INTERVAL,
    KLINE_COLUMNS,
    MAX_RETRIES,
    STAGING_DIR,
)


def _request_with_backoff(params: dict[str, Any]) -> list[list[Any]]:
    """Ejecuta un GET a Binance con reintentos exponenciales ante fallos de red."""
    for attempt in range(MAX_RETRIES):
        try:
            response = requests.get(BINANCE_URL, params=params, timeout=10)
            response.raise_for_status()
            return response.json()
        except requests.RequestException as exc:
            if attempt == MAX_RETRIES - 1:
                raise RuntimeError(
                    f"Error consultando Binance luego de {MAX_RETRIES} intentos."
                ) from exc
            wait_seconds = BASE_BACKOFF_SECONDS * (2**attempt)
            time.sleep(wait_seconds)
    return []


def fetch_symbol_klines(
    symbol: str,
    start_date: str,
    end_date: str,
    interval: str = DEFAULT_INTERVAL,
) -> pd.DataFrame:
    """Descarga velas de un símbolo en el rango [start_date, end_date) en UTC."""
    start_ms = int(
        datetime.strptime(start_date, "%Y-%m-%d")
        .replace(tzinfo=timezone.utc)
        .timestamp()
        * 1000
    )
    # Restamos 1 ms para no incluir la vela 00:00 del día end_date (evita solapamientos)
    end_ms = (
        int(
            datetime.strptime(end_date, "%Y-%m-%d")
            .replace(tzinfo=timezone.utc)
            .timestamp()
            * 1000
        )
        - 1
    )

    params = {
        "symbol": symbol,
        "interval": interval,
        "startTime": start_ms,
        "endTime": end_ms,
        "limit": 1000,
    }
    raw_data = _request_with_backoff(params)
    df = pd.DataFrame(raw_data, columns=KLINE_COLUMNS)
    df["symbol"] = symbol
    return df


def extract_to_staging(
    symbols: list[str],
    start_date: str,
    end_date: str,
    output_dir: Path = STAGING_DIR,
) -> Path:
    """Extrae todos los símbolos y guarda el archivo crudo en Parquet en staging."""
    frames = [fetch_symbol_klines(sym, start_date, end_date) for sym in symbols]
    df_raw = pd.concat(frames, ignore_index=True)

    output_dir.mkdir(parents=True, exist_ok=True)
    output_path = output_dir / f"klines_{start_date}_to_{end_date}.parquet"
    df_raw.to_parquet(output_path, index=False)
    return output_path