"""Extracción incremental de velas horarias desde la API pública de Binance"""

import time
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pandas as pd
import requests

from fintech_pipeline.config import (
    ARGENTINADATOS_PLAZO_FIJO_URL,
    BINANCE_BASE_URL,
    FRANKFURTER_BASE_CURRENCY,
    FRANKFURTER_BASE_URL,
    FRANKFURTER_QUOTES,
    KLINE_COLUMNS,
)


# Para pegarle a la API con Backoff
def _get_json_with_backoff(
    url: str,
    params: dict[str, Any] | None = None,
    max_retries: int = 3,
    timeout: int = 10,
) -> Any:
    """Ejecuta un GET HTTP con reintentos exponenciales (1s, 2s, 4s)."""
    for attempt in range(max_retries):
        try:
            response = requests.get(url, params=params, timeout=timeout)
            response.raise_for_status()
            return response.json()
        except requests.RequestException:
            if attempt == max_retries - 1:
                raise
            time.sleep(2**attempt)
    return []

# =============================================================================
# 1. API BINANCE (Brechas horarias cripto)
# =============================================================================

def parse_binance_klines(raw_rows: list[list[Any]], symbol: str) -> pd.DataFrame:
    """Convierte la respuesta cruda de Binance a un DataFrame tabular con metadatos de ingesta."""
    columns = [
        "par_cripto",
        "fecha_apertura_utc",
        "fecha_cierre_utc",
        "precio_apertura",
        "precio_maximo",
        "precio_minimo",
        "precio_cierre",
        "volumen_base",
        "volumen_cotizado",
        "cantidad_operaciones",
        "fecha_ingesta_utc",
    ]
    if not raw_rows:
        return pd.DataFrame(columns=columns)

    df = pd.DataFrame(raw_rows, columns=KLINE_COLUMNS)
    df["par_cripto"] = symbol
    df["fecha_apertura_utc"] = pd.to_datetime(
        df["open_time_ms"], unit="ms", utc=True
    ).dt.tz_localize(None)
    df["fecha_cierre_utc"] = pd.to_datetime(
        df["close_time_ms"], unit="ms", utc=True
    ).dt.tz_localize(None)

    df = df.rename(
        columns={
            "open": "precio_apertura",
            "high": "precio_maximo",
            "low": "precio_minimo",
            "close": "precio_cierre",
            "volume": "volumen_base",
            "quote_asset_volume": "volumen_cotizado",
            "number_of_trades": "cantidad_operaciones",
        }
    )

    for col in [
        "precio_apertura",
        "precio_maximo",
        "precio_minimo",
        "precio_cierre",
        "volumen_base",
        "volumen_cotizado",
    ]:
        df[col] = pd.to_numeric(df[col], errors="coerce")

    df["cantidad_operaciones"] = pd.to_numeric(
        df["cantidad_operaciones"], errors="coerce"
    ).astype("Int64")
    df["fecha_ingesta_utc"] = datetime.now(UTC).replace(tzinfo=None)

    return df[columns].reset_index(drop=True)


def extract_binance_to_staging(
    symbols: list[str],
    start_date: str,
    end_date: str,
    output_dir: Path,
) -> Path:
    """Extrae velas horarias de Binance para la ventana [start_date, end_date) y guarda Parquet."""
    start_ms = int(
        datetime.strptime(start_date, "%Y-%m-%d")
        .replace(tzinfo=UTC)
        .timestamp()
        * 1000
    )
    # Restamos 1 ms para excluir la vela 00:00 de end_date (ventana semiabierta)
    end_ms = (
        int(
            datetime.strptime(end_date, "%Y-%m-%d")
            .replace(tzinfo=UTC)
            .timestamp()
            * 1000
        )
        - 1
    )

    frames: list[pd.DataFrame] = []
    for symbol in symbols:
        params = {
            "symbol": symbol,
            "interval": "1h",
            "startTime": start_ms,
            "endTime": end_ms,
            "limit": 1000,
        }
        raw_rows = _get_json_with_backoff(BINANCE_BASE_URL, params=params)
        frames.append(parse_binance_klines(raw_rows, symbol))

    df_all = pd.concat(frames, ignore_index=True) if frames else parse_binance_klines([], "")
    output_dir.mkdir(parents=True, exist_ok=True)
    output_path = output_dir / f"velas_{start_date}_a_{end_date}.parquet"
    df_all.to_parquet(output_path, index=False)
    return output_path



# =============================================================================
# 2. FRANKFURTER (Tipos de cambio fiat diarios)
# =============================================================================

def parse_frankfurter_rates(records: list[dict[str, Any]]) -> pd.DataFrame:
    """Convierte la respuesta JSON de Frankfurter v2 a un DataFrame tabular crudo."""
    columns = [
        "fecha_cotizacion",
        "moneda_base",
        "moneda_destino",
        "tipo_cambio",
        "fecha_ingesta_utc",
    ]
    if not records:
        return pd.DataFrame(columns=columns)

    df = pd.DataFrame(records).rename(
        columns={
            "date": "fecha_cotizacion",
            "base": "moneda_base",
            "quote": "moneda_destino",
            "rate": "tipo_cambio",
        }
    )
    df["fecha_cotizacion"] = pd.to_datetime(df["fecha_cotizacion"], errors="coerce").dt.date
    df["tipo_cambio"] = pd.to_numeric(df["tipo_cambio"], errors="coerce")
    df["fecha_ingesta_utc"] = datetime.now(UTC).replace(tzinfo=None)

    return df[columns].reset_index(drop=True)


def extract_frankfurter_to_staging(
    start_date: str,
    end_date: str,
    output_dir: Path,
    base_currency: str = FRANKFURTER_BASE_CURRENCY,
    quotes: list[str] | None = None,
) -> Path:
    """Extrae tasas diarias de Frankfurter para [start_date, end_date) y guarda Parquet."""
    target_quotes = quotes or FRANKFURTER_QUOTES
    end_inclusive = (
        datetime.strptime(end_date, "%Y-%m-%d") - timedelta(days=1)
    ).strftime("%Y-%m-%d")
    end_inclusive = max(end_inclusive, start_date)

    params = {
        "base": base_currency,
        "quotes": ",".join(target_quotes),
        "from": start_date,
        "to": end_inclusive,
    }
    records = _get_json_with_backoff(FRANKFURTER_BASE_URL, params=params)
    df_raw = parse_frankfurter_rates(records if isinstance(records, list) else [])

    output_dir.mkdir(parents=True, exist_ok=True)
    output_path = output_dir / f"divisas_{start_date}_a_{end_date}.parquet"
    df_raw.to_parquet(output_path, index=False)
    return output_path



# =============================================================================
# 3. ARGENTINADATOS (Snapshot diario de tasas de plazo fijo)
# =============================================================================

def parse_argentinadatos_plazo_fijo(
    records: list[dict[str, Any]],
    snapshot_date: str,
) -> pd.DataFrame:
    """Convierte el snapshot JSON de ArgentinaDatos a un DataFrame tabular crudo."""
    columns = [
        "fecha_snapshot",
        "entidad",
        "tna_clientes",
        "tna_no_clientes",
        "enlace",
        "logo",
        "fecha_ingesta_utc",
    ]
    if not records:
        return pd.DataFrame(columns=columns)

    df = pd.DataFrame(records).rename(
        columns={
            "tnaClientes": "tna_clientes",
            "tnaNoClientes": "tna_no_clientes",
        }
    )
    for col in ["entidad", "tna_clientes", "tna_no_clientes", "enlace", "logo"]:
        if col not in df.columns:
            df[col] = None

    df["fecha_snapshot"] = pd.to_datetime(snapshot_date).date()
    df["tna_clientes"] = pd.to_numeric(df["tna_clientes"], errors="coerce")
    df["tna_no_clientes"] = pd.to_numeric(df["tna_no_clientes"], errors="coerce")
    df["fecha_ingesta_utc"] = datetime.now(UTC).replace(tzinfo=None)

    return df[columns].reset_index(drop=True)


def extract_argentinadatos_to_staging(
    snapshot_date: str,
    output_dir: Path,
) -> Path:
    """Extrae el snapshot actual de plazos fijos por banco y guarda Parquet."""
    records = _get_json_with_backoff(ARGENTINADATOS_PLAZO_FIJO_URL)
    df_raw = parse_argentinadatos_plazo_fijo(
        records if isinstance(records, list) else [],
        snapshot_date=snapshot_date,
    )

    output_dir.mkdir(parents=True, exist_ok=True)
    output_path = output_dir / f"plazo_fijo_{snapshot_date}.parquet"
    df_raw.to_parquet(output_path, index=False)
    return output_path