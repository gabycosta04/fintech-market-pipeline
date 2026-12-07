"""Permite configurar la conexion a la DB que tenemos en Redshift"""

import os
from dataclasses import dataclass
from pathlib import Path

from dotenv import load_dotenv

load_dotenv()

# --- Binance (Brechas horarias de Criptos) ---
BINANCE_BASE_URL = "https://api.binance.com/api/v3/klines"
DEFAULT_SYMBOLS = ["BTCUSDT", "ETHUSDT", "SOLUSDT", "USDTARS"]
DEFAULT_INTERVAL = "1h"
MAX_RETRIES = 3
BASE_BACKOFF_SECONDS = 1
STAGING_DIR = Path("data/staging/binance")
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

# --- Frankfurter (Divisas fiat diarias) ---
FRANKFURTER_BASE_URL = "https://api.frankfurter.dev/v2/rates"
FRANKFURTER_BASE_CURRENCY = "USD" #=> moneda actual utilizada
FRANKFURTER_QUOTES = ["ARS", "CLP", "BRL", "EUR", "GBP", "JPY", "CHF"]

# --- ArgentinaDatos (Tasas de plazo fijo por banco) ---
ARGENTINADATOS_PLAZO_FIJO_URL = (
    "https://api.argentinadatos.com/v1/finanzas/tasas/plazoFijo"
) #=> esta se va actualizando siempre

@dataclass(frozen=True)
class RedshiftConfig:
    """Credenciales de conexión a Amazon Redshift leídas desde variables de entorno."""
    host: str
    port: int
    dbname: str
    schema: str
    user: str
    password: str


def get_redshift_config() -> RedshiftConfig:
    """Construye y valida la configuración de Redshift a partir del entorno."""
    required = [
        "REDSHIFT_HOST",
        "REDSHIFT_PORT",
        "REDSHIFT_DB",
        "REDSHIFT_SCHEMA",
        "REDSHIFT_USER",
        "REDSHIFT_PASSWORD",
    ]
    missing = [var for var in required if not os.getenv(var)]
    if missing:
        raise ValueError(f"Faltan variables de entorno obligatorias: {', '.join(missing)}")

    return RedshiftConfig(
        host=os.environ["REDSHIFT_HOST"],
        port=int(os.getenv("REDSHIFT_PORT", "5439")),
        dbname=os.environ["REDSHIFT_DB"],
        schema=os.environ["REDSHIFT_SCHEMA"],
        user=os.environ["REDSHIFT_USER"],
        password=os.environ["REDSHIFT_PASSWORD"],
    )