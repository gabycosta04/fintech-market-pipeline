"""
3 Tests unitarios para las transformaciones de la API de binance
El archivo a testear es: src\fintech_pipeline\transform.py

En las pruebas usaremos datos de prueba (mocks) para validar que la funcionalidad siga andando con los Changes
"""

import pandas as pd
import pytest

from fintech_pipeline.config import KLINE_COLUMNS
from fintech_pipeline.transform import transform_klines  # archivo a testear


def _make_raw_row(
    symbol: str = "BTCUSDT",
    open_time_ms: int = 1733184000000,  # 2024-12-03 00:00:00 UTC
    close_time_ms: int = 1733187599999,
    open_val: str | None = "100.0",
    high_val: str = "110.0",
    low_val: str = "95.0",
    close_val: str = "105.0",
    volume: str = "50.5",
    trades: int = 120,
) -> dict[str, object]:
    
    """Este es un ejemplo de una fila cruda con la misma estructura que devuelve la API de Binance."""
    values = [
        open_time_ms,
        open_val,
        high_val,
        low_val,
        close_val,
        volume,
        close_time_ms,
        "5200.0",
        trades,
        "25.0",
        "2600.0",
        "0",  # columna 'ignore'
    ]
    row = dict(zip(KLINE_COLUMNS, values, strict=True))
    row["symbol"] = symbol
    return row


def test_transform_renames_casts_and_computes_metrics() -> None:
    """Verifica renombrado de columnas, casteo numérico y cálculo de métricas derivadas."""
    df_raw = pd.DataFrame([_make_raw_row(open_val="100.0", high_val="110.0", low_val="95.0", close_val="105.0")])

    df_result = transform_klines(df_raw)

    #estos son algunos tests simples
    assert len(df_result) == 1
    assert "ignore" not in df_result.columns
    assert "open_price" in df_result.columns
    assert df_result.loc[0, "open_price"] == 100.0
    assert df_result.loc[0, "close_price"] == 105.0
    # (105 - 100) / 100 * 100 = 5.0%
    assert df_result.loc[0, "price_change_pct"] == pytest.approx(5.0)
    # (110 - 95) / 100 * 100 = 15.0%
    assert df_result.loc[0, "intraday_range_pct"] == pytest.approx(15.0)
    assert pd.api.types.is_datetime64_any_dtype(df_result["open_time_utc"])


def test_transform_deduplicates_by_symbol_and_open_time() -> None:
    """Verifica que filas duplicadas para el mismo (symbol, open_time_utc) conserven la última."""
    row_old = _make_raw_row(symbol="ETHUSDT", close_val="3000.0")
    row_new = _make_raw_row(symbol="ETHUSDT", close_val="3050.0")
    df_raw = pd.DataFrame([row_old, row_new])

    df_result = transform_klines(df_raw)

    assert len(df_result) == 1
    assert df_result.loc[0, "close_price"] == 3050.0


def test_transform_filters_null_and_non_positive_prices() -> None:
    """Verifica que descarte filas con precio nulo o open_price <= 0."""
    valid_row = _make_raw_row(symbol="SOLUSDT", open_time_ms=1733184000000, open_val="200.0")
    null_row = _make_raw_row(symbol="SOLUSDT", open_time_ms=1733187600000, open_val=None)
    zero_row = _make_raw_row(symbol="SOLUSDT", open_time_ms=1733191200000, open_val="0.0")
    df_raw = pd.DataFrame([valid_row, null_row, zero_row])

    df_result = transform_klines(df_raw)

    assert len(df_result) == 1
    assert df_result.loc[0, "open_price"] == 200.0