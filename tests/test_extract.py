"""Tests unitarios para el parsing estructural (capa Bronze) de las 3 APIs."""

import pandas as pd
import pytest

from fintech_pipeline.extract import (
    parse_argentinadatos_plazo_fijo,
    parse_binance_klines,
    parse_frankfurter_rates,
)


def test_parse_binance_klines_builds_spanish_schema() -> None:
    """Verifica renombrado al español, tipos y columna de auditoría en Binance."""
    raw_rows = [
        [
            1733184000000, "100.0", "110.0", "95.0", "105.0", "50.5",
            1733187599999, "5200.0", 120, "25.0", "2600.0", "0",
        ]
    ]

    df = parse_binance_klines(raw_rows, symbol="BTCUSDT")

    assert len(df) == 1
    assert df.loc[0, "par_cripto"] == "BTCUSDT"
    assert df.loc[0, "precio_apertura"] == pytest.approx(100.0)
    assert df.loc[0, "cantidad_operaciones"] == 120
    assert pd.api.types.is_datetime64_any_dtype(df["fecha_apertura_utc"])
    assert "fecha_ingesta_utc" in df.columns


def test_parse_frankfurter_rates_and_empty_weekend() -> None:
    """Verifica parsing de divisas y manejo seguro de respuestas vacías (fin de semana)."""
    df_valid = parse_frankfurter_rates(
        [{"date": "2026-12-03", "base": "USD", "quote": "EUR", "rate": 0.92}]
    )
    assert len(df_valid) == 1
    assert df_valid.loc[0, "moneda_destino"] == "EUR"
    assert df_valid.loc[0, "tipo_cambio"] == pytest.approx(0.92)

    df_empty = parse_frankfurter_rates([])
    assert df_empty.empty
    assert "fecha_cotizacion" in df_empty.columns


def test_parse_argentinadatos_preserves_partial_rates() -> None:
    """Verifica parsing del snapshot de plazos fijos conservando nulos parciales en Bronze."""
    records = [
        {
            "entidad": "Banco Nación",
            "tnaClientes": 0.34,
            "tnaNoClientes": None,
            "enlace": "https://bna.com.ar",
            "logo": "https://bna.com.ar/logo.png",
        }
    ]

    df = parse_argentinadatos_plazo_fijo(records, snapshot_date="2026-12-07")

    assert len(df) == 1
    assert df.loc[0, "entidad"] == "Banco Nación"
    assert df.loc[0, "tna_clientes"] == pytest.approx(0.34)
    assert pd.isna(df.loc[0, "tna_no_clientes"])