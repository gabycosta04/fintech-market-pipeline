"""Tests unitarios para el parsing estructural (capa Bronze) de las 3 APIs."""

from pathlib import Path

import pandas as pd
import pytest

from fintech_pipeline.extract import (
    parse_argentinadatos_plazo_fijo,
    parse_binance_klines,
    parse_frankfurter_rates,
)


def test_validez_renombrado_y_tipo_de_datos() -> None:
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


def test_validez_divisas_y_fin_de_semana() -> None:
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


def test_snapshot_y_nulos_plazo_fijo() -> None:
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


def test_registro_vacio() -> None:
    """Verifica que una respuesta vacía de Binance devuelva un DataFrame con esquema válido."""
    df = parse_binance_klines([], symbol="BTCUSDT")

    assert df.empty
    assert {"par_cripto", "fecha_apertura_utc", "precio_apertura", "precio_cierre"}.issubset(
        df.columns
    )


def test_manejo_seguro_ingesta() -> None:
    """Verifica manejo seguro si la API de plazos fijos responde vacía."""
    df = parse_argentinadatos_plazo_fijo([], snapshot_date="2026-12-10")

    assert df.empty
    assert {"entidad", "tna_clientes", "fecha_snapshot"}.issubset(df.columns)


def test_conservacion_estructura_orginal(tmp_path: Path) -> None:
    """Test de integración local: valida que escribir y leer Parquet conserve tipos y valores."""
    raw_rows = [
        [
            1733184000000, "100.0", "110.0", "95.0", "105.0", "50.5",
            1733187599999, "5200.0", 120, "25.0", "2600.0", "0",
        ]
    ]
    df_original = parse_binance_klines(raw_rows, symbol="ETHUSDT")
    parquet_file = tmp_path / "velas_test.parquet"
    df_original.to_parquet(parquet_file, index=False)

    df_leido = pd.read_parquet(parquet_file)

    assert len(df_leido) == 1
    assert df_leido.loc[0, "par_cripto"] == "ETHUSDT"
    assert df_leido.loc[0, "precio_maximo"] >= df_leido.loc[0, "precio_minimo"]
    assert pd.api.types.is_datetime64_any_dtype(df_leido["fecha_apertura_utc"])