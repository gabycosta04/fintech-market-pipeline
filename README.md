# Fintech Market Pipeline

Data Application end-to-end para la ingesta, transformación y modelado de datos financieros multi-fuente (mercado cripto, divisas internacionales y tasas bancarias).

## Fuentes de datos
- **Binance Public API:** velas horarias (`klines`) de pares cripto (`BTCUSDT`, `ETHUSDT`, `SOLUSDT`, `USDTARS`).
- **Frankfurter API** *(próximamente)*: tipo de cambio oficial diario de divisas fiat.
- **ArgentinaDatos API** *(próximamente)*: tasas de plazos fijos por entidad bancaria (para modelado SCD Tipo 2) y brecha cambiaria.

## Requisitos previos
- Python 3.12+
- [uv](https://docs.astral.sh/uv/)

## Cómo ejecutar (versión inicial)
```bash
# 1. Instalar dependencias
uv sync

# 2. Correr la extracción inicial de Binance a Staging (Parquet)
uv run python scripts/test_binance.py