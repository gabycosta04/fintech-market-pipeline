# Fintech Market Pipeline

Data Application end-to-end para la ingesta, transformación y modelado de datos financieros multi-fuente (mercado cripto, divisas internacionales y tasas bancarias) hacia **Amazon Redshift**.

## Arquitectura actual (en construcción)
- **Fuente activa:** Binance Public API (`/api/v3/klines` horarias para `BTCUSDT`, `ETHUSDT`, `SOLUSDT`, `USDTARS`).
- **Staging:** Archivos `.parquet` locales en `data/staging/binance/`.
- **Transformación:** Limpieza, casteo de tipos, deduplicación por `(symbol, open_time_utc)` y métricas derivadas (`price_change_pct`, `intraday_range_pct`) en Pandas.
- **Destino (DW):** Amazon Redshift (`"<REDSHIFT_SCHEMA>"."raw_binance_klines"`), con carga **idempotente** por ventana temporal (`DELETE` de la ventana + `INSERT` transaccional).
- **Calidad y CI/CD:** Tests unitarios con `pytest`, linting con `ruff` y pipeline automático en GitHub Actions por cada PR y push a `main`.
- **Próximas fuentes:** Frankfurter API (divisas fiat) y ArgentinaDatos API (tasas de plazos fijos por banco para modelado SCD Tipo 2).

## Decisiones de diseño
- **Amazon Redshift como DW:** Se utiliza un motor OLAP columnar con `SORTKEY (open_time_utc)` para optimizar consultas analíticas por rango temporal.
- **Renombrado de columnas de precios:** `open`, `high`, `low` y `close` se renombran a `open_price`, `high_price`, `low_price` y `close_price` para evitar conflictos con palabras reservadas de Redshift (`OPEN`).
- **Idempotencia:** Antes de insertar una ventana `[start_date, end_date)`, se eliminan los registros previos de ese mismo rango dentro de la misma transacción, garantizando que los reintentos o backfills no generen duplicados.

## Estructura del proyecto
```text
fintech-market-pipeline/
├── .github/
│   └── workflows/
│       └── ci.yml           # CI/CD en GitHub Actions (ruff, pytest y uv build)
├── src/
│   └── fintech_pipeline/
│       ├── config.py        # Constantes y lectura de credenciales desde .env
│       ├── extract.py       # Extracción con exponential backoff y guardado en Parquet
│       ├── transform.py     # Limpieza, tipado y métricas derivadas
│       ├── load.py          # Creación de tabla y carga idempotente en Redshift
│       └── main.py          # Punto de entrada CLI
├── tests/
│   └── test_transform.py    # Tests unitarios de transformaciones con pytest
├── scripts/
│   └── check_redshift.py    # Script auxiliar para validar conteos y unicidad en Redshift
├── .env.example             # Plantilla de variables de entorno (sin credenciales)
└── pyproject.toml           # Dependencias y empaquetado con uv
```

## Requisitos previos
- Python 3.12+
- [uv](https://docs.astral.sh/uv/)
- Acceso a un clúster de Amazon Redshift

## Cómo ejecutar
```bash
# 1. Instalar dependencias y registrar el paquete
uv sync

# 2. Configurar credenciales locales (NUNCA subir .env al repositorio)
cp .env.example .env
# Completar REDSHIFT_HOST, REDSHIFT_PORT, REDSHIFT_DB, REDSHIFT_SCHEMA, REDSHIFT_USER y REDSHIFT_PASSWORD

# 3. Correr el pipeline para una ventana de fechas [start, end)
uv run fintech-pipeline --start-date 2026-12-03 --end-date 2026-12-05

# 4. Validar conteos y ausencia de duplicados en Redshift
uv run python scripts/check_redshift.py
```

## Tests y calidad de código
```bash
# Correr tests unitarios
uv run pytest -v

# Correr linter
uv run ruff check .
```