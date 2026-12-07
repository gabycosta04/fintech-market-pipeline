# Fintech Market Pipeline

Data Application end-to-end para la ingesta, transformación y modelado de datos financieros multi-fuente (mercado cripto, divisas internacionales y tasas bancarias) hacia **Amazon Redshift**.

## Arquitectura actual
- **Fuente activa:** Binance Public API (`/api/v3/klines` horarias para `BTCUSDT`, `ETHUSDT`, `SOLUSDT`, `USDTARS`).
- **Staging y Procesado:** Archivos `.parquet` locales en `data/staging/` y `data/processed/`.
- **Transformación:** Limpieza, casteo de tipos, deduplicación por `(symbol, open_time_utc)` y métricas derivadas (`price_change_pct`, `intraday_range_pct`) en Pandas.
- **Destino (DW):** Amazon Redshift (`"<REDSHIFT_SCHEMA>"."raw_binance_klines"`), con carga **idempotente** por ventana temporal (`DELETE` de la ventana + `INSERT` transaccional).
- **Orquestación y Contenedores:** Apache Airflow 3.4 (`LocalExecutor`) desplegado con Docker Compose, ejecutando un DAG diario incremental e idempotente (`binance_daily_etl`).
- **Calidad y CI/CD:** Tests unitarios con `pytest`, linting con `ruff` y pipeline automático en GitHub Actions por cada PR y push a `main`.
- **Próximas etapas (Extras):** Frankfurter API (divisas fiat), ArgentinaDatos API (tasas bancarias para SCD Tipo 2) y modelado dimensional en capas (Esquema Estrella + Data Marts).

## Decisiones de diseño
- **Amazon Redshift como DW:** Motor OLAP columnar con `SORTKEY (open_time_utc)` para optimizar consultas analíticas por rango temporal.
- **Renombrado de columnas de precios:** `open`, `high`, `low` y `close` se renombran a `open_price`, `high_price`, `low_price` y `close_price` para evitar conflictos con palabras reservadas de Redshift (`OPEN`).
- **Idempotencia e incrementalidad:** El DAG utiliza `data_interval_start` / `data_interval_end` de Airflow (nunca `date.today()`) y elimina la ventana previa en Redshift antes de insertar dentro de la misma transacción.
- **XCom liviano:** Las tareas intercambian únicamente rutas de archivos Parquet y fechas de ventana, evitando pasar DataFrames por la base de metadatos de Airflow.

## Estructura del proyecto
```text
fintech-market-pipeline/
├── .github/workflows/ci.yml   # CI/CD en GitHub Actions (ruff, pytest y uv build)
├── dags/
│   └── binance_daily_etl.py   # DAG diario incremental e idempotente (Airflow 3)
├── src/fintech_pipeline/
│   ├── config.py              # Constantes y lectura de credenciales desde .env
│   ├── extract.py             # Extracción con exponential backoff y guardado en Parquet
│   ├── transform.py           # Limpieza, tipado y métricas derivadas
│   ├── load.py                # Creación de tabla y carga idempotente en Redshift
│   └── main.py                # Punto de entrada CLI
├── tests/
│   └── test_transform.py      # Tests unitarios de transformaciones con pytest
├── scripts/
│   └── check_redshift.py      # Validación de conteos y unicidad en Redshift
├── Dockerfile                 # Imagen Airflow 3.4 + dependencias del pipeline
├── docker-compose.yaml        # Stack completo: Postgres (metadata) + Airflow 3
├── .env.example               # Plantilla de variables de entorno (sin credenciales)
└── pyproject.toml             # Dependencias y empaquetado con uv
```

## Requisitos previos
- Docker Desktop (con al menos 4 GB de RAM asignados)
- Python 3.12+ y [uv](https://docs.astral.sh/uv/) (para ejecución local y tests)
- Acceso a un clúster de Amazon Redshift

## Cómo ejecutar con Docker y Airflow
```bash
# 1. Configurar credenciales locales (NUNCA subir .env al repositorio)
cp .env.example .env
# Completar REDSHIFT_HOST, REDSHIFT_PORT, REDSHIFT_DB, REDSHIFT_SCHEMA, REDSHIFT_USER y REDSHIFT_PASSWORD

# 2. Levantar Airflow 3 y su base de metadatos
docker compose up -d --build

# 3. Verificar que los contenedores estén saludables
docker compose ps
```

Abrir la interfaz web en **http://localhost:8080**, activar el DAG `binance_daily_etl` y disparar una corrida o un *backfill*.

```bash
# Validar conteos y ausencia de duplicados en Redshift
uv run python scripts/check_redshift.py

# Apagar el entorno al terminar
docker compose down
```

## Tests y calidad de código
```bash
uv sync
uv run ruff check .
uv run pytest -v
```