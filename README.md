# Fintech Market Pipeline

Data Application end-to-end bajo arquitectura **ELT** para la ingesta, persistencia en staging y carga idempotente de datos financieros multi-fuente (mercado cripto, divisas fiat internacionales y tasas de plazos fijos bancarios) hacia **Amazon Redshift**, orquestada con **Apache Airflow 3.4** y **Docker Compose**.

## Fuentes de datos (Capa Bronze)

| Fuente | Endpoint | Frecuencia | Tabla en Redshift | Contenido |
| :--- | :--- | :--- | :--- | :--- |
| **Binance Public API** | `/api/v3/klines` | Horaria (histórico por rango) | `raw_binance_velas` | Velas OHLCV horarias para `BTCUSDT`, `ETHUSDT`, `SOLUSDT` y `USDTARS`. |
| **Frankfurter API v2** | `/v2/rates` | Diaria (días hábiles) | `raw_frankfurter_divisas` | Tipos de cambio oficiales de referencia (`USD` contra `EUR`, `ARS`, `CLP`, `BRL`, `GBP`, `JPY`, `CHF`). |
| **ArgentinaDatos API** | `/v1/finanzas/tasas/plazoFijo` | Snapshot diario | `raw_argentinadatos_plazo_fijo` | Tasas nominales anuales (`tna_clientes`, `tna_no_clientes`) informadas por cada entidad bancaria. |

## Arquitectura actual

```text
[Binance API] ────────┐
[Frankfurter API] ────┼──► [Extract: extract.py] ──► Staging Parquet (data/staging/)
[ArgentinaDatos API] ─┘            │ (XCom liviano: ruta Parquet + fechas)
                                   ▼
                      [Load: load.py] ──► Amazon Redshift (Capa Bronze: raw_*)
                                              (DELETE de ventana + INSERT transaccional)
```

* **Orquestación:** DAG `elt_mercado_fintech` en Apache Airflow 3.4 (`LocalExecutor`), ejecutando las 3 fuentes en paralelo.
* **Calidad y CI/CD:** Tests unitarios con `pytest`, linting con `ruff` y pipeline automático en GitHub Actions por cada PR y push a `main`.
* **Próxima etapa:** Modelado analítico en capas (**Silver / Gold**) con `dbt` sobre Redshift (limpieza, deduplicación, Esquema Estrella, SCD Tipo 2 para historial de tasas bancarias y vistas finales de negocio).

## Decisiones de diseño

* **Enfoque ELT puro:** Python se limita a la extracción tolerante a fallos (*exponential backoff*), el parsing estructural mínimo hacia Parquet y la carga cruda en Redshift (`raw_*`). Las reglas de negocio, filtros y métricas derivadas se centralizan en SQL/dbt en la capa Silver para preservar el dato crudo y evitar reprocesar APIs externas.
* **Amazon Redshift como Data Warehouse:** Motor OLAP columnar con `SORTKEY` sobre la columna temporal de cada tabla (`fecha_apertura_utc`, `fecha_cotizacion`, `fecha_snapshot`) para optimizar consultas por rango de fechas.
* **Idempotencia e incrementalidad:** El DAG utiliza las fechas lógicas de Airflow (`data_interval_start` / `data_interval_end`, nunca `date.today()`). Cada carga elimina la ventana o snapshot previo e inserta los nuevos registros dentro de la misma transacción.
* **Manejo de fines de semana en Frankfurter:** La API no publica cotizaciones en días no hábiles; el extractor maneja respuestas vacías generando un Parquet con esquema válido sin interrumpir el flujo.
* **XCom liviano:** Las tareas intercambian únicamente rutas de archivos Parquet y fechas de ventana, evitando serializar DataFrames en la base de metadatos de Airflow.
* **Nomenclatura en español:** Tablas Bronze, columnas y DAG unificados en español para facilitar el consumo analítico y evitar conflictos con palabras reservadas de Redshift (como `OPEN`).

## Estructura del proyecto

```text
fintech-market-pipeline/
├── .github/workflows/ci.yml   # CI/CD en GitHub Actions (ruff, pytest y uv build)
├── dags/
│   └── elt_mercado_fintech.py # DAG diario ELT multi-fuente en paralelo (Airflow 3.4)
├── src/fintech_pipeline/
│   ├── config.py              # Constantes de las 3 APIs y lectura de credenciales desde .env
│   ├── extract.py             # Extracción con exponential backoff y staging Parquet
│   ├── load.py                # Creación de tablas y carga idempotente en Redshift (Bronze)
│   └── main.py                # Punto de entrada CLI para ejecuciones locales
├── tests/
│   └── test_extract.py        # Tests unitarios de parsing estructural con pytest
├── scripts/
│   └── check_redshift.py      # Script auxiliar para validar conteos en Redshift
├── Dockerfile                 # Imagen Airflow 3.4 + dependencias del pipeline
├── docker-compose.yaml        # Stack completo: Postgres (metadatos) + Airflow 3
├── .env.example               # Plantilla de variables de entorno (sin credenciales)
└── pyproject.toml             # Dependencias, empaquetado con uv y configuración de pytest
```

## Arquitectura de datos actual
<img width="1882" height="1388" alt="Arquitectura de datos" src="https://github.com/user-attachments/assets/8b1eb070-0b1c-4cfe-88a9-46a11fdf352f" />




## Requisitos previos

* Docker Desktop (con al menos 4 GB de RAM asignados)
* Python 3.12+ y [uv](https://docs.astral.sh/uv/) (para ejecución local y tests)
* Acceso a un clúster de Amazon Redshift

## Cómo ejecutar con Docker y Airflow

```bash
# 1. Configurar credenciales locales (NUNCA subir .env al repositorio)
cp .env.example .env
# Completar REDSHIFT_HOST, REDSHIFT_PORT, REDSHIFT_DB, REDSHIFT_SCHEMA, REDSHIFT_USER y REDSHIFT_PASSWORD
# Nota: si la contraseña contiene '$', envolverla entre comillas simples ('...') para Docker Compose.

# 2. Levantar Airflow 3 y su base de metadatos
docker compose up -d --build

# 3. Verificar que los contenedores estén saludables
docker compose ps
```

Abrir la interfaz web en **http://localhost:8080**, activar el DAG `elt_mercado_fintech` y disparar una corrida o un *backfill* (por ejemplo, en un rango de días hábiles como `2026-12-01` a `2026-12-05`).

```bash
# Ejecución alternativa por CLI local (sin Airflow)
uv sync
uv run fintech-pipeline --start-date 2026-12-03 --end-date 2026-12-05

# Apagar el entorno Docker al terminar
docker compose down
```

## Tests y calidad de código

```bash
uv sync
uv run ruff check .
uv run pytest -v
```
