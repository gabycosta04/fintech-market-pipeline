# Fintech Market Pipeline

Data Application end-to-end bajo arquitectura **ELT** para la ingesta, modelado dimensional y exposición analítica de datos financieros multi-fuente (cripto, divisas fiat internacionales y tasas de plazos fijos bancarios) sobre **Amazon Redshift**, orquestada con **Apache Airflow 3.4**, **dbt Core** y **Docker Compose**.

> **Video de demostración:** [Ver video de demostración](https://drive.google.com/file/d/1gncJaxFYM4W9Xm1Di2xUK2LfcRFoSMe_/view?usp=sharing)

> **Documentación técnica detallada:** ver [`docs/DECISIONS.md`](docs/DECISIONS.md) (parámetros de APIs, diccionario de capas y decisiones de arquitectura).

## Problema que resuelve

Centraliza en un único Data Warehouse tres fuentes financieras públicas que hoy se consultan por separado —mercado cripto 24/7, tipos de cambio oficiales de bancos centrales y tasas bancarias de plazo fijo sin histórico— para responder con vistas listas para BI:
* Valuación diaria de criptoactivos en 4 monedas (`USD`, `EUR`, `BRL`, `ARS`) y **brecha cambiaria** (dólar cripto vs. dólar oficial).
* Comparativa mensual de **carry trade** (plazo fijo prorrateado vs. variación del `USDTARS`).
* **Ranking histórico de bancos** mediante SCD Tipo 2 (variación de TNA respecto a su versión anterior).
* **Monitor de volatilidad y liquidez horaria** (días hábiles vs. fines de semana).

## Arquitectura end-to-end

```text
[Binance API] ────────┐
[Frankfurter API v2] ─┼──► [DAG 1: ingesta_bronze_fintech (@daily)]
[ArgentinaDatos API] ─┘      ├─ Extract (Python) ──► Staging Parquet (data/staging/)
                             ├─ Load (Python)    ──► Redshift Bronze (raw_*)
                             └─ Validar Bronze   ──► Emite Asset (redshift://fintech/bronze_ready)
                                                           │ (Trigger automático)
                                                           ▼
                           [DAG 2: modelado_dbt_fintech (schedule=[Asset])]
                             ├─ dbt seed + staging (view: stg_*)
                             ├─ dbt snapshot       (SCD2: snap_bancos_tasas)
                             ├─ dbt run marts      (ephemeral: int_* -> table: dim_*/fct_* -> view: vw_mart_*)
                             └─ dbt test           (calidad de datos en Redshift)
```

![Grafo de arquitectura del Data Pipeline](docs/images/Arquitectura%20de%20Data%20Pipeline.png)

![Grafo de linaje de datos en dbt docs](docs/images/Linaje%20DBT.png)

## Fuentes de datos y vistas finales

| Fuente | Frecuencia | Tabla Bronze (`raw_*`) | Contenido principal |
| :--- | :--- | :--- | :--- |
| **Binance Public API** | Horaria | `raw_binance_velas` | Velas OHLCV horarias (`BTCUSDT`, `ETHUSDT`, `SOLUSDT`, `USDTARS`). |
| **Frankfurter API v2** | Diaria (hábiles) | `raw_frankfurter_divisas` | Tipos de cambio oficiales (`USD` vs. `ARS`, `EUR`, `BRL`, `GBP`, `JPY`, `CHF`). |
| **ArgentinaDatos API** | Snapshot diario | `raw_argentinadatos_plazo_fijo` | Tasas TNA vigentes por entidad bancaria (base de la SCD Tipo 2). |

**Vistas de consumo final (Gold):**
* `vw_mart_resumen_diario_cripto_multimoneda`
* `vw_mart_carry_trade_plazo_fijo_vs_dolar_cripto`
* `vw_mart_ranking_bancos_vigentes`
* `vw_mart_monitor_volatilidad_horaria`

*(Detalle de parámetros de APIs, columnas y capas del modelo en [`docs/DECISIONS.md`](docs/DECISIONS.md)).*

## Estructura del proyecto

```text
fintech-market-pipeline/
├── .github/workflows/ci.yml      # CI/CD en GitHub Actions (ruff, pytest y uv build)
├── dags/
│   ├── ingesta_bronze_fintech.py # DAG 1: ingesta paralela + validación Bronze + Asset
│   └── modelado_dbt_fintech.py   # DAG 2: modelado dbt + SCD2 + dbt test (disparado por Asset)
├── dbt/                          # Proyecto dbt-redshift (seeds, snapshots, staging, intermediate, marts, tests)
├── docs/
│   ├── DECISIONS.md              # Especificación de APIs, capas y decisiones técnicas
│   └── images/                   # Capturas de arquitectura y linaje
├── src/fintech_pipeline/         # Paquete Python (config, extract, load, main CLI)
├── tests/                        # Tests unitarios con pytest
├── scripts/                      # Utilidades de verificación en Redshift
├── Dockerfile                    # Airflow 3.4 + dependencias Python + dbt_venv aislado
├── docker-compose.yaml           # Stack completo: Postgres (metadatos) + Airflow 3
├── .env.example                  # Plantilla de variables de entorno (sin credenciales)
└── pyproject.toml                # Dependencias y empaquetado con uv
```

## Requisitos previos

* Docker Desktop (mínimo 4 GB de RAM asignados)
* Python 3.12+ y [uv](https://docs.astral.sh/uv/) (para tests locales y CLI)
* Acceso a un clúster de Amazon Redshift

## Cómo ejecutar el proyecto

```bash
# 1. Configurar credenciales locales (NUNCA subir .env al repositorio)
cp .env.example .env
# Completar REDSHIFT_HOST, REDSHIFT_PORT, REDSHIFT_DB, REDSHIFT_SCHEMA, REDSHIFT_USER y REDSHIFT_PASSWORD
# Nota: si la contraseña contiene '$', envolverla entre comillas simples ('...') para Docker Compose.

# 2. Construir imagen (Airflow 3 + dbt) y levantar el stack
docker compose up -d --build

# 3. Verificar contenedores saludables
docker compose ps
```

1. Abrir **http://localhost:8080** y activar **ambos DAGs**: `ingesta_bronze_fintech` y `modelado_dbt_fintech`.
2. Disparar una corrida o *backfill* en `ingesta_bronze_fintech`: al aprobar la validación de Bronze, emitirá el Asset `fintech://redshift/bronze_ready` y disparará automáticamente `modelado_dbt_fintech`.

```bash
# Carga histórica rápida por CLI (en bloques de 30 días por límite de 1.000 velas de Binance)
uv sync
uv run fintech-pipeline --start-date 2026-10-01 --end-date 2026-11-01

# Comandos útiles de dbt y linaje interactivo (http://localhost:8081)
docker compose exec airflow-scheduler bash -c "cd /opt/airflow/dbt && /opt/airflow/dbt_venv/bin/dbt debug --profiles-dir /opt/airflow/dbt"
docker compose exec airflow-scheduler bash -c "cd /opt/airflow/dbt && /opt/airflow/dbt_venv/bin/dbt build --profiles-dir /opt/airflow/dbt"
docker compose exec airflow-scheduler bash -c "cd /opt/airflow/dbt && /opt/airflow/dbt_venv/bin/dbt docs generate --profiles-dir /opt/airflow/dbt"
uv run python -m http.server 8081 --directory dbt/target

# Apagar el entorno Docker
docker compose down
```

## Tests y calidad de código

```bash
uv run ruff check .
uv run pytest -v
```
