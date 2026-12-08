# Fintech Market Pipeline

Data Application end-to-end bajo arquitectura **ELT** para la ingesta, modelado dimensional y exposición analítica de datos financieros multi-fuente (mercado cripto, divisas fiat internacionales y tasas de plazos fijos bancarios) sobre **Amazon Redshift**, orquestada con **Apache Airflow 3.4**, **dbt Core** y **Docker Compose**.

> **Video de demostración:** _(agregar enlace no listado de YouTube / Drive / Loom)_

## Arquitectura end-to-end

```text
[Binance API] ────────┐
[Frankfurter API v2] ─┼──► [Extract: Python] ──► Staging Parquet (data/staging/)
[ArgentinaDatos API] ─┘            │ (XCom liviano: ruta Parquet + fechas)
                                   ▼
                      [Load: Python] ──► Amazon Redshift — Capa Bronze (raw_*)
                                              │ (DELETE ventana + INSERT transaccional)
                                              ▼
                                    [Modelado: dbt-redshift]
                     ┌────────────────────────┼────────────────────────┐
                     ▼                        ▼                        ▼
              Staging (view)         Snapshot (SCD Tipo 2)      Seeds (CSV)
                 stg_*                 snap_bancos_tasas      catalogo_activos
                     │                        │                        │
                     ▼                        │                        │
           Intermediate (ephemeral)           │                        │
             int_cripto_diario                │                        │
             int_fiat_diario                  │                        │
                     └────────────┬───────────┴────────────────────────┘
                                  ▼
                   Marts Core — Esquema Estrella (table)
         dim_fecha · dim_activos · dim_bancos_tasas_scd2 · fct_velas_cripto · fct_tipos_cambio_fiat
                                  │
                                  ▼
                   Marts Negocio — Consumo Final (view)
    vw_mart_resumen_diario_cripto_multimoneda · vw_mart_carry_trade_plazo_fijo_vs_dolar_cripto
          vw_mart_ranking_bancos_vigentes · vw_mart_monitor_volatilidad_horaria
```

![Linaje de datos desde GraphQL de DBT](docs/images/Linaje%20DBT.png)

![Grafo del DAG en Airflow](docs/images/Arquitectura%20de%20Data%20Pipeline.png)



* **Orquestación:** DAG `elt_mercado_fintech` en Apache Airflow 3.4 (`LocalExecutor`). Ejecuta la extracción y carga Bronze de las 3 APIs **en paralelo** y luego dispara `dbt build` (`seed` + `run` + `snapshot` + `test`).
* **Calidad y CI/CD:** Tests unitarios en Python (`pytest`), linting (`ruff`) y empaquetado (`uv build`) en GitHub Actions; tests de calidad de datos en Redshift mediante `dbt test` (tests genéricos + test singular de negocio).

## Evidencia de ejecución y linaje

### Orquestación en Airflow 3 (`elt_mercado_fintech`)
![Grafo del DAG elt_mercado_fintech en Airflow 3](docs/images/airflow_dag_graph.png)

### Linaje de datos en `dbt docs`
![Grafo de linaje de dbt desde Bronze hasta Data Marts](docs/images/dbt_lineage_graph.png)

### Resultados analíticos en Amazon Redshift (DBeaver)
![Consulta de vistas finales en DBeaver sobre Redshift](docs/images/dbeaver_marts.png)

## Fuentes de datos (Capa Bronze)

| Fuente | Endpoint | Frecuencia | Tabla Bronze (`raw_*`) | Datos principales |
| :--- | :--- | :--- | :--- | :--- |
| **Binance Public API** | `/api/v3/klines` | Horaria (histórico por rango) | `raw_binance_velas` | Velas OHLCV horarias para `BTCUSDT`, `ETHUSDT`, `SOLUSDT` y `USDTARS`. |
| **Frankfurter API v2** | `/v2/rates` | Diaria (días hábiles) | `raw_frankfurter_divisas` | Tipos de cambio oficiales de referencia (`USD` contra `ARS`, `EUR`, `BRL`, `GBP`, `JPY`, `CHF`). |
| **ArgentinaDatos API** | `/v1/finanzas/tasas/plazoFijo` | Snapshot diario | `raw_argentinadatos_plazo_fijo` | Tasas nominales anuales (`tna_clientes`, `tna_no_clientes`) por entidad bancaria. |

## Modelo dimensional y vistas de negocio (`dbt`)

### Capas y materializaciones
* **Staging (`stg_*`, `view`):** Limpieza 1 a 1 sobre cada fuente cruda (`source()`), casteo, filtrado de registros inválidos, deduplicación por clave de negocio y métricas horarias básicas (`variacion_precio_pct`, `rango_intradiario_pct`).
* **Intermediate (`int_*`, `ephemeral`):** Consolidación diaria de velas cripto (`int_cripto_diario`) y pivoteo de divisas fiat (`int_fiat_diario`). Se inyectan como CTEs sin materializar tablas intermedias innecesarias en Redshift.
* **Marts Core (`dim_*` y `fct_*`, `table`):** Esquema Estrella con granularidad definida y dimensión histórica **SCD Tipo 2** (`dim_bancos_tasas_scd2` alimentada desde `snap_bancos_tasas`) que registra cada cambio de tasa bancaria con `vigente_desde`, `vigente_hasta` y `es_vigente`.
* **Marts Negocio (`vw_mart_*`, `view`):**
  * `vw_mart_resumen_diario_cripto_multimoneda`: Valuación diaria de `BTC`, `ETH` y `SOL` en USD, EUR, BRL y ARS, incluyendo variación diaria, volatilidad y **brecha cambiaria** entre el dólar cripto (`USDTARS`) y el dólar oficial (`USD/ARS`).
  * `vw_mart_carry_trade_plazo_fijo_vs_dolar_cripto`: Compara el rendimiento mensual estimado de plazos fijos vigentes por banco frente a la variación del dólar cripto en el período cargado.
  * `vw_mart_ranking_bancos_vigentes`: Ranking actualizado de tasas bancarias comparando la tasa vigente contra la versión histórica anterior de cada entidad (explotando la SCD Tipo 2).
  * `vw_mart_monitor_volatilidad_horaria`: Volumen promedio y volatilidad por activo, hora UTC y tipo de día (hábil vs. fin de semana).

## Decisiones de diseño

* **Enfoque ELT puro:** Python realiza extracción tolerante a fallos (*exponential backoff*), staging en Parquet y carga cruda idempotente en Bronze. Toda la limpieza, reglas de negocio, historial SCD2 y modelado se centralizan en `dbt` sobre Amazon Redshift.
* **Idempotencia e incrementalidad:** El DAG utiliza las fechas lógicas de Airflow (`data_interval_start` / `data_interval_end`, nunca `date.today()`). Cada carga elimina la ventana o snapshot previo e inserta los nuevos registros dentro de una misma transacción.
* **Aislamiento de `dbt` en Docker:** `dbt-core` y `dbt-redshift` se instalan en `/opt/airflow/dbt_venv` dentro de la imagen Docker para evitar conflictos de dependencias con Airflow 3.4.
* **Esquema único organizado por prefijos:** Dado el uso de un clúster compartido de Amazon Redshift con esquema asignado, las capas se separan mediante prefijos claros (`raw_`, `stg_`, `snap_`, `dim_`, `fct_`, `vw_mart_`) dentro de `REDSHIFT_SCHEMA`.
* **XCom liviano y manejo de fines de semana:** Las tareas de Airflow intercambian solo rutas de archivos Parquet y fechas; Frankfurter maneja respuestas vacías de días no hábiles sin interrumpir el flujo.

## Estructura del proyecto

```text
fintech-market-pipeline/
├── .github/workflows/ci.yml   # CI/CD en GitHub Actions (ruff, pytest y uv build)
├── dags/
│   └── elt_mercado_fintech.py # DAG diario ELT multi-fuente en paralelo + dbt build
├── dbt/
│   ├── dbt_project.yml        # Configuración de capas y materializaciones
│   ├── profiles.yml           # Conexión a Redshift vía env_var() (sin secretos)
│   ├── seeds/                 # catalogo_activos.csv
│   ├── snapshots/             # snap_bancos_tasas.sql (SCD Tipo 2)
│   ├── models/
│   │   ├── staging/           # _sources.yml y vistas stg_*
│   │   ├── intermediate/      # Modelos efímeros int_*
│   │   └── marts/
│   │       ├── core/          # Esquema Estrella (dim_*, fct_*) y _core.yml
│   │       └── negocio/       # Vistas finales vw_mart_*
│   └── tests/                 # Test singular assert_precios_y_tasas_positivos.sql
├── docs/
│   └── images/                # Capturas de Airflow, linaje de dbt y Redshift
├── src/fintech_pipeline/
│   ├── config.py              # Constantes de las 3 APIs y lectura de .env
│   ├── extract.py             # Extracción con exponential backoff y staging Parquet
│   ├── load.py                # Carga idempotente hacia Amazon Redshift (Bronze)
│   └── main.py                # Punto de entrada CLI para ejecución local
├── tests/
│   └── test_extract.py        # Tests unitarios de parsing estructural con pytest
├── scripts/
│   └── check_redshift.py      # Validación de conteos en Redshift
├── Dockerfile                 # Airflow 3.4 + dependencias Python + dbt_venv aislado
├── docker-compose.yaml        # Stack completo: Postgres (metadatos) + Airflow 3
├── .env.example               # Plantilla de variables de entorno (sin credenciales)
└── pyproject.toml             # Dependencias, empaquetado con uv y configuración de pytest
```

## Requisitos previos

* Docker Desktop (con al menos 4 GB de RAM asignados)
* Python 3.12+ y [uv](https://docs.astral.sh/uv/) (para tests locales y CLI)
* Acceso a un clúster de Amazon Redshift

## Cómo ejecutar el proyecto

```bash
# 1. Configurar credenciales locales (NUNCA subir .env al repositorio)
cp .env.example .env
# Completar REDSHIFT_HOST, REDSHIFT_PORT, REDSHIFT_DB, REDSHIFT_SCHEMA, REDSHIFT_USER y REDSHIFT_PASSWORD
# Nota: si la contraseña contiene '$', envolverla entre comillas simples ('...') para Docker Compose.

# 2. Construir imagen (Airflow 3 + dbt) y levantar el entorno
docker compose up -d --build

# 3. Verificar contenedores saludables
docker compose ps
```

Abrir **http://localhost:8080**, activar el DAG `elt_mercado_fintech` y ejecutar una corrida o un *backfill* (por ejemplo, del `2026-12-01` al `2026-12-05`).

```bash
# Comandos útiles de dbt dentro del contenedor
docker compose exec airflow-scheduler bash -c "cd /opt/airflow/dbt && /opt/airflow/dbt_venv/bin/dbt debug --profiles-dir /opt/airflow/dbt"
docker compose exec airflow-scheduler bash -c "cd /opt/airflow/dbt && /opt/airflow/dbt_venv/bin/dbt build --profiles-dir /opt/airflow/dbt"

# Generar y visualizar el catálogo y grafo de linaje en http://localhost:8081
docker compose exec airflow-scheduler bash -c "cd /opt/airflow/dbt && /opt/airflow/dbt_venv/bin/dbt docs generate --profiles-dir /opt/airflow/dbt"
uv run python -m http.server 8081 --directory dbt/target

# Apagar el entorno Docker al terminar
docker compose down
```

## Tests y calidad de código

```bash
uv sync
uv run ruff check .
uv run pytest -v
```