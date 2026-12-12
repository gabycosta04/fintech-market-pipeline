# Decisiones de Arquitectura y Especificación Técnica

Este documento detalla los parámetros de extracción de las APIs, la estructura de cada capa del Data Warehouse y las decisiones de diseño adoptadas en **Fintech Market Pipeline**.

---

## 1. Especificación y parámetros de las APIs

| Fuente | Endpoint (`GET`) | Parámetros utilizados | Granularidad y particularidades |
| :--- | :--- | :--- | :--- |
| **Binance Public API** | `https://api.binance.com/api/v3/klines` | `symbol` (`BTCUSDT`, `ETHUSDT`, `SOLUSDT`, `USDTARS`), `interval="1h"`, `startTime` (epoch ms inclusivo), `endTime` (epoch ms exclusivo `-1 ms`), `limit=1000` | Velas OHLCV horarias (24 registros/día por par). Límite de 1.000 velas por request (~41 días por bloque). Opera 24/7 sin autenticación. |
| **Frankfurter API v2** | `https://api.frankfurter.dev/v2/rates` | `base="USD"`, `quotes="ARS,EUR,BRL,GBP,JPY,CHF"`, `from` (`YYYY-MM-DD`), `to` (`YYYY-MM-DD`, inclusivo) | Cotizaciones diarias oficiales de bancos centrales. Solo publica días hábiles; en fines de semana devuelve `[]`, manejado como Parquet vacío con esquema válido. |
| **ArgentinaDatos API** | `https://api.argentinadatos.com/v1/finanzas/tasas/plazoFijo` | Sin parámetros | Devuelve únicamente el snapshot vigente (`entidad`, `tnaClientes`, `tnaNoClientes`, `enlace`, `logo`). No expone histórico por fecha; se etiqueta con `fecha_snapshot` en la ingesta. |

---

## 2. Capas del Data Warehouse y materializaciones

| Capa | Objetos en Redshift | Materialización | Responsabilidad y transformaciones |
| :--- | :--- | :---: | :--- |
| **Bronze (Raw)** | `raw_binance_velas`, `raw_frankfurter_divisas`, `raw_argentinadatos_plazo_fijo` | `table` (Python) | Dato crudo con parsing estructural mínimo y metadato `fecha_ingesta_utc`. Preserva nulos parciales; `SORTKEY` en la columna temporal. |
| **Seeds** | `catalogo_activos` | `table` (`dbt seed`) | Catálogo maestro versionado en Git (10 activos) con `codigo_activo`, `nombre_activo`, `tipo_activo`, `moneda_base` y `moneda_cotizada`. |
| **Staging (Silver 1)** | `stg_binance_velas`, `stg_frankfurter_divisas`, `stg_argentinadatos_plazo_fijo_ultimo` | `view` | Relación 1 a 1 con `source('bronze', ...)`: normalización de texto, filtrado de precios/tasas `<= 0`, deduplicación con `ROW_NUMBER()` y métricas horarias (`variacion_precio_pct`, `rango_intradiario_pct`). |
| **Snapshots (SCD2)** | `snap_bancos_tasas` | `table` (`dbt snapshot`) | Historial de cambios de tasas bancarias (`strategy='check'` sobre `tna_clientes` y `tna_no_clientes`) con columnas `dbt_valid_from` y `dbt_valid_to`. |
| **Intermediate (Silver 2)** | `int_cripto_diario`, `int_fiat_diario` | `ephemeral` | Agregación diaria de velas cripto (apertura, cierre, máx, mín, volumen) y pivoteo de divisas fiat (`EUR`, `BRL`, `ARS`). Se inyectan como CTEs sin crear objetos físicos. |
| **Marts Core (Estrella)** | `dim_fecha`, `dim_activos`, `dim_bancos_tasas_scd2`, `fct_velas_cripto`, `fct_tipos_cambio_fiat` | `table` | Esquema Estrella con claves subrogadas (`MD5` / `YYYYMMDD`). `fct_velas_cripto` conserva grano horario; `fct_tipos_cambio_fiat` grano diario; `dim_bancos_tasas_scd2` expone `vigente_desde`, `vigente_hasta` y `es_vigente`. |
| **Marts Negocio (Gold)** | `vw_mart_resumen_diario_cripto_multimoneda`, `vw_mart_carry_trade_plazo_fijo_vs_dolar_cripto`, `vw_mart_ranking_bancos_vigentes`, `vw_mart_monitor_volatilidad_horaria` | `view` | Vistas analíticas listas para BI: valuación multimoneda + brecha cambiaria, carry trade mensual prorrateado con cruce histórico SCD2, ranking bancario con variación contra tasa previa y patrones de volatilidad/liquidez horaria. |

---

## 3. Decisiones clave de arquitectura

### 1. Arquitectura ELT pura en lugar de ETL
Python se limita a extraer con *exponential backoff*, escribir Parquet en staging y cargar en crudo e idempotente a Bronze (`raw_*`). Toda la limpieza, deduplicación, historial SCD Tipo 2 y reglas de negocio viven versionadas en SQL dentro de `dbt` sobre Amazon Redshift. Si cambia una regla analítica, se reprocesa todo en el Warehouse sin volver a consultar las APIs externas.

### 2. Desacople en dos DAGs mediante Airflow 3 Assets
La orquestación se separa en `ingesta_bronze_fintech` (`@daily`) y `modelado_dbt_fintech` (`schedule=[Asset("redshift://fintech/bronze_ready")]`):
* **Control de calidad previo:** si `validar_calidad_bronze` detecta 0 filas o precios inválidos en Bronze, el DAG 1 falla, **no emite el Asset** y evita propagar datos corruptos hacia Silver/Gold.
* **Reprocesamiento independiente:** permite volver a correr solo `dbt` ante cambios en vistas o tests sin re-ejecutar las extracciones HTTP.

### 3. Staging en volumen local Parquet en lugar de MinIO / S3
Los archivos intermedios `.parquet` se persisten en un volumen local montado en Docker (`./data:/opt/airflow/data`) en lugar de levantar un servicio adicional como MinIO:
* Mantiene el stack liviano y reproducible en equipos locales (4 GB de RAM) sin contenedores ni credenciales extra.
* Desacopla extracción de carga mediante **XCom liviano** (solo se intercambian rutas y fechas, nunca DataFrames).
* **Camino a producción:** migrar a Amazon S3 o MinIO requiere únicamente reemplazar la ruta local por un prefijo `s3://` usando `s3fs`/`boto3`, sin alterar el resto del diseño.

### 4. Idempotencia e incrementalidad
El DAG opera estrictamente sobre las fechas lógicas de Airflow (`data_interval_start` / `data_interval_end`, nunca `date.today()`). Cada carga ejecuta `DELETE` de la ventana o snapshot + `INSERT` masivo dentro de una única transacción en Redshift, garantizando **0 duplicados** ante reintentos o backfills.

### 5. Historial de tasas bancarias (SCD Tipo 2) y cruce temporal
La API de ArgentinaDatos solo publica las tasas vigentes del día. Mediante `dbt snapshot` (`snap_bancos_tasas`) se preserva el historial real de cada cambio de tasa. En `vw_mart_carry_trade_plazo_fijo_vs_dolar_cripto`:
* La TNA se prorratea a los días exactos medidos de cada mes (`TNA * dias_medidos / 365`) para compararla en igualdad de período contra la variación del `USDTARS`.
* Se ejecuta un *point-in-time join* contra `dim_bancos_tasas_scd2` (`fecha_fin_mes` dentro de `[vigente_desde, vigente_hasta)`), con *fallback* explícito a la tasa vigente para meses previos al primer snapshot, transparentado en la columna `origen_tasa` (`historica_scd2` vs. `benchmark_vigente`).

### 6. Catálogo de activos como `dbt seed`
Para 10 activos fijos (`BTCUSDT`, `ETHUSDT`, `SOLUSDT`, `USDTARS` y 6 monedas fiat), un CSV versionado en Git (`dbt/seeds/catalogo_activos.csv`) brinda trazabilidad por Pull Request y cero dependencia de una cuarta API. Una API de catálogo solo se justificaría ante cientos o miles de activos dinámicos.

### 7. Aislamiento de `dbt` en Docker y esquema único por prefijos
* **`dbt_venv` aislado:** `dbt-core` y `dbt-redshift` se instalan en `/opt/airflow/dbt_venv` dentro del `Dockerfile` para evitar conflictos de dependencias con Airflow 3.4.
* **Esquema único en Redshift:** dado el uso de un clúster compartido con esquema asignado (`REDSHIFT_SCHEMA`), las capas se organizan por prefijos claros (`raw_`, `stg_`, `snap_`, `dim_`, `fct_`, `vw_mart_`) y los modelos `intermediate` se materializan como `ephemeral` para mantener el esquema limpio.

---

## 4. Calidad de datos y CI/CD

* **Calidad de código (GitHub Actions):** en cada Pull Request y push a `main` se ejecutan `ruff check .` (linting), `pytest -v` (tests unitarios de parsing estructural y casos borde como fines de semana vacíos) y `uv build`.
* **Calidad de datos en Bronze (Airflow):** `validar_calidad_bronze` verifica completitud y sanidad básica en las 3 tablas `raw_*` antes de habilitar el modelado.
* **Calidad de datos en Silver/Gold (`dbt test`):** cobertura sobre completitud (`not_null`), unicidad (`unique`), validez (`accepted_values` + test singular `assert_precios_y_tasas_positivos.sql`) e integridad referencial (`relationships` entre hechos y dimensiones).