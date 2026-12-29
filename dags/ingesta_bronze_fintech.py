"""DAG 1: Ingesta ELT diaria en paralelo hacia Redshift Bronze + checks de calidad para realizar validaciones en capa bronce antes de pasar al modelado DBT"""

from datetime import datetime, timedelta
from pathlib import Path

import pandas as pd
import psycopg2
from airflow.sdk import Asset, dag, task
from airflow.timetables.interval import CronDataIntervalTimetable

from fintech_pipeline.config import DEFAULT_SYMBOLS, get_redshift_config
from fintech_pipeline.extract import (
    extract_argentinadatos_to_staging,
    extract_binance_to_staging,
    extract_frankfurter_to_staging,
)
from fintech_pipeline.load import (
    TABLA_ARGENTINADATOS,
    TABLA_BINANCE,
    TABLA_FRANKFURTER,
    load_argentinadatos_bronze,
    load_binance_bronze,
    load_frankfurter_bronze,
)

STAGING_DIR = Path("/opt/airflow/data/staging")
BRONZE_READY_ASSET = Asset("fintech://redshift/bronze_ready")


def _resolve_window(
    data_interval_start: datetime,
    data_interval_end: datetime,
) -> tuple[str, str]:
    """Devuelve la ventana [start_date, end_date) en formato YYYY-MM-DD."""
    start_str = data_interval_start.strftime("%Y-%m-%d")
    end_str = data_interval_end.strftime("%Y-%m-%d")
    if start_str >= end_str:
        end_str = (data_interval_start + timedelta(days=1)).strftime("%Y-%m-%d")
    return start_str, end_str


@dag(
    dag_id="ingesta_bronze_fintech",
    description="Extrae 3 APIs financieras en paralelo, carga Redshift Bronze, valida calidad y dispara dbt.",
    schedule=CronDataIntervalTimetable("0 0 * * *", timezone="UTC"),
    start_date=datetime(2026, 12, 1),
    catchup=False,
    default_args={
        "owner": "data-engineering",
        "retries": 2,
        "retry_delay": timedelta(minutes=1),
    },
    tags=["fintech", "ingesta", "bronze"],
)
def ingesta_bronze_fintech() -> None:
    """Orquesta la carga desde la API a la capa Bronce y realiza una validación."""

    # --- Rama 1: Binance ---
    @task
    def extraer_binance(
        data_interval_start: datetime,
        data_interval_end: datetime,
    ) -> dict[str, str]:
        start_date, end_date = _resolve_window(data_interval_start, data_interval_end)
        path = extract_binance_to_staging(
            symbols=DEFAULT_SYMBOLS,
            start_date=start_date,
            end_date=end_date,
            output_dir=STAGING_DIR / "binance",
        )
        return {"path": str(path), "start_date": start_date, "end_date": end_date}

    @task
    def cargar_binance_bronze(meta: dict[str, str]) -> dict[str, object]:
        df = pd.read_parquet(meta["path"])
        rows = load_binance_bronze(
            df, get_redshift_config(), meta["start_date"], meta["end_date"]
        )
        return {
            "rows": rows,
            "start_date": meta["start_date"],
            "end_date": meta["end_date"],
        }

    # --- Rama 2: Frankfurter ---
    @task
    def extraer_frankfurter(
        data_interval_start: datetime,
        data_interval_end: datetime,
    ) -> dict[str, str]:
        start_date, end_date = _resolve_window(data_interval_start, data_interval_end)
        path = extract_frankfurter_to_staging(
            start_date=start_date,
            end_date=end_date,
            output_dir=STAGING_DIR / "frankfurter",
        )
        return {"path": str(path), "start_date": start_date, "end_date": end_date}

    @task
    def cargar_frankfurter_bronze(meta: dict[str, str]) -> int:
        df = pd.read_parquet(meta["path"])
        return load_frankfurter_bronze(
            df, get_redshift_config(), meta["start_date"], meta["end_date"]
        )

    # --- Rama 3: ArgentinaDatos ---
    @task
    def extraer_argentinadatos(data_interval_start: datetime) -> dict[str, str]:
        snapshot_date = data_interval_start.strftime("%Y-%m-%d")
        path = extract_argentinadatos_to_staging(
            snapshot_date=snapshot_date,
            output_dir=STAGING_DIR / "argentinadatos",
        )
        return {"path": str(path), "snapshot_date": snapshot_date}

    @task
    def cargar_argentinadatos_bronze(meta: dict[str, str]) -> int:
        df = pd.read_parquet(meta["path"])
        return load_argentinadatos_bronze(
            df, get_redshift_config(), meta["snapshot_date"]
        )

    # --- Tests de calidad en Bronze + emisión del Asset que dispara DAG 2 ---
    @task(outlets=[BRONZE_READY_ASSET])
    def validar_calidad_bronze(
        res_binance: dict[str, object],
        rows_frankfurter: int,
        rows_argentinadatos: int,
    ) -> dict[str, int]:
        """Valida completitud en las 3 tablas Bronze antes de disparar dbt."""
        cfg = get_redshift_config()
        start_date = str(res_binance["start_date"])
        end_date = str(res_binance["end_date"])
        # Calcular cuántas horas (velas) se esperan por par en la ventana [start_date, end_date)
        dias_ventana = (
            datetime.strptime(end_date, "%Y-%m-%d")
            - datetime.strptime(start_date, "%Y-%m-%d")
        ).days
        velas_esperadas_por_par = dias_ventana * 24

        with (
            psycopg2.connect(
                host=cfg.host,
                port=cfg.port,
                dbname=cfg.dbname,
                user=cfg.user,
                password=cfg.password,
            ) as conn,
            conn.cursor() as cur,
        ):
                # 1. Binance: verificar 24 velas/día por cada par configurado y ningún precio <= 0
                cur.execute(
                    f'SELECT par_cripto, COUNT(*), '
                    f'SUM(CASE WHEN precio_apertura <= 0 OR precio_cierre <= 0 THEN 1 ELSE 0 END) '
                    f'FROM "{cfg.schema}"."{TABLA_BINANCE}" '
                    f'WHERE fecha_apertura_utc >= %s AND fecha_apertura_utc < %s '
                    f'GROUP BY par_cripto;',
                    (start_date, end_date),
                )
                filas_binance = cur.fetchall()
                conteo_por_par = {par: cnt for par, cnt, _ in filas_binance}
                precios_invalidos = sum(bad or 0 for _, _, bad in filas_binance)

                if precios_invalidos > 0:
                    raise ValueError(
                        f"Bronze inválido: {precios_invalidos} filas con precios <= 0 en {TABLA_BINANCE}."
                    )

                faltantes = [
                    f"{par} ({conteo_por_par.get(par, 0)}/{velas_esperadas_por_par})"
                    for par in DEFAULT_SYMBOLS
                    if conteo_por_par.get(par, 0) < velas_esperadas_por_par
                ]
                if faltantes:
                    raise ValueError(
                        f"Bronze incompleto en {TABLA_BINANCE} para [{start_date}, {end_date}): "
                        f"pares con velas faltantes -> {', '.join(faltantes)}"
                    )

                binance_cnt = sum(conteo_por_par.values())

                # 2. Frankfurter: en fines de semana puede ser 0, pero nunca tipo_cambio <= 0
                cur.execute(
                    f'SELECT COUNT(*) FROM "{cfg.schema}"."{TABLA_FRANKFURTER}" '
                    f'WHERE fecha_cotizacion >= %s AND fecha_cotizacion < %s AND tipo_cambio <= 0;',
                    (start_date, end_date),
                )
                frank_bad = cur.fetchone()[0]
                if frank_bad > 0:
                    raise ValueError(f"Bronze inválido: {frank_bad} filas con tipo_cambio <= 0 en {TABLA_FRANKFURTER}.")

                # 3. ArgentinaDatos: debe haber al menos un banco en el snapshot del día
                cur.execute(
                    f'SELECT COUNT(*) FROM "{cfg.schema}"."{TABLA_ARGENTINADATOS}" '
                    f'WHERE fecha_snapshot = %s;',
                    (start_date,),
                )
                arg_cnt = cur.fetchone()[0]
                if arg_cnt == 0:
                    raise ValueError(f"Bronze inválido: 0 filas en {TABLA_ARGENTINADATOS} para {start_date}.")

        return {
            "binance_rows": int(binance_cnt),
            "frankfurter_rows": int(rows_frankfurter),
            "argentinadatos_rows": int(rows_argentinadatos),
        }

    # Grafo: 3 ramas en paralelo -> validación Bronze -> emite Asset
    carga_binance = cargar_binance_bronze(extraer_binance())
    carga_frankfurter = cargar_frankfurter_bronze(extraer_frankfurter())
    carga_argentinadatos = cargar_argentinadatos_bronze(extraer_argentinadatos())

    validar_calidad_bronze(carga_binance, carga_frankfurter, carga_argentinadatos)


ingesta_bronze_fintech()