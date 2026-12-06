import psycopg2

from fintech_pipeline.config import get_redshift_config

config = get_redshift_config()
table = f'"{config.schema}"."raw_binance_klines"'

with psycopg2.connect(
    host=config.host,
    port=config.port,
    dbname=config.dbname,
    user=config.user,
    password=config.password,
) as conn:
    with conn.cursor() as cur:
        # 1. Total de filas
        cur.execute(f"SELECT COUNT(*) FROM {table};")
        print(f"Total de filas: {cur.fetchone()[0]}")

        # 2. Filas y rango de fechas por símbolo
        cur.execute(f"""
            SELECT symbol, COUNT(*), MIN(open_time_utc), MAX(open_time_utc)
            FROM {table}
            GROUP BY symbol
            ORDER BY symbol;
        """)
        print("\nResumen por símbolo:")
        for row in cur.fetchall():
            print(f"  {row[0]}: {row[1]} filas ({row[2]} -> {row[3]})")

        # 3. Chequeo de unicidad (duplicados por clave de negocio)
        cur.execute(f"""
            SELECT symbol, open_time_utc, COUNT(*)
            FROM {table}
            GROUP BY symbol, open_time_utc
            HAVING COUNT(*) > 1;
        """)
        duplicados = cur.fetchall()
        print(f"\nDuplicados encontrados: {len(duplicados)}")

        # 4. Muestra de 5 registros
        cur.execute(f"""
            SELECT symbol, open_time_utc, open_price, close_price, price_change_pct
            FROM {table}
            ORDER BY open_time_utc DESC
            LIMIT 5;
        """)
        print("\nÚltimas 5 filas:")
        for row in cur.fetchall():
            print(f"  {row}")