-- Valida precios/tasas positivos, coherencia OHLC y coherencia temporal en hechos y tasas
select 'fct_velas_cripto' as tabla, vela_key as clave
from {{ ref('fct_velas_cripto') }}
where precio_apertura <= 0
   or precio_cierre <= 0
   or precio_maximo < precio_minimo
   or volumen_cotizado < 0
   or fecha_cierre_utc < fecha_apertura_utc

union all

select 'fct_tipos_cambio_fiat' as tabla, tipo_cambio_key as clave
from {{ ref('fct_tipos_cambio_fiat') }}
where tipo_cambio <= 0

union all

select 'dim_bancos_tasas_scd2' as tabla, banco_tasa_key as clave
from {{ ref('dim_bancos_tasas_scd2') }}
where tna_clientes < 0
   or tna_no_clientes < 0  --validando me paso que hay casos que una tasa puede tener valor y otra en 0, por eso agrego esta logica
   or (coalesce(tna_clientes, 0) <= 0 and coalesce(tna_no_clientes, 0) <= 0)