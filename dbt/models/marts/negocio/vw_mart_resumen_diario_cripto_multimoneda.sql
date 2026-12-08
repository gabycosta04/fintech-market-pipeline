/*
Cruza Binance + Frankfurter: precio diario de BTC/ETH/SOL en USD, EUR, BRL y ARS + brecha cambiaria diaria
*/

with cripto_usd as (
    select * from {{ ref('int_cripto_diario') }}
    where par_cripto <> 'USDTARS'
),

dolar_cripto as (
    select
        fecha_utc,
        cierre_dia as usdt_ars_cierre
    from {{ ref('int_cripto_diario') }}
    where par_cripto = 'USDTARS'
)

select
    c.fecha_utc as fecha,
    c.par_cripto,
    a.nombre_activo,
    c.apertura_dia as apertura_usd,
    c.cierre_dia as cierre_usd,
    ((c.cierre_dia - c.apertura_dia) / nullif(c.apertura_dia, 0)) * 100.0 as variacion_diaria_pct,
    ((c.maximo_dia - c.minimo_dia) / nullif(c.apertura_dia, 0)) * 100.0 as volatilidad_diaria_pct,
    c.volumen_diario_cotizado as volumen_diario_usd,
    c.cierre_dia * f.usd_a_eur as cierre_eur,
    c.cierre_dia * f.usd_a_brl as cierre_brl,
    c.cierre_dia * d.usdt_ars_cierre as cierre_ars_cripto,
    d.usdt_ars_cierre as dolar_cripto_ars,
    f.usd_a_ars_oficial as dolar_oficial_ars,
    ((d.usdt_ars_cierre - f.usd_a_ars_oficial) / nullif(f.usd_a_ars_oficial, 0)) * 100.0 as brecha_cambiaria_pct
from cripto_usd c
left join {{ ref('dim_activos') }} a
    on c.par_cripto = a.codigo_activo
left join dolar_cripto d
    on c.fecha_utc = d.fecha_utc
left join {{ ref('int_fiat_diario') }} f
    on c.fecha_utc = f.fecha_cotizacion