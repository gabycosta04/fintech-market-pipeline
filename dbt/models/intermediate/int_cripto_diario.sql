with velas_ordenadas as (
    select
        fecha_utc,
        par_cripto,
        precio_apertura,
        precio_maximo,
        precio_minimo,
        precio_cierre,
        volumen_cotizado,
        row_number() over (partition by fecha_utc, par_cripto order by fecha_apertura_utc asc) as rn_primera,
        row_number() over (partition by fecha_utc, par_cripto order by fecha_apertura_utc desc) as rn_ultima
    from {{ ref('stg_binance_velas') }}
)

select
    fecha_utc,
    par_cripto,
    max(case when rn_primera = 1 then precio_apertura end) as apertura_dia,
    max(precio_maximo) as maximo_dia,
    min(precio_minimo) as minimo_dia,
    max(case when rn_ultima = 1 then precio_cierre end) as cierre_dia,
    sum(volumen_cotizado) as volumen_diario_cotizado
from velas_ordenadas
group by fecha_utc, par_cripto