select
    md5(v.par_cripto || '|' || to_char(v.fecha_apertura_utc, 'YYYY-MM-DD HH24:MI:SS')) as vela_key,
    a.activo_key,
    cast(to_char(v.fecha_utc, 'YYYYMMDD') as integer) as fecha_key,
    v.par_cripto,
    v.fecha_apertura_utc,
    v.fecha_cierre_utc,
    v.fecha_utc,
    v.hora_utc,
    v.precio_apertura,
    v.precio_maximo,
    v.precio_minimo,
    v.precio_cierre,
    v.volumen_base,
    v.volumen_cotizado,
    v.cantidad_operaciones,
    v.variacion_precio_pct,
    v.rango_intradiario_pct,
    v.fecha_ingesta_utc
from {{ ref('stg_binance_velas') }} v
left join {{ ref('dim_activos') }} a
    on v.par_cripto = a.codigo_activo