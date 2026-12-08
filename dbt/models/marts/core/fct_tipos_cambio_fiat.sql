select
    md5(f.moneda_base || '|' || f.moneda_destino || '|' || to_char(f.fecha_cotizacion, 'YYYY-MM-DD')) as tipo_cambio_key,
    a.activo_key,
    cast(to_char(f.fecha_cotizacion, 'YYYYMMDD') as integer) as fecha_key,
    f.fecha_cotizacion,
    f.moneda_base,
    f.moneda_destino,
    f.tipo_cambio,
    f.fecha_ingesta_utc
from {{ ref('stg_frankfurter_divisas') }} f
left join {{ ref('dim_activos') }} a
    on f.moneda_destino = a.codigo_activo