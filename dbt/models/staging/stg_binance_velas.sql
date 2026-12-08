with fuente as (
    select * from {{ source('bronze', 'raw_binance_velas') }}
),

deduplicado as (
    select
        upper(trim(par_cripto)) as par_cripto,
        fecha_apertura_utc,
        fecha_cierre_utc,
        cast(fecha_apertura_utc as date) as fecha_utc,
        cast(extract(hour from fecha_apertura_utc) as integer) as hora_utc,
        precio_apertura,
        precio_maximo,
        precio_minimo,
        precio_cierre,
        volumen_base,
        volumen_cotizado,
        cantidad_operaciones,
        ((precio_cierre - precio_apertura) / nullif(precio_apertura, 0)) * 100.0 as variacion_precio_pct,
        ((precio_maximo - precio_minimo) / nullif(precio_apertura, 0)) * 100.0 as rango_intradiario_pct,
        fecha_ingesta_utc,
        row_number() over (
            partition by upper(trim(par_cripto)), fecha_apertura_utc
            order by fecha_ingesta_utc desc
        ) as rn
    from fuente
    where par_cripto is not null
      and fecha_apertura_utc is not null
      and precio_apertura > 0
      and precio_cierre > 0
)

select
    par_cripto,
    fecha_apertura_utc,
    fecha_cierre_utc,
    fecha_utc,
    hora_utc,
    precio_apertura,
    precio_maximo,
    precio_minimo,
    precio_cierre,
    volumen_base,
    volumen_cotizado,
    cantidad_operaciones,
    variacion_precio_pct,
    rango_intradiario_pct,
    fecha_ingesta_utc
from deduplicado
where rn = 1