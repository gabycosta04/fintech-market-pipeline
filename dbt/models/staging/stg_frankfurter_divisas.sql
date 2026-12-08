with fuente as (
    select * from {{ source('bronze', 'raw_frankfurter_divisas') }}
),

deduplicado as (
    select
        fecha_cotizacion,
        upper(trim(moneda_base)) as moneda_base,
        upper(trim(moneda_destino)) as moneda_destino,
        tipo_cambio,
        fecha_ingesta_utc,
        row_number() over (
            partition by fecha_cotizacion, upper(trim(moneda_base)), upper(trim(moneda_destino))
            order by fecha_ingesta_utc desc
        ) as rn
    from fuente
    where fecha_cotizacion is not null
      and moneda_base is not null
      and moneda_destino is not null
      and tipo_cambio > 0
)

select
    fecha_cotizacion,
    moneda_base,
    moneda_destino,
    tipo_cambio,
    fecha_ingesta_utc
from deduplicado
where rn = 1