with fuente as (
    select * from {{ source('bronze', 'raw_argentinadatos_plazo_fijo') }}
),

ultimo_por_banco as (
    select
        trim(entidad) as entidad,
        fecha_snapshot,
        tna_clientes,
        tna_no_clientes,
        enlace,
        logo,
        fecha_ingesta_utc,
        row_number() over (
            partition by trim(entidad)
            order by fecha_snapshot desc, fecha_ingesta_utc desc
        ) as rn
    from fuente
    where entidad is not null
      and trim(entidad) <> ''
      and (tna_clientes is not null or tna_no_clientes is not null)
)

select
    entidad,
    fecha_snapshot,
    tna_clientes,
    tna_no_clientes,
    enlace,
    logo,
    fecha_ingesta_utc
from ultimo_por_banco
where rn = 1