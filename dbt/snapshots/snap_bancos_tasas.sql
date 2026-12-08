{% snapshot snap_bancos_tasas %}

{{
    config(
      target_schema=target.schema,
      unique_key='entidad',
      strategy='check',
      check_cols=['tna_clientes', 'tna_no_clientes'],
      invalidate_hard_deletes=True
    )
}}

/*
Cada vez que un banco cambia su tasa, dbt cierra la versión anterior completando dbt_valid_to 
y abre una nueva fila con dbt_valid_to IS NULL
*/
select
    entidad,
    fecha_snapshot,
    tna_clientes,
    tna_no_clientes,
    enlace,
    logo,
    fecha_ingesta_utc
from {{ ref('stg_argentinadatos_plazo_fijo_ultimo') }}

{% endsnapshot %}