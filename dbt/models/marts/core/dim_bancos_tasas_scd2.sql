select
    dbt_scd_id as banco_tasa_key,
    entidad,
    tna_clientes,
    tna_no_clientes,
    enlace,
    logo,
    dbt_valid_from as vigente_desde,
    dbt_valid_to as vigente_hasta,
    case when dbt_valid_to is null then true else false end as es_vigente
from {{ ref('snap_bancos_tasas') }}