/*
Explota la tabla (de tipo SCD Tipo 2) para mostrar el ranking actual y la variación contra la tasa histórica anterior de cada banco
*/

with historial_ordenado as (
    select
        entidad,
        tna_clientes,
        tna_no_clientes,
        vigente_desde,
        vigente_hasta,
        es_vigente,
        lag(tna_clientes) over (partition by entidad order by vigente_desde asc) as tna_clientes_anterior,
        count(*) over (partition by entidad) as total_versiones_historicas
    from {{ ref('dim_bancos_tasas_scd2') }}
)

select
    row_number() over (order by coalesce(tna_clientes, 0) desc, entidad asc) as posicion_ranking,
    entidad,
    tna_clientes * 100.0 as tna_clientes_pct,
    tna_no_clientes * 100.0 as tna_no_clientes_pct,
    tna_clientes_anterior * 100.0 as tna_clientes_anterior_pct,
    (tna_clientes - tna_clientes_anterior) * 100.0 as variacion_puntos_pct,
    vigente_desde,
    total_versiones_historicas
from historial_ordenado
where es_vigente = true