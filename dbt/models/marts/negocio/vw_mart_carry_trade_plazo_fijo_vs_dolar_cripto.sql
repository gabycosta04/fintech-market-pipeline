/*
Compara el rendimiento mensual estimado de cada banco vigente contra la variación del dólar cripto en el período disponible
*/

with rango_usdtars as (
    select
        min(fecha_apertura_utc) as primera_fecha,
        max(fecha_apertura_utc) as ultima_fecha
    from {{ ref('fct_velas_cripto') }}
    where par_cripto = 'USDTARS'
),

variacion_dolar as (
    select
        r.primera_fecha,
        r.ultima_fecha,
        max(case when v.fecha_apertura_utc = r.primera_fecha then v.precio_apertura end) as usdtars_inicio,
        max(case when v.fecha_apertura_utc = r.ultima_fecha then v.precio_cierre end) as usdtars_fin
    from {{ ref('fct_velas_cripto') }} v
    cross join rango_usdtars r
    where v.par_cripto = 'USDTARS'
      and v.fecha_apertura_utc in (r.primera_fecha, r.ultima_fecha)
    group by r.primera_fecha, r.ultima_fecha
),

tasas_vigentes as (
    select
        entidad,
        tna_clientes,
        tna_no_clientes,
        (tna_clientes / 12.0) * 100.0 as tasa_mensual_clientes_pct
    from {{ ref('dim_bancos_tasas_scd2') }}
    where es_vigente = true
      and tna_clientes is not null
)

select
    t.entidad,
    t.tna_clientes * 100.0 as tna_clientes_pct,
    t.tasa_mensual_clientes_pct,
    d.primera_fecha as periodo_desde_utc,
    d.ultima_fecha as periodo_hasta_utc,
    d.usdtars_inicio,
    d.usdtars_fin,
    ((d.usdtars_fin - d.usdtars_inicio) / nullif(d.usdtars_inicio, 0)) * 100.0 as variacion_dolar_cripto_pct,
    t.tasa_mensual_clientes_pct - (((d.usdtars_fin - d.usdtars_inicio) / nullif(d.usdtars_inicio, 0)) * 100.0) as diferencial_tasa_vs_dolar_pct
from tasas_vigentes t
cross join variacion_dolar d