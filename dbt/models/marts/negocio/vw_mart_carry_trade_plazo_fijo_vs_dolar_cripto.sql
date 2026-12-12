/*
Compara mensualmente el rendimiento prorrateado de un plazo fijo (TNA * días del mes / 365)
contra la variación real del dólar cripto (USDTARS) en los mismos días de cada mes.
Usa la tasa histórica exacta de dim_bancos_tasas_scd2 si existía en esa fecha;
para meses previos al inicio del historial, usa la tasa vigente como benchmark.
*/

with usdtars_mensual as (
    select
        cast(date_trunc('month', fecha_utc) as date) as mes,
        fecha_utc,
        fecha_apertura_utc,
        precio_apertura,
        precio_cierre,
        row_number() over (
            partition by date_trunc('month', fecha_utc)
            order by fecha_apertura_utc asc
        ) as rn_primera,
        row_number() over (
            partition by date_trunc('month', fecha_utc)
            order by fecha_apertura_utc desc
        ) as rn_ultima
    from {{ ref('fct_velas_cripto') }}
    where par_cripto = 'USDTARS'
),

variacion_dolar_por_mes as (
    select
        mes,
        min(fecha_utc) as fecha_inicio_mes,
        max(fecha_utc) as fecha_fin_mes,
        datediff(day, min(fecha_utc), max(fecha_utc)) + 1 as dias_medidos,
        max(case when rn_primera = 1 then precio_apertura end) as usdtars_inicio,
        max(case when rn_ultima = 1 then precio_cierre end) as usdtars_fin
    from usdtars_mensual
    group by mes
),

bancos_vigentes as (
    select
        entidad,
        tna_clientes as tna_vigente
    from {{ ref('dim_bancos_tasas_scd2') }}
    where es_vigente = true
      and tna_clientes is not null
),

cruce_historico as (
    select
        d.mes,
        d.fecha_inicio_mes,
        d.fecha_fin_mes,
        d.dias_medidos,
        b.entidad,
        coalesce(h.tna_clientes, b.tna_vigente) as tna_aplicada,
        case
            when h.tna_clientes is not null then 'historica_scd2'
            else 'benchmark_vigente'
        end as origen_tasa,
        d.usdtars_inicio,
        d.usdtars_fin
    from variacion_dolar_por_mes d
    cross join bancos_vigentes b
    left join {{ ref('dim_bancos_tasas_scd2') }} h
        on b.entidad = h.entidad
       and d.fecha_fin_mes >= cast(h.vigente_desde as date)
       and d.fecha_fin_mes < coalesce(cast(h.vigente_hasta as date), cast('9999-12-31' as date))
)

select
    mes,
    fecha_inicio_mes,
    fecha_fin_mes,
    dias_medidos,
    entidad,
    origen_tasa,
    tna_aplicada * 100.0 as tna_clientes_pct,
    (tna_aplicada * (cast(dias_medidos as double precision) / 365.0)) * 100.0 as rendimiento_plazo_fijo_periodo_pct,
    usdtars_inicio,
    usdtars_fin,
    ((usdtars_fin - usdtars_inicio) / nullif(usdtars_inicio, 0)) * 100.0 as variacion_dolar_cripto_pct,
    ((tna_aplicada * (cast(dias_medidos as double precision) / 365.0)) * 100.0)
        - (((usdtars_fin - usdtars_inicio) / nullif(usdtars_inicio, 0)) * 100.0) as diferencial_carry_trade_pct
from cruce_historico