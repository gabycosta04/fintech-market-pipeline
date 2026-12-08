/*
Detecta en qué horas UTC y tipo de día se concentra mayor volumen y volatilidad por par
*/

select
    v.par_cripto,
    a.nombre_activo,
    f.es_fin_de_semana,
    v.hora_utc,
    count(*) as cantidad_velas,
    avg(v.rango_intradiario_pct) as volatilidad_promedio_pct,
    max(v.rango_intradiario_pct) as volatilidad_maxima_pct,
    avg(v.volumen_cotizado) as volumen_promedio_cotizado,
    sum(v.cantidad_operaciones) as total_operaciones
from {{ ref('fct_velas_cripto') }} v
left join {{ ref('dim_activos') }} a
    on v.activo_key = a.activo_key
left join {{ ref('dim_fecha') }} f
    on v.fecha_key = f.fecha_key
group by
    v.par_cripto,
    a.nombre_activo,
    f.es_fin_de_semana,
    v.hora_utc