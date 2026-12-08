with fechas_union as (
    select distinct fecha_utc as fecha from {{ ref('stg_binance_velas') }}
    union
    select distinct fecha_cotizacion as fecha from {{ ref('stg_frankfurter_divisas') }}
    union
    select distinct fecha_snapshot as fecha from {{ ref('stg_argentinadatos_plazo_fijo_ultimo') }}
)

select
    cast(to_char(fecha, 'YYYYMMDD') as integer) as fecha_key,
    fecha,
    cast(extract(year from fecha) as integer) as anio,
    cast(extract(month from fecha) as integer) as mes,
    cast(extract(day from fecha) as integer) as dia,
    cast(extract(quarter from fecha) as integer) as trimestre,
    cast(extract(dow from fecha) as integer) as dia_semana_num,
    case extract(dow from fecha)
        when 0 then 'Domingo'
        when 1 then 'Lunes'
        when 2 then 'Martes'
        when 3 then 'Miércoles'
        when 4 then 'Jueves'
        when 5 then 'Viernes'
        when 6 then 'Sábado'
    end as dia_semana_nombre,
    case when extract(dow from fecha) in (0, 6) then true else false end as es_fin_de_semana
from fechas_union
where fecha is not null