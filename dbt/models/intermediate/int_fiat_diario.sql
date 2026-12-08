select
    fecha_cotizacion,
    max(case when moneda_destino = 'EUR' then tipo_cambio end) as usd_a_eur,
    max(case when moneda_destino = 'BRL' then tipo_cambio end) as usd_a_brl,
    max(case when moneda_destino = 'ARS' then tipo_cambio end) as usd_a_ars_oficial
from {{ ref('stg_frankfurter_divisas') }}
group by fecha_cotizacion