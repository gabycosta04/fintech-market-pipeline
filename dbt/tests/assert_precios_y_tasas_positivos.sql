-- Valida que no existan precios de cierre ni tipos de cambio <= 0 en las tablas de hechos
select 'fct_velas_cripto' as tabla, vela_key as clave
from {{ ref('fct_velas_cripto') }}
where precio_apertura <= 0 or precio_cierre <= 0 or precio_maximo < precio_minimo

union all

select 'fct_tipos_cambio_fiat' as tabla, tipo_cambio_key as clave
from {{ ref('fct_tipos_cambio_fiat') }}
where tipo_cambio <= 0