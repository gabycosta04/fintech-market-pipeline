select
    md5(codigo_activo) as activo_key,
    codigo_activo,
    nombre_activo,
    tipo_activo,
    moneda_base,
    moneda_cotizada
from {{ ref('catalogo_activos') }}