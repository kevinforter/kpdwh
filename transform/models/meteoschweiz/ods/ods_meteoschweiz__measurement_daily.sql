{{ config(materialized='view') }}

-- Tageswerte im Langformat mit Stationsschlüssel und Einheit. Als View, damit die grosse Historie nicht doppelt liegt.

select
    m._key,
    {{ surrogate_key(['m.network', 'm.station_abbr']) }} as station_key,
    m.network,
    m.station_abbr,
    m.measure_date,
    m.parameter,
    m.value,
    p.unit,
    m.dataset,
    m._loaded_at
from {{ ref('stg_meteoschweiz__measurements_daily') }} as m
left join {{ ref('ods_meteoschweiz__parameter') }} as p on m.parameter = p.parameter
