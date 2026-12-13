-- Schnee pro Station und Tag (IMIS modelliert, Messfelder manuell).

select
    {{ surrogate_key(['station_key', 'measure_date']) }} as _key,
    station_key,
    station_network,
    station_code,
    measure_date,
    hyear,
    hs_cm,
    hn_1d_cm,
    hnw_1d_mm,
    method
from {{ ref('ods_slf__snow_daily') }}
