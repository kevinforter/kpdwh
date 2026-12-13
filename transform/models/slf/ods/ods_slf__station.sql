-- Konforme SLF-Station (IMIS + Messfelder).

select
    {{ surrogate_key(['station_network', 'station_code']) }} as station_key,
    station_network,
    station_code,
    label,
    station_type,
    canton,
    country,
    is_active,
    latitude,
    longitude,
    elevation_m,
    _load_date as last_seen_load_date
from {{ ref('stg_slf__stations') }}
