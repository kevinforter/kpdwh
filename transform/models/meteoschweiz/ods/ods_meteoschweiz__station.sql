-- Konforme Station über beide Messnetze. station_key = Netz + Kürzel.

select
    {{ surrogate_key(['network', 'station_abbr']) }} as station_key,
    network,
    station_abbr,
    station_name,
    canton,
    wigos_id,
    station_type_de,
    station_type_en,
    data_owner,
    data_since,
    height_masl,
    latitude,
    longitude,
    lv95_east,
    lv95_north,
    exposition_de,
    url_de,
    _load_date as last_seen_load_date
from {{ ref('stg_meteoschweiz__stations') }}
