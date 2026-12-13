-- Station mit H3-Zelle (Auflösung 8, ~0.7 km²) für Geo-Joins mit SLF und später Terrain.

select
    station_key,
    network,
    station_abbr,
    station_name,
    canton,
    station_type_en,
    height_masl,
    latitude,
    longitude,
    lv95_east,
    lv95_north,
    case when latitude is not null and longitude is not null then h3_longlatash3string(longitude, latitude, 8) end as h3_cell_r8,
    data_since,
    url_de
from {{ ref('ods_meteoschweiz__station') }}
