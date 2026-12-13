select
    station_key,
    station_network,
    station_code,
    label,
    station_type,
    canton,
    is_active,
    latitude,
    longitude,
    elevation_m,
    case when latitude is not null and longitude is not null then h3_longlatash3string(longitude, latitude, 8) end as h3_cell_r8
from {{ ref('ods_slf__station') }}
