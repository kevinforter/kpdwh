-- Lawinenunfälle bereinigt. Beide EnviDat-Datensätze überlappen ab 1970/71; tödliche Unfälle vor dem
-- 1.10.1970 kommen nur aus fatal_avalanche_accidents, danach gilt avalanche_accidents.

select
    _key as accident_key,
    avalanche_id,
    dataset,
    accident_date,
    date_quality,
    hydrological_year,
    canton,
    municipality,
    latitude,
    longitude,
    coordinates_quality,
    start_zone_elevation_m,
    start_zone_aspect,
    start_zone_inclination_deg,
    danger_level,
    danger_level_subdivision,
    danger_level_2,
    in_core_zone,
    number_dead,
    number_caught,
    number_fully_buried,
    coalesce(number_dead, 0) > 0 as is_fatal,
    activity
from {{ ref('stg_slf__avalanche_accidents') }}
where dataset = 'avalanche_accidents'
   or (dataset = 'fatal_avalanche_accidents' and accident_date < date'1970-10-01')
