-- Wetter vor jedem Lawinenunfall, eine Zeile pro Unfall (Join auf slf.mart.fct_avalanche_accident.accident_key).
-- «3 Tage davor» = die drei Kalendertage vor dem Unfalltag (day_offset -3 bis -1), der Unfalltag separat.
-- Quelle: Open-Meteo, Reanalyse ERA5/ERA5-Land, ab 1940. Rasterwerte (~9–25 km), keine Stationsmessung.

with d as (
    select * from {{ ref('ods_openmeteo__accident_weather_daily') }}
),

agg as (
    select
        accident_key,
        any_value(avalanche_id) as avalanche_id,
        any_value(accident_date) as accident_date,
        any_value(grid_elevation_m) as grid_elevation_m,
        max(case when day_offset = 0 then snowfall_cm end) as snowfall_d0_cm,
        sum(case when day_offset between -3 and -1 then snowfall_cm end) as snowfall_3d_cm,
        sum(case when day_offset between -3 and 0 then snowfall_cm end) as snowfall_4d_cm,
        sum(case when day_offset between -3 and -1 then precipitation_mm end) as precipitation_3d_mm,
        max(case when day_offset = 0 then temperature_max_c end) as temperature_max_d0_c,
        max(case when day_offset = 0 then temperature_min_c end) as temperature_min_d0_c,
        max(case when day_offset = 0 then temperature_mean_c end) as temperature_mean_d0_c,
        avg(case when day_offset between -3 and -1 then temperature_mean_c end) as temperature_mean_3d_c,
        max(case when day_offset between -3 and 0 then temperature_max_c end) as temperature_max_4d_c,
        max(case when day_offset between -3 and 0 then wind_speed_max_kmh end) as wind_speed_max_4d_kmh,
        max(case when day_offset between -3 and 0 then wind_gust_max_kmh end) as wind_gust_max_4d_kmh,
        max(case when day_offset = 0 then wind_direction_deg end) as wind_direction_d0_deg,
        count(*) as days
    from d
    group by accident_key
)

select
    accident_key,
    avalanche_id,
    accident_date,
    round(snowfall_d0_cm, 1) as snowfall_d0_cm,
    round(snowfall_3d_cm, 1) as snowfall_3d_cm,
    round(snowfall_4d_cm, 1) as snowfall_4d_cm,
    round(precipitation_3d_mm, 1) as precipitation_3d_mm,
    temperature_max_d0_c,
    temperature_min_d0_c,
    temperature_mean_d0_c,
    round(temperature_mean_3d_c, 1) as temperature_mean_3d_c,
    -- Erwärmung: Tagesmittel am Unfalltag minus Mittel der 3 Tage davor
    round(temperature_mean_d0_c - temperature_mean_3d_c, 1) as warming_c,
    temperature_max_4d_c,
    wind_speed_max_4d_kmh,
    wind_gust_max_4d_kmh,
    wind_direction_d0_deg,
    grid_elevation_m,
    days,
    'Open-Meteo (ERA5)' as source
from agg
