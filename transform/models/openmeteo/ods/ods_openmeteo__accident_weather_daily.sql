-- Langformat: eine Zeile pro Unfall und Tag (day_offset 0 = Unfalltag, -1 = Tag davor …).

select
    {{ surrogate_key(['w.accident_key', 'd.pos']) }} as _key,
    w.accident_key,
    w.avalanche_id,
    w.accident_date,
    to_date(d.day) as weather_date,
    datediff(to_date(d.day), w.accident_date) as day_offset,
    w.daily.snowfall_sum[d.pos] as snowfall_cm,
    w.daily.precipitation_sum[d.pos] as precipitation_mm,
    w.daily.temperature_2m_max[d.pos] as temperature_max_c,
    w.daily.temperature_2m_min[d.pos] as temperature_min_c,
    w.daily.temperature_2m_mean[d.pos] as temperature_mean_c,
    w.daily.wind_speed_10m_max[d.pos] as wind_speed_max_kmh,
    w.daily.wind_gusts_10m_max[d.pos] as wind_gust_max_kmh,
    w.daily.wind_direction_10m_dominant[d.pos] as wind_direction_deg,
    w.grid_elevation_m
from {{ ref('stg_openmeteo__accident_weather') }} as w
lateral view posexplode(w.daily.time) d as pos, day
