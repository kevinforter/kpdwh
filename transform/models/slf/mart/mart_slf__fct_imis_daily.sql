-- IMIS-Tagesaggregate (UTC-Tag) aus den Halbstundenwerten der Live-API. Beginnt mit dem ersten Lauf;
-- ältere Tage nur nach einem Backfill von imis_by_station.

{% set aggregates = [
    ('ta_30min_mean', 'avg', 'air_temp_mean_c'),
    ('ta_30min_mean', 'min', 'air_temp_min_c'),
    ('ta_30min_mean', 'max', 'air_temp_max_c'),
    ('rh_30min_mean', 'avg', 'rel_humidity_mean_pct'),
    ('tss_30min_mean', 'min', 'snow_surface_temp_min_c'),
    ('hs', 'max', 'snow_depth_max_cm'),
    ('vw_30min_mean', 'avg', 'wind_mean_ms'),
    ('vw_30min_max', 'max', 'gust_max_ms'),
    ('rswr_30min_mean', 'avg', 'reflected_sw_radiation_mean_wm2'),
] %}

select
    {{ surrogate_key(['station_key', 'measure_date']) }} as _key,
    station_key,
    station_code,
    measure_date,
    {%- for param, fn, name in aggregates %}
    {{ fn }}(case when parameter = '{{ param }}' then value end) as {{ name }},
    {%- endfor %}
    count(distinct case when parameter = 'ta_30min_mean' then measure_ts end) as n_halfhours_temp
from {{ ref('ods_slf__imis_measurement') }}
group by station_key, station_code, measure_date
