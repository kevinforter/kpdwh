{{
    config(
        materialized='incremental',
        incremental_strategy='merge',
        unique_key='_key',
        liquid_clustered_by=['station_key', 'measure_date']
    )
}}

-- Tageswetter pro Station, breit: die wichtigsten Parameter als Spalten. Weitere Parameter bleiben in
-- ods.measurement_daily (Langformat). Inkrementell: nur Station-Tage, die seit dem letzten Lauf neu/geändert sind.

{% set params = [
    ('tre200d0', 'temp_mean_c'),
    ('tre200dn', 'temp_min_c'),
    ('tre200dx', 'temp_max_c'),
    ('ure200d0', 'rel_humidity_pct'),
    ('prestad0', 'pressure_station_hpa'),
    ('rre150d0', 'precip_mm'),
    ('htoautd0', 'snow_depth_auto_cm'),
    ('hto000d0', 'snow_depth_manual_cm'),
    ('hns000d0', 'fresh_snow_cm'),
    ('sre000d0', 'sunshine_min'),
    ('gre000d0', 'global_radiation_wm2'),
    ('fu3010d0', 'wind_mean_kmh'),
    ('fu3010d1', 'gust_max_kmh'),
    ('dkl010d0', 'wind_direction_deg'),
] %}

with changed as (
    select distinct station_key, measure_date
    from {{ ref('ods_meteoschweiz__measurement_daily') }}
    {% if is_incremental() %}
    where _loaded_at > (select coalesce(max(_loaded_at), timestamp'1900-01-01') from {{ this }})
    {% endif %}
),

measurements as (
    select m.*
    from {{ ref('ods_meteoschweiz__measurement_daily') }} as m
    {% if is_incremental() %}
    inner join changed as c on m.station_key = c.station_key and m.measure_date = c.measure_date
    {% endif %}
)

select
    {{ surrogate_key(['station_key', 'measure_date']) }} as _key,
    station_key,
    measure_date,
    {%- for code, name in params %}
    max(case when parameter = '{{ code }}' then value end) as {{ name }},
    {%- endfor %}
    count(*) as n_parameters,
    max(_loaded_at) as _loaded_at
from measurements
group by station_key, measure_date
