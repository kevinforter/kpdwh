-- Open-Meteo-Archiv (ERA5) pro Lawinenunfall: eine JSON-Zeile pro Unfall aus accident_weather_landing.
-- Tageswerte vom Unfalltag und den days_before Tagen davor, am Ort der Anrisszone.
-- Wurde ein Unfall mehrmals geholt, gewinnt die jüngste Ladung.

with lines as (
    {{ landing_text(landing_path('raw_openmeteo', 'accident_weather_landing', 'accident_weather', '*.jsonl')) }}
),

parsed as (
    select
        _source_file,
        _load_date,
        from_json(
            value,
            'accident_key string, avalanche_id string, accident_date string, latitude double, longitude double,
             days_before int, request_url string,
             response struct<
                 latitude: double, longitude: double, elevation: double, timezone: string,
                 daily: struct<
                     time: array<string>,
                     snowfall_sum: array<double>,
                     precipitation_sum: array<double>,
                     temperature_2m_max: array<double>,
                     temperature_2m_min: array<double>,
                     temperature_2m_mean: array<double>,
                     wind_speed_10m_max: array<double>,
                     wind_gusts_10m_max: array<double>,
                     wind_direction_10m_dominant: array<double>
                 >
             >'
        ) as j
    from lines
    where trim(value) <> ''
)

select
    j.accident_key as _key,
    j.accident_key,
    j.avalanche_id,
    try_to_date(j.accident_date) as accident_date,
    j.latitude,
    j.longitude,
    j.response.latitude as grid_latitude,
    j.response.longitude as grid_longitude,
    j.response.elevation as grid_elevation_m,
    j.days_before,
    j.response.daily as daily,
    j.request_url,
    _source_file,
    _load_date,
    current_timestamp() as _loaded_at
from parsed
where j.accident_key is not null and j.response.daily.time is not null
qualify row_number() over (partition by j.accident_key order by _load_date desc, _source_file desc) = 1
