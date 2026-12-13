-- Lawinenunfälle (EnviDat): alle Unfälle seit 1970/71 und tödliche seit 1936/37.
-- Die EnviDat-CSV hat Kopfzeilen davor («Update …»), Spalten mit Punkten (avalanche.id, start.zone.elevation …)
-- und teils ganz in "…" gepackte Zeilen. Liegen mehrere Versionen derselben Datei im Ordner
-- (version2_… neben der alten), zählt nur die höchste Version.

with records as (
    select regexp_extract(_source_file, '/landing/([^/]+)/load_date=', 1) as dataset, *
    from ({{ csv_records(
        landing_path('raw_slf', 'avalanche_accidents_landing', '{avalanche_accidents,fatal_avalanche_accidents}', '*.csv'),
        '(?i)(^|[,;"])(avalanche[._]id|date)([,;"]|$)',
        unwrap_quoted_lines=true
    ) }})
),

versioned as (
    select
        *,
        regexp_extract(_source_file, '([^/]+)$', 1) as file_name,
        coalesce(try_cast(regexp_extract(_source_file, '/version([0-9]+)_[^/]*$', 1) as int), 1) as file_version,
        regexp_replace(regexp_extract(_source_file, '([^/]+)$', 1), '^version[0-9]+_', '') as file_base
    from records
),

latest_version as (
    select *
    from versioned
    qualify dense_rank() over (partition by dataset, _load_date, file_base order by file_version desc) = 1
),

typed as (
    select
        dataset,
        {{ rv(['avalanche_id', 'id']) }} as avalanche_id,
        try_to_date({{ rv('date') }}) as accident_date,
        {{ rv(['date_quality', 'date_accuracy']) }} as date_quality,
        {{ rv(['hydrological_year', 'hyear']) }} as hydrological_year,
        {{ rv('canton') }} as canton,
        {{ rv('municipality') }} as municipality,
        {{ to_num(rv(['start_zone_coordinates_latitude', 'latitude', 'lat'])) }} as latitude,
        {{ to_num(rv(['start_zone_coordinates_longitude', 'longitude', 'lon'])) }} as longitude,
        {{ rv(['coordinates_quality', 'coordinate_quality']) }} as coordinates_quality,
        {{ to_num(rv(['start_zone_elevation', 'elevation'])) }} as start_zone_elevation_m,
        {{ rv(['start_zone_slope_aspect', 'slope_aspect', 'aspect']) }} as start_zone_aspect,
        {{ to_num(rv(['start_zone_inclination', 'inclination'])) }} as start_zone_inclination_deg,
        try_cast({{ rv(['forecasted_dangerlevel_rating1', 'danger_level']) }} as int) as danger_level,
        {{ rv('forecasted_dangerlevel_rating1_subdivision') }} as danger_level_subdivision,
        try_cast({{ rv('forecasted_dangerlevel_rating2') }} as int) as danger_level_2,
        {{ rv(['forecasted_most_dangerous_aspect_and_elevation', 'most_dangerous_aspect_and_elevation']) }} as in_core_zone,
        try_cast({{ rv(['number_dead', 'dead']) }} as int) as number_dead,
        try_cast({{ rv(['number_caught', 'caught']) }} as int) as number_caught,
        try_cast({{ rv(['number_fully_buried', 'fully_buried']) }} as int) as number_fully_buried,
        {{ rv('activity') }} as activity,
        to_json(r) as record,
        file_name,
        _source_file,
        _load_date
    from latest_version
)

select
    {{ surrogate_key(['dataset', 'coalesce(avalanche_id, sha2(record, 256))']) }} as _key,
    *,
    current_timestamp() as _loaded_at
from typed
where accident_date is not null
qualify row_number() over (
    partition by dataset, coalesce(avalanche_id, sha2(record, 256))
    order by _load_date desc, _source_file desc
) = 1
