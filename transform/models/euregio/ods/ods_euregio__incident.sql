-- Lawinenereignisse bereinigt: Grösse und Gefahrenstufe als Zahl, Datum in Lokalzeit, Lizenzhinweis.

select
    _key as incident_key,
    incident_id,
    report_status,
    incident_at,
    to_date(from_utc_timestamp(incident_at, 'Europe/Vienna')) as incident_date,
    time_accuracy,
    season_year,
    concat(season_year, '/', right(cast(season_year + 1 as string), 2)) as season,
    country,
    avalanche_region,
    nullif(regexp_extract(avalanche_region, '^([A-Z]{2}-[0-9A-Z]+)', 1), '') as region_code,
    -- Region der Abfrage (aus dem Dateinamen); ältere Meldungen haben oft keine avalancheRegion
    query_region,
    warning_service,
    location,
    latitude,
    longitude,
    location_accuracy,
    coalesce({{ danger_level('danger_rating') }}, try_cast(regexp_extract(danger_rating, '([1-5])', 1) as int)) as danger_level,
    danger_rating,
    relevant_avalanche_problem,
    avalanche_type,
    -- EAWS-Grösse: die API liefert small/medium/large (geprüft Dez 2026), ältere Formate evtl. Zahlen
    coalesce(
        case lower(avalanche_size)
            when 'small' then 1
            when 'medium' then 2
            when 'large' then 3
            when 'very_large' then 4
            when 'extremely_large' then 5
            when 'extreme' then 5
        end,
        try_cast(regexp_extract(avalanche_size, '([1-5])', 1) as int)
    ) as avalanche_size_class,
    avalanche_size,
    avalanche_length,
    start_zone_aspect,
    start_zone_elevation_m,
    start_zone_incline_deg,
    start_zone_moisture,
    trigger,
    slab_width,
    crown_depth_avg,
    person_involvement,
    number_involved,
    number_dead,
    number_injured,
    number_uninjured,
    number_caught_only,
    number_fully_buried,
    number_partly_buried,
    coalesce(number_dead, 0) > 0 as is_fatal,
    nullif(array_join(incident_activity, ', '), '') as activity,
    nullif(array_join(incident_terrain_type, ', '), '') as terrain_type,
    regexp_replace(incident_lede_html, '<[^>]+>', '') as incident_lede,
    attachment_count,
    -- CC BY 4.0 gilt nicht für aus LAWIS importierte Ereignisse vor dem 1.10.2026 (nicht veröffentlichen)
    incident_at >= timestamp'2026-10-01 00:00:00' as is_open_license,
    published_at,
    _load_date
from {{ ref('stg_euregio__incidents') }}
