-- Lawinenunfälle aus drei Data Products in einem Schema. Gelesen werden nur deren Marts (die Schnittstellen der
-- Produkte), nie stg/ods. Quellcodes (Aktivität, Auslöser, Lawinenart) bildet der Seed value_map ab; die
-- Rohwerte bleiben in *_source_value stehen. Abdeckung (coverage) und Lizenz (source) kommen aus Seeds.
--
-- Euregio meldet auch Lawinen ohne Personen. Ein Unfall ist dort: personInvolvement = Yes, Beteiligte > 0
-- oder Tote > 0 (SLF und ANENA erfassen nur Lawinen mit erfassten Personen).
--
-- ANENA nennt vor 2024/25 nur die Gemeinde: dort steht deren Mittelpunkt, mit location_quality = commune_centre.

{%- set cols = [
    'source', 'source_accident_key', 'source_accident_id', 'accident_date', 'accident_at',
    'country', 'region_code', 'region_name', 'location', 'latitude', 'longitude', 'h3_cell_r8', 'location_quality',
    'elevation_m', 'aspect_source_value', 'incline_deg', 'inclination_class', 'danger_level',
    'avalanche_type_source_value', 'avalanche_size_class', 'trigger_source_value', 'activity_source_value',
    'activity_terrain', 'number_caught', 'number_fully_buried', 'number_dead', 'number_injured',
    'is_fatal', 'is_open_license_upstream'
] %}

{%- set shareable = "(coalesce(u.accident_date >= s.shareable_from, false) and coalesce(u.is_open_license_upstream, true))" %}

{%- set exact = "latitude is not null and longitude is not null" %}

with slf as (
    select
        'slf' as source,
        accident_key as source_accident_key,
        cast(avalanche_id as string) as source_accident_id,
        accident_date,
        cast(null as timestamp) as accident_at,
        'CH' as country,
        case when canton rlike '^[A-Za-z]{2}$' then concat('CH-', upper(canton)) end as region_code,
        canton as region_name,
        municipality as location,
        latitude,
        longitude,
        h3_cell_r8,
        cast(coordinates_quality as string) as location_quality,
        cast(start_zone_elevation_m as double) as elevation_m,
        cast(start_zone_aspect as string) as aspect_source_value,
        cast(start_zone_inclination_deg as double) as incline_deg,
        cast(null as string) as inclination_class,
        danger_level,
        cast(null as string) as avalanche_type_source_value,
        cast(null as int) as avalanche_size_class,
        cast(null as string) as trigger_source_value,
        activity as activity_source_value,
        cast(null as string) as activity_terrain,
        number_caught,
        number_fully_buried,
        number_dead,
        cast(null as int) as number_injured,
        is_fatal,
        cast(null as boolean) as is_open_license_upstream
    from {{ ref('mart_slf__fct_avalanche_accident') }}
),

euregio as (
    select
        'euregio' as source,
        incident_key as source_accident_key,
        cast(incident_id as string) as source_accident_id,
        incident_date as accident_date,
        incident_at as accident_at,
        -- Ältere Meldungen haben keine avalancheRegion: dann zählt die Region der Abfrage (query_region)
        coalesce(country, left(coalesce(region_code, query_region), 2)) as country,
        coalesce(
            nullif(regexp_extract(coalesce(avalanche_region, query_region), '^(IT-32-[A-Z]{2})', 1), ''),
            region_code,
            query_region
        ) as region_code,
        case
            when coalesce(region_code, query_region) = 'AT-07' then 'Tirol'
            when coalesce(region_code, query_region) = 'AT-02' then 'Kärnten'
            when coalesce(avalanche_region, query_region) like 'IT-32-BZ%' then 'Südtirol'
            when coalesce(avalanche_region, query_region) like 'IT-32-TN%' then 'Trentino'
        end as region_name,
        location,
        latitude,
        longitude,
        h3_cell_r8,
        cast(location_accuracy as string) as location_quality,
        cast(start_zone_elevation_m as double) as elevation_m,
        cast(start_zone_aspect as string) as aspect_source_value,
        cast(start_zone_incline_deg as double) as incline_deg,
        cast(null as string) as inclination_class,
        danger_level,
        avalanche_type as avalanche_type_source_value,
        avalanche_size_class,
        trigger as trigger_source_value,
        -- meist genau eine Aktivität; bei mehreren zählt die erste
        nullif(split(activity, ', ')[0], '') as activity_source_value,
        terrain_type as activity_terrain,
        number_involved as number_caught,
        number_fully_buried,
        number_dead,
        number_injured,
        is_fatal,
        is_open_license as is_open_license_upstream
    from {{ ref('mart_euregio__fct_avalanche_incident') }}
    where person_involvement = 'Yes'
       or coalesce(number_involved, 0) > 0
       or coalesce(number_dead, 0) > 0
),

anena as (
    select
        'anena' as source,
        accident_key as source_accident_key,
        accident_code as source_accident_id,
        accident_date,
        cast(null as timestamp) as accident_at,
        'FR' as country,
        case when departement is not null then concat('FR-', departement) end as region_code,
        coalesce(massif, departement) as region_name,
        coalesce(site, commune) as location,
        -- Ohne vollständige Koordinaten der Quelle: Mittelpunkt der Gemeinde, ungefähr (ohne H3-Zelle)
        case when {{ exact }} then latitude else commune_latitude end as latitude,
        case when {{ exact }} then longitude else commune_longitude end as longitude,
        h3_cell_r8,
        case
            when {{ exact }} then 'coordinates_start_zone'
            when commune_latitude is not null then 'commune_centre'
        end as location_quality,
        cast(altitude_m as double) as elevation_m,
        aspect as aspect_source_value,
        cast(null as double) as incline_deg,
        inclination_class,
        danger_level,
        release_type as avalanche_type_source_value,
        avalanche_size_class,
        trigger as trigger_source_value,
        activity as activity_source_value,
        cast(null as string) as activity_terrain,
        number_caught,
        number_fully_buried,
        number_dead,
        number_injured,
        is_fatal,
        cast(null as boolean) as is_open_license_upstream
    from {{ ref('mart_anena__fct_avalanche_accident') }}
),

unioned as (
    {% for cte in ['slf', 'euregio', 'anena'] -%}
    select {{ cols | join(', ') }} from {{ cte }}
    {% if not loop.last %}union all{% endif %}
    {% endfor %}
),

value_map as (
    select attribute, source, lower(trim(source_value)) as source_value, value
    from {{ ref('lawinenunfaelle__value_map') }}
)

select
    {{ surrogate_key(['u.source', 'u.source_accident_key']) }} as accident_key,
    u.source,
    u.source_accident_key,
    u.source_accident_id,
    u.accident_date,
    u.accident_at,
    case when month(u.accident_date) >= 10 then year(u.accident_date) else year(u.accident_date) - 1 end as season_year,
    case
        when month(u.accident_date) >= 10
        then concat(year(u.accident_date), '/', right(cast(year(u.accident_date) + 1 as string), 2))
        else concat(year(u.accident_date) - 1, '/', right(cast(year(u.accident_date) as string), 2))
    end as season,
    u.country,
    u.region_code,
    u.region_name,
    u.location,
    u.latitude,
    u.longitude,
    u.h3_cell_r8,
    u.location_quality,
    u.elevation_m,
    -- ANENA schreibt O (ouest) statt W: NO -> NW, SO -> SW
    case
        when u.source = 'anena' then regexp_replace(upper(trim(u.aspect_source_value)), 'O', 'W')
        else upper(trim(u.aspect_source_value))
    end as aspect,
    u.aspect_source_value,
    u.incline_deg,
    u.inclination_class,
    u.danger_level,
    coalesce(mt.value, case when u.avalanche_type_source_value is null then 'unknown' end) as avalanche_type,
    u.avalanche_type_source_value,
    u.avalanche_size_class,
    coalesce(mg.value, case when u.trigger_source_value is null then 'unknown' end) as trigger,
    u.trigger_source_value,
    case
        -- Euregio: SkiingSnowboarding auf geöffneter Piste (ControlledTerrainOpen) ist Piste, sonst Variante
        when u.source = 'euregio' and lower(u.activity_source_value) = 'skiingsnowboarding'
             and u.activity_terrain like '%ControlledTerrainOpen%' then 'piste'
        else coalesce(ma.value, case when u.activity_source_value is null then 'unknown' end)
    end as activity,
    u.activity_source_value,
    u.number_caught,
    u.number_fully_buried,
    u.number_dead,
    u.number_injured,
    coalesce(u.is_fatal, coalesce(u.number_dead, 0) > 0) as is_fatal,
    coalesce(c.scope, 'unknown') as coverage_scope,
    c.scope = 'fatal_only' as is_fatal_only_period,
    s.source_name,
    -- Weitergabe erlaubt: Quelle offen lizenziert ab shareable_from, bei Euregio zusätzlich das Flag des Produkts
    {{ shareable }} as is_shareable,
    case when {{ shareable }} then s.license else coalesce(s.license_restricted, s.license) end as license,
    s.attribution,
    s.source_url
from unioned as u
left join value_map as ma
    on ma.attribute = 'activity' and ma.source = u.source and ma.source_value = lower(trim(u.activity_source_value))
left join value_map as mg
    on mg.attribute = 'trigger' and mg.source = u.source and mg.source_value = lower(trim(u.trigger_source_value))
left join value_map as mt
    on mt.attribute = 'avalanche_type' and mt.source = u.source and mt.source_value = lower(trim(u.avalanche_type_source_value))
left join {{ ref('lawinenunfaelle__coverage') }} as c
    on c.source = u.source
   and u.accident_date between c.valid_from and coalesce(c.valid_to, date'9999-12-31')
left join {{ ref('lawinenunfaelle__source') }} as s
    on s.source = u.source
