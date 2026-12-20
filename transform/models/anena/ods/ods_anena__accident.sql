-- Lawinenunfälle Frankreich bereinigt. Pro Zeitraum (file_family) nur Zeilen aus der jüngsten Ladung: was ANENA
-- aus einer Datei entfernt, fällt hier weg (stg behält es). Vor 1999/2000 enthalten die Dateien laut ANENA nur
-- tödliche Unfälle; die Saison 2023/24 fehlt (nur als PDF veröffentlicht).

with latest as (
    select file_family, max(_load_date) as last_load_date
    from {{ ref('stg_anena__accidents') }}
    group by file_family
)

select
    s._key as accident_key,
    s.accident_code,
    s.accident_date,
    case when month(s.accident_date) >= 10 then year(s.accident_date) else year(s.accident_date) - 1 end as season_year,
    case
        when month(s.accident_date) >= 10
        then concat(year(s.accident_date), '/', right(cast(year(s.accident_date) + 1 as string), 2))
        else concat(year(s.accident_date) - 1, '/', right(cast(year(s.accident_date) as string), 2))
    end as season,
    s.departement,
    initcap(s.commune) as commune,
    s.massif,
    s.site,
    s.latitude,
    s.longitude,
    s.altitude_m,
    s.inclination_class,
    upper(s.aspect) as aspect,
    s.group_size,
    s.number_caught,
    s.number_fully_buried,
    s.number_partly_buried_critical,
    s.number_dead,
    s.number_injured,
    s.number_uninjured,
    coalesce(s.number_dead, 0) > 0 as is_fatal,
    lower(coalesce(s.activity, s.activity_non_recreational)) as activity,
    s.activity_non_recreational is not null and s.activity is null as is_non_recreational,
    s.equipment,
    s.movement,
    s.danger_level,
    s.avalanche_problem_1,
    s.avalanche_problem_2,
    s.release_type,
    s.trigger,
    s.avalanche_size_class,
    s.vertical_drop_m,
    s.avalanche_length_m,
    s.crown_width_m,
    s.crown_height_max_m,
    s.info_source,
    s.accident_date < date'1999-10-01' as is_fatal_only_period,
    s.file_family,
    s.file_name,
    s.record
from {{ ref('stg_anena__accidents') }} as s
inner join latest as l on s.file_family = l.file_family and s._load_date = l.last_load_date
