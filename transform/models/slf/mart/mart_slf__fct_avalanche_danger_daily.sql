-- Gefahrenstufe pro Warnregion und Tag aus dem jüngsten gültigen Bulletin (Morgen-Update ersetzt das Abendbulletin).

with latest as (
    select *
    from {{ ref('ods_slf__bulletin_danger_rating') }}
    qualify dense_rank() over (partition by region_id, forecast_date order by publication_ts desc, bulletin_id desc) = 1
)

select
    {{ surrogate_key(['region_id', 'forecast_date']) }} as _key,
    region_id,
    forecast_date,
    max(danger_level) as danger_level_max,
    min(danger_level) as danger_level_min,
    max_by(main_value, danger_level) as main_value_max,
    count(*) as n_ratings,
    max(case when valid_time_period <> 'all_day' then true else false end) as has_daytime_change,
    any_value(bulletin_id) as bulletin_id,
    max(publication_ts) as publication_ts
from latest
group by region_id, forecast_date
