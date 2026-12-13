-- Gefahrenstufen aus dem Bulletin: eine Zeile pro Bulletin, Region und Rating (Höhenband/Tageszeit).
-- forecast_date = Tag, für den das Bulletin gilt (Ende der Gültigkeit in Schweizer Zeit; Abendbulletin 17 Uhr
-- gilt für den Folgetag, das Morgen-Update 8 Uhr für denselben Tag).

with bulletins as (
    select *
    from {{ ref('stg_slf__bulletins') }}
    where lang = '{{ var("slf_bulletin_lang") }}'
)

select
    {{ surrogate_key(['b.bulletin_id', "get_json_object(region, '$.regionID')", 'rating_pos']) }} as _key,
    b.bulletin_id,
    b.publication_ts,
    b.valid_start_ts,
    b.valid_end_ts,
    to_date(from_utc_timestamp(b.valid_end_ts, 'Europe/Zurich')) as forecast_date,
    b.is_unscheduled,
    get_json_object(region, '$.regionID') as region_id,
    get_json_object(region, '$.name') as region_name,
    rating_pos,
    get_json_object(rating, '$.mainValue') as main_value,
    {{ danger_level("get_json_object(rating, '$.mainValue')") }} as danger_level,
    get_json_object(rating, '$.elevation.lowerBound') as elevation_lower_bound,
    get_json_object(rating, '$.elevation.upperBound') as elevation_upper_bound,
    coalesce(get_json_object(rating, '$.validTimePeriod'), 'all_day') as valid_time_period,
    get_json_object(rating, '$.customData') as rating_custom_data
from bulletins as b
lateral view explode(from_json(get_json_object(b.bulletin_json, '$.regions'), 'array<string>')) rg as region
lateral view posexplode(from_json(get_json_object(b.bulletin_json, '$.dangerRatings'), 'array<string>')) dr as rating_pos, rating
