-- Lawinenprobleme aus dem Bulletin: eine Zeile pro Bulletin, Region und Problem.

with bulletins as (
    select *
    from {{ ref('stg_slf__bulletins') }}
    where lang = '{{ var("slf_bulletin_lang") }}'
)

select
    {{ surrogate_key(['b.bulletin_id', "get_json_object(region, '$.regionID')", 'problem_pos']) }} as _key,
    b.bulletin_id,
    b.publication_ts,
    to_date(from_utc_timestamp(b.valid_end_ts, 'Europe/Zurich')) as forecast_date,
    get_json_object(region, '$.regionID') as region_id,
    problem_pos,
    get_json_object(problem, '$.problemType') as problem_type,
    from_json(get_json_object(problem, '$.aspects'), 'array<string>') as aspects,
    get_json_object(problem, '$.elevation.lowerBound') as elevation_lower_bound,
    get_json_object(problem, '$.elevation.upperBound') as elevation_upper_bound,
    coalesce(get_json_object(problem, '$.validTimePeriod'), 'all_day') as valid_time_period,
    get_json_object(problem, '$.comment') as comment,
    problem as problem_json
from bulletins as b
lateral view explode(from_json(get_json_object(b.bulletin_json, '$.regions'), 'array<string>')) rg as region
lateral view posexplode(from_json(get_json_object(b.bulletin_json, '$.avalancheProblems'), 'array<string>')) ap as problem_pos, problem
