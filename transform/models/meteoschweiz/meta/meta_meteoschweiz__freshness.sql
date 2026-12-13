-- Frische pro Datensatz: letzte Ladung laut Protokoll gegen die erwartete Kadenz aus dem Seed datasets.

with loads as (
    select
        dataset,
        max(load_date) as last_load_date,
        max(modified_at) as last_file_at
    from {{ ref('meta_meteoschweiz__load_log') }}
    group by dataset
),

last_partition as (
    select l.dataset, count(*) as files_last_load, sum(l.bytes) as bytes_last_load
    from {{ ref('meta_meteoschweiz__load_log') }} as l
    inner join loads using (dataset)
    where l.load_date = loads.last_load_date
    group by l.dataset
),

data_coverage as (
    select dataset, min(measure_date) as first_measure_date, max(measure_date) as last_measure_date
    from {{ ref('stg_meteoschweiz__measurements_daily') }}
    group by dataset
)

select
    d.dataset,
    d.description,
    d.max_age_days,
    l.last_load_date,
    datediff(current_date(), l.last_load_date) as days_since_last_load,
    p.files_last_load,
    p.bytes_last_load,
    c.first_measure_date,
    c.last_measure_date,
    case
        when l.last_load_date is null then 'missing'
        when datediff(current_date(), l.last_load_date) > d.max_age_days then 'stale'
        else 'ok'
    end as status
from {{ ref('meteoschweiz__datasets') }} as d
left join loads as l on d.dataset = l.dataset
left join last_partition as p on d.dataset = p.dataset
left join data_coverage as c on d.dataset = c.dataset
