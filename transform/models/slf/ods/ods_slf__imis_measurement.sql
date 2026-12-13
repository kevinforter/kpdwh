{{ config(materialized='view') }}

-- IMIS-Messwerte im Langformat mit station_key (View auf stg, die Historie liegt dort).

select
    _key,
    {{ surrogate_key(["'imis'", 'station_code']) }} as station_key,
    station_code,
    measure_ts,
    to_date(measure_ts) as measure_date,
    parameter,
    value,
    dataset,
    _loaded_at
from {{ ref('stg_slf__imis_measurements') }}
