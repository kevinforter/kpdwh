{{ config(liquid_clustered_by=['station_abbr', 'measure_date']) }}

-- Tageswerte im Langformat: eine Zeile pro Station, Tag und Parameter.
-- Quelle: ogd-smn[-precip]_<station>_d_recent.csv und …_d_historical.csv (Backfill), «;», Zeit «dd.MM.yyyy HH:mm» UTC.
-- Die Spalten unterscheiden sich je nach Station; das Langformat fängt das ab (csv_records liest über die Kopfzeile).
-- Doppelte Werte (recent jeden Tag neu, historical überlappt) -> jüngste Ladung gewinnt, bei gleicher Ladung historical.

with records as (
    select 'smn' as network, *
    from ({{ csv_records(landing_path('raw_meteoschweiz', 'smn_data_landing', 'smn_d_*', '*.csv'), '^station_abbr;', sep=';') }})
    union all
    select 'smn_precip' as network, *
    from ({{ csv_records(landing_path('raw_meteoschweiz', 'smn_precip_data_landing', 'smn_precip_d_*', '*.csv'), '^station_abbr;', sep=';') }})
),

long as (
    select
        network,
        upper({{ rv('station_abbr') }}) as station_abbr,
        to_date({{ to_ts(rv('reference_timestamp'), 'dd.MM.yyyy HH:mm') }}) as measure_date,
        parameter,
        {{ to_num('raw_value') }} as value,
        regexp_extract(_source_file, '/landing/([^/]+)/load_date=', 1) as dataset,
        _source_file,
        _load_date
    from records
    lateral view explode(
        map_filter(r, (k, v) -> k not in ('station_abbr', 'reference_timestamp') and v is not null)
    ) p as parameter, raw_value
)

select
    {{ surrogate_key(['network', 'station_abbr', 'measure_date', 'parameter']) }} as _key,
    *,
    current_timestamp() as _loaded_at
from long
where station_abbr is not null and measure_date is not null and value is not null
qualify row_number() over (
    partition by network, station_abbr, measure_date, parameter
    order by _load_date desc, case when dataset like '%historical' then 0 else 1 end, _source_file desc
) = 1
