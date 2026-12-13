{{ config(liquid_clustered_by=['station_code', 'measure_ts']) }}

-- IMIS-Messwerte im Langformat (Station, Zeitpunkt UTC, Parameter, Wert): Halbstundenwerte (TA_30MIN_MEAN, HS, VW_30MIN_MAX …)
-- und Niederschlag. Quellen: Live-API (24 h, täglich) und optional das Archiv by_station (Var slf_include_imis_by_station).
-- Weil die Live-API nur 24 h liefert, entsteht die Historie hier über die täglichen Läufe.

with records as (
    select 'live_api' as source, *
    from ({{ json_records(landing_path('raw_slf', 'live_measurements_landing', 'imis_measurements_24h', '*.json')) }})
    union all
    select 'live_api' as source, *
    from ({{ json_records(landing_path('raw_slf', 'live_measurements_landing', 'imis_precipitation_24h', '*.json')) }})
    {%- if var('slf_include_imis_by_station') %}
    union all
    select 'archive' as source, *
    from ({{ csv_records(landing_path('raw_slf', 'imis_archive_landing', 'imis_by_station', '*.csv'), '(^|[,;"])station_code([,;"]|$)') }})
    {%- endif %}
),

long as (
    select
        source,
        upper({{ rv('station_code') }}) as station_code,
        {{ to_ts(rv('measure_date')) }} as measure_ts,
        parameter,
        {{ to_num('raw_value') }} as value,
        regexp_extract(_source_file, '/landing/([^/]+)/load_date=', 1) as dataset,
        _source_file,
        _load_date
    from records
    lateral view explode(
        map_filter(r, (k, v) -> k not in ('station_code', 'measure_date', 'hyear') and v is not null)
    ) p as parameter, raw_value
)

select
    {{ surrogate_key(['station_code', 'measure_ts', 'parameter']) }} as _key,
    *,
    current_timestamp() as _loaded_at
from long
where station_code is not null and measure_ts is not null and value is not null
qualify row_number() over (
    partition by station_code, measure_ts, parameter
    order by _load_date desc, case source when 'archive' then 0 else 1 end, _source_file desc
) = 1
