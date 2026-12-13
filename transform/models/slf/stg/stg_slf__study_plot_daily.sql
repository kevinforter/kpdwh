-- Manuelle Messfelder (Beobachter, Morgenmessung): HS, HN_1D, HNW_1D.
-- Quellen: Archiv all-stations.csv (ganze Reihe, wöchentlich) und Live-API study-plot/measurements (24 h).

with records as (
    select 'archive' as source, *
    from ({{ csv_records(landing_path('raw_slf', 'study_plot_archive_landing', 'study_plot_measurements', '*.csv'), '(^|[,;"])station_code([,;"]|$)') }})
    union all
    select 'live_api' as source, *
    from ({{ json_records(landing_path('raw_slf', 'live_measurements_landing', 'study_plot_measurements_24h', '*.json')) }})
),

typed as (
    select
        source,
        upper({{ rv('station_code') }}) as station_code,
        to_date({{ to_ts(rv('measure_date')) }}) as measure_date,
        {{ rv('hyear') }} as hyear,
        {{ to_num(rv('hs')) }} as hs_cm,
        {{ to_num(rv('hn_1d')) }} as hn_1d_cm,
        {{ to_num(rv('hnw_1d')) }} as hnw_1d_mm,
        _source_file,
        _load_date
    from records
)

select
    {{ surrogate_key(['station_code', 'measure_date']) }} as _key,
    *,
    current_timestamp() as _loaded_at
from typed
where station_code is not null and measure_date is not null
qualify row_number() over (
    partition by station_code, measure_date
    order by _load_date desc, case when hs_cm is null and hn_1d_cm is null and hnw_1d_mm is null then 1 else 0 end, case source when 'archive' then 0 else 1 end, _source_file desc
) = 1
