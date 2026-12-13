-- IMIS-Stationen und manuelle Messfelder (stations.csv), jüngster Stand pro Station.
-- Spalten laut SLF: network, station_code, label, active, lon, lat, elevation, canton_code, type (an echter Datei prüfen).

with records as (
    select 'imis' as station_network, *
    from ({{ csv_records(landing_path('raw_slf', 'stations_landing', 'imis_stations', '*.csv'), '(^|[,;"])station_code([,;"]|$)') }})
    union all
    select 'study_plot' as station_network, *
    from ({{ csv_records(landing_path('raw_slf', 'stations_landing', 'study_plot_stations', '*.csv'), '(^|[,;"])station_code([,;"]|$)') }})
),

typed as (
    select
        station_network,
        upper({{ rv(['station_code', 'code']) }}) as station_code,
        {{ rv(['label', 'station_name', 'name']) }} as label,
        {{ rv('network') }} as network_raw,
        {{ rv(['type', 'station_type']) }} as station_type,
        upper({{ rv(['canton_code', 'canton']) }}) as canton,
        {{ rv(['country_code', 'country']) }} as country,
        try_cast(lower({{ rv(['active', 'activte']) }}) as boolean) as is_active,
        {{ to_num(rv(['lon', 'longitude'])) }} as longitude,
        {{ to_num(rv(['lat', 'latitude'])) }} as latitude,
        {{ to_num(rv(['elevation', 'altitude'])) }} as elevation_m,
        to_json(r) as record,
        _source_file,
        _load_date
    from records
)

select
    {{ surrogate_key(['station_network', 'station_code']) }} as _key,
    *,
    current_timestamp() as _loaded_at
from typed
where station_code is not null
qualify row_number() over (partition by station_network, station_code order by _load_date desc, _source_file desc) = 1
