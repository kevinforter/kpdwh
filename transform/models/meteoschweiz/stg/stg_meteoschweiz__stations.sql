-- Stationsstammdaten beider Messnetze (SwissMetNet, Niederschlagsmessnetz), jüngster Stand pro Station.
-- Liest nur die jüngste Partition (jede Ladung enthält den ganzen Stand).
-- Quelle: ogd-smn[-precip]_meta_stations.csv, Windows-1252 (gelesen als ISO-8859-1, Spark kennt kein windows-1252), Trennzeichen «;».

with records as (
    select 'smn' as network, *
    from ({{ csv_records_native(latest_partition('raw_meteoschweiz', 'smn_meta_landing', 'smn_meta') ~ '/*_meta_stations.csv', sep=';', encoding='ISO-8859-1') }})
    union all
    select 'smn_precip' as network, *
    from ({{ csv_records_native(latest_partition('raw_meteoschweiz', 'smn_precip_meta_landing', 'smn_precip_meta') ~ '/*_meta_stations.csv', sep=';', encoding='ISO-8859-1') }})
),

typed as (
    select
        network,
        upper({{ rv('station_abbr') }}) as station_abbr,
        {{ rv('station_name') }} as station_name,
        {{ rv('station_canton') }} as canton,
        {{ rv('station_wigos_id') }} as wigos_id,
        {{ rv('station_type_de') }} as station_type_de,
        {{ rv('station_type_en') }} as station_type_en,
        {{ rv('station_dataowner') }} as data_owner,
        try_to_date({{ rv('station_data_since') }}, 'dd.MM.yyyy') as data_since,
        {{ to_num(rv('station_height_masl')) }} as height_masl,
        {{ to_num(rv('station_height_barometer_masl')) }} as height_barometer_masl,
        {{ to_num(rv('station_coordinates_lv95_east')) }} as lv95_east,
        {{ to_num(rv('station_coordinates_lv95_north')) }} as lv95_north,
        {{ to_num(rv('station_coordinates_wgs84_lat')) }} as latitude,
        {{ to_num(rv('station_coordinates_wgs84_lon')) }} as longitude,
        {{ rv('station_exposition_de') }} as exposition_de,
        {{ rv('station_exposition_en') }} as exposition_en,
        {{ rv('station_url_de') }} as url_de,
        _source_file,
        _load_date
    from records
)

select
    {{ surrogate_key(['network', 'station_abbr']) }} as _key,
    *,
    current_timestamp() as _loaded_at
from typed
where station_abbr is not null
qualify row_number() over (partition by network, station_abbr order by _load_date desc, _source_file desc) = 1
