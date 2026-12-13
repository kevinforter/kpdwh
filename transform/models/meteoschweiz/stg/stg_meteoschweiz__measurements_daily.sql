{{ config(liquid_clustered_by=['station_abbr', 'measure_date']) }}

-- Tageswerte im Langformat: eine Zeile pro Station, Tag und Parameter.
-- Quelle: ogd-smn[-precip]_<station>_d_recent.csv, «;», Zeit «dd.MM.yyyy HH:mm» UTC.
-- Jede recent-Datei enthält den ganzen Stand seit 1.1., darum liest jeder Lauf nur die jüngste Partition
-- (rund 300 kleine Dateien). Die Historie (…_d_historical) kommt in Batches über die run-operation
-- backfill_meteoschweiz_historical bzw. den Dagster-Job meteoschweiz_historical_backfill_job dazu.
-- Gemergt wird über _key; bestehende Historie bleibt erhalten (full_refresh: false).

{{ meteoschweiz_daily_select([
    ('smn', latest_partition('raw_meteoschweiz', 'smn_data_landing', 'smn_d_recent') ~ '/*.csv'),
    ('smn_precip', latest_partition('raw_meteoschweiz', 'smn_precip_data_landing', 'smn_precip_d_recent') ~ '/*.csv'),
]) }}
