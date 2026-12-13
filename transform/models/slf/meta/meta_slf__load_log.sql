{{ config(materialized='incremental', incremental_strategy='merge', unique_key='_key', full_refresh=false) }}

-- Ladeprotokoll: jede Datei, die Dagster ins Landing raw_slf geschrieben hat.

{{ landing_file_log('raw_slf', ['stations_landing', 'live_measurements_landing', 'bulletin_landing', 'imis_archive_landing', 'study_plot_archive_landing', 'avalanche_accidents_landing']) }}
