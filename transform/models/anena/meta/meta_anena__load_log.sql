{{ config(materialized='incremental', incremental_strategy='merge', unique_key='_key', full_refresh=false) }}

-- Ladeprotokoll: jede Datei, die Dagster ins Landing raw_anena geschrieben hat.

{{ landing_file_log('raw_anena', ['accidents_landing']) }}
