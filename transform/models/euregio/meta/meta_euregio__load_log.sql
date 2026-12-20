{{ config(materialized='incremental', incremental_strategy='merge', unique_key='_key', full_refresh=false) }}

-- Ladeprotokoll: jede Datei, die Dagster ins Landing raw_euregio geschrieben hat.

{{ landing_file_log('raw_euregio', ['incidents_landing']) }}
