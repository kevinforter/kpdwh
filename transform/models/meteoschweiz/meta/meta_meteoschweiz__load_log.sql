{{ config(materialized='incremental', incremental_strategy='merge', unique_key='_key', full_refresh=false) }}

-- Ladeprotokoll: jede Datei, die Dagster ins Landing geschrieben hat (Name, Grösse, Zeit). Bleibt erhalten,
-- auch wenn landing_archive die Dateien nach 30 Tagen wegräumt.

{{ landing_file_log('raw_meteoschweiz', ['smn_meta_landing', 'smn_data_landing', 'smn_precip_meta_landing', 'smn_precip_data_landing']) }}
