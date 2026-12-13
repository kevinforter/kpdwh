{{
    config(
        materialized='incremental',
        incremental_strategy='merge',
        unique_key='_key',
        liquid_clustered_by=['station_key', 'measure_date']
    )
}}

-- Tageswetter pro Station, breit: die wichtigsten Parameter als Spalten (SQL im Makro
-- meteoschweiz_weather_daily_select, das auch der Historien-Backfill nutzt). Weitere Parameter bleiben in
-- ods.measurement_daily (Langformat). Inkrementell: nur Station-Tage, die seit dem letzten Lauf neu/geändert sind.

{{ meteoschweiz_weather_daily_select(this if is_incremental() else none) }}
