{{ config(materialized='view') }}

-- Weitergabe-Schnittstelle: nur Zeilen mit offener Lizenz (heute SLF CC BY 4.0 und Euregio ab 1.10.2026), mit
-- Lizenz und Quellenangabe pro Zeile. Nur diese View geht nach aussen (z. B. in die Serving-DB).
select
    accident_key,
    source,
    source_accident_id,
    accident_date,
    season_year,
    season,
    country,
    region_code,
    region_name,
    location,
    latitude,
    longitude,
    h3_cell_r8,
    elevation_m,
    aspect,
    incline_deg,
    danger_level,
    avalanche_type,
    avalanche_size_class,
    trigger,
    activity,
    number_caught,
    number_fully_buried,
    number_dead,
    number_injured,
    is_fatal,
    coverage_scope,
    license,
    attribution,
    source_url
from {{ ref('mart_lawinenunfaelle__fct_avalanche_accident') }}
where is_shareable
