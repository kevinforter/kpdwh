-- Tageswerte Schnee aus beiden Netzen in einer Struktur: IMIS (modelliert) und Messfelder (manuell).

select
    {{ surrogate_key(["'imis'", 'station_code']) }} as station_key,
    'imis' as station_network,
    station_code,
    measure_date,
    hyear,
    hs_cm,
    hn_1d_cm,
    cast(null as double) as hnw_1d_mm,
    'snowpack_model' as method,
    _loaded_at
from {{ ref('stg_slf__imis_daily_snow') }}

union all

select
    {{ surrogate_key(["'study_plot'", 'station_code']) }} as station_key,
    'study_plot' as station_network,
    station_code,
    measure_date,
    hyear,
    hs_cm,
    hn_1d_cm,
    hnw_1d_mm,
    'manual' as method,
    _loaded_at
from {{ ref('stg_slf__study_plot_daily') }}
