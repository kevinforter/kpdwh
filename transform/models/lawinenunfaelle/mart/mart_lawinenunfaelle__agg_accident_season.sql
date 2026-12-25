-- Unfälle pro Quelle und Saison mit Abdeckung. coverage_scope gehört zu jedem Ländervergleich: fatal_only-Saisons
-- nur mit fatal_* vergleichen, reported (Tirol) ist eine Untergrenze.
select
    source,
    country,
    season_year,
    season,
    coverage_scope,
    count(*) as accidents,
    count_if(is_fatal) as fatal_accidents,
    sum(coalesce(number_dead, 0)) as dead,
    sum(number_caught) as caught,
    sum(number_fully_buried) as fully_buried,
    round(avg(case when latitude is not null and coalesce(location_quality, '') <> 'commune_centre' then 1.0 else 0.0 end), 3) as share_with_coordinates,
    count_if(is_shareable) as shareable_accidents
from {{ ref('ods_lawinenunfaelle__accident') }}
group by all
