-- Mittelpunkt pro Gemeinde, wie sie in den ANENA-Dateien heissen kann: amtliche Namen (Seed commune) plus
-- abweichende Schreibweisen, Orte und Skigebiete (Seed commune_alias). commune_key ist der Join-Schlüssel.

with official as (
    select
        departement,
        {{ commune_key('commune') }} as commune_key,
        insee_code,
        commune,
        commune_type,
        latitude,
        longitude
    from {{ ref('anena__commune') }}
)

select departement, commune_key, insee_code, commune, commune_type, latitude, longitude, false as is_alias
from official

union all

select
    a.departement,
    {{ commune_key('a.commune_source') }} as commune_key,
    o.insee_code,
    o.commune,
    o.commune_type,
    o.latitude,
    o.longitude,
    true as is_alias
from {{ ref('anena__commune_alias') }} as a
inner join official as o
    on o.departement = a.target_departement
   and o.commune_key = {{ commune_key('a.target_commune') }}
