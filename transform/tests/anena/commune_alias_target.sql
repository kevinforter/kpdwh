{{ config(severity='error') }}
-- Jede Zuordnung im Seed commune_alias muss auf eine Gemeinde im Seed commune zeigen (Tippfehler im Ziel).
select a.*
from {{ ref('anena__commune_alias') }} as a
left join {{ ref('ods_anena__commune_location') }} as l
    on l.departement = a.departement
   and l.commune_key = {{ commune_key('a.commune_source') }}
where l.commune_key is null
