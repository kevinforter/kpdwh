{{ config(severity='error') }}
-- Ein Gemeindename darf pro Département nur einmal vorkommen, sonst verdoppelt der Join Unfälle.
select departement, commune_key, count(*) as n
from {{ ref('ods_anena__commune_location') }}
group by departement, commune_key
having count(*) > 1
