-- Warnt bei Gemeindenamen ohne Zuordnung: im Seed commune_alias ergänzen. Offen bleiben dürfen mehrdeutige Namen
-- (Gouaux, Serre Chevalier, Praz De Lys Sommand) und unbekannte Orte (Campcella, Aigue D'orcière, La Vigerie).
select departement, commune, count(*) as accidents
from {{ ref('mart_anena__fct_avalanche_accident') }}
where insee_code is null
  and commune is not null
  and commune not in (
      'Gouaux', 'Serre Chevalier', 'Praz De Lys Sommand', 'Campcella', 'Aigue D\'orcière', 'La Vigerie',
      'Pourcharesse (lozère)'
  )
group by departement, commune
