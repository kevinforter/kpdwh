-- Ein Eintrag pro Parameterkürzel (die beiden Netze teilen sich die Kürzel, smn hat Vorrang).

select
    parameter,
    description_de,
    description_en,
    group_de,
    group_en,
    granularity,
    decimals,
    datatype,
    unit
from {{ ref('stg_meteoschweiz__parameters') }}
qualify row_number() over (partition by parameter order by case network when 'smn' then 0 else 1 end) = 1
