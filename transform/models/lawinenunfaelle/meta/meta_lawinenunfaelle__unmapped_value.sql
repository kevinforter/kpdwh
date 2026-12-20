-- Quellcodes ohne Eintrag im Seed value_map (Spalte im Mart dann NULL). Neue Codes in
-- transform/seeds/lawinenunfaelle/lawinenunfaelle__value_map.csv nachtragen und `dbt seed` laufen lassen.
{% for attr in ['activity', 'trigger', 'avalanche_type'] %}
select '{{ attr }}' as attribute, source, {{ attr }}_source_value as source_value, count(*) as accidents
from {{ ref('ods_lawinenunfaelle__accident') }}
where {{ attr }} is null and {{ attr }}_source_value is not null
group by all
{% if not loop.last %}union all{% endif %}
{% endfor %}
