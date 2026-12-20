select
    p._key,
    p.incident_key,
    i.incident_date,
    p.problem_rank,
    p.problem_type,
    p.aspects,
    p.elevation_lower_bound_m,
    p.elevation_upper_bound_m,
    p.is_relevant_problem
from {{ ref('ods_euregio__incident_avalanche_problem') }} as p
inner join {{ ref('ods_euregio__incident') }} as i using (incident_key)
