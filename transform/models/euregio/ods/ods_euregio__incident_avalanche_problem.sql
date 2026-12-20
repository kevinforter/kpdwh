-- Lawinenprobleme pro Ereignis (avalancheProblems), eine Zeile pro Problem.

select
    {{ surrogate_key(['i._key', 'p.pos']) }} as _key,
    i._key as incident_key,
    p.pos + 1 as problem_rank,
    p.problem.problemType as problem_type,
    p.problem.aspects as aspects,
    try_cast(p.problem.elevationLowerBound as int) as elevation_lower_bound_m,
    try_cast(p.problem.elevationUpperBound as int) as elevation_upper_bound_m,
    p.problem.problemType = i.relevant_avalanche_problem as is_relevant_problem
from {{ ref('stg_euregio__incidents') }} as i
lateral view posexplode(i.avalanche_problems) p as pos, problem
