-- Warnregionen laut Bulletin (ID wie CH-1111) mit dem jüngsten Namen. Polygone folgen später aus dem GeoJSON.

select
    region_id,
    max_by(region_name, publication_ts) as region_name,
    min(forecast_date) as first_forecast_date,
    max(forecast_date) as last_forecast_date
from {{ ref('ods_slf__bulletin_danger_rating') }}
where region_id is not null
group by region_id
