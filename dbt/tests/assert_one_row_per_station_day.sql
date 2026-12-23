-- (station_id, dt) must be unique. Dependency-free equivalent of
-- dbt_utils.unique_combination_of_columns, and the same rule check_unique_key enforces
-- in the Python quality gate.

select station_id, dt, count(*) as rows
from {{ ref('daily_station_metrics') }}
group by station_id, dt
having count(*) > 1
