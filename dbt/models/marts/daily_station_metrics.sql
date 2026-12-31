-- The gold table, in SQL.
--
-- The same aggregation as `skylake.batch.transforms.daily_metrics`, written declaratively
-- instead of as a DataFrame chain. The point of this step is the comparison, so the two
-- have to produce *identical* rows -- `tests/assert_agrees_with_spark.sql` checks every
-- column of every row: exact on the integers, to within 1e-9 on the float sums. That
-- tolerance is not slack, it is the point of INCIDENTS 10 -- IEEE 754 addition is not
-- associative, so two engines summing the same values in a different order disagree in
-- the 16th digit and both are right.
--
-- Columns, and the one rule that matters:
--
--   station_id        }
--   dt                } the key
--   min_temp_c        }
--   max_temp_c        } over VALID readings only
--   avg_temp_c        }
--   max_wind_ms       }
--   total_precip_mm   }
--   reading_count     every row for that station and day
--   valid_count       how many were usable
--   completeness_pct  100 * valid / reading, rounded to 1 decimal place
--
-- **Aggregate the valid rows; count all of them.** Filtering invalid rows out in a WHERE
-- clause would shrink reading_count too, and a station reporting pure nonsense would then
-- report 100% completeness -- numerator and denominator vanishing together.
--
-- `case when is_valid then temp_c end` is what implements that: null for invalid rows,
-- and SQL aggregates skip nulls, so one expression excludes them from the averages while
-- `count(*)` alongside it still counts every row. Exactly the F.when trick in the
-- PySpark version, which is the point -- the two have to agree.

select
    station_id, dt,
    min(case when is_valid then temp_c end) as min_temp_c,
    max(case when is_valid then temp_c end) as max_temp_c,
    avg(case when is_valid then temp_c end) as avg_temp_c,
    max(case when is_valid then wind_speed_ms end) as max_wind_ms,
    sum(case when is_valid then precip_mm end) as total_precip_mm,
    count(*) as reading_count,
    count(case when is_valid then 1 end) as valid_count,
    -- 100.0, not 100: DuckDB's `/` is float division so either works here, but in
    -- Postgres or Hive `100 * 98 / 100` is integer division and silently truncates.
    -- The PySpark version uses 100.0; a model whose whole purpose is to agree with it
    -- should not differ on a detail that only happens to be harmless in this engine.
    round(100.0 * count(case when is_valid then 1 end) / count(*), 1) as completeness_pct
from {{ ref('stg_silver') }}
group by station_id, dt
