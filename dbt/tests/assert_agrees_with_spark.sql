-- THE POINT OF STEP 11.
--
-- The same gold table, computed twice -- once by a PySpark DataFrame chain, once by the
-- SQL in `daily_station_metrics.sql` -- and compared row for row, column for column.
--
-- A dbt test passes when it returns **zero rows**, so this selects every disagreement.
-- Any row here is two engines reading the same silver and producing different gold, and
-- that is worth stopping for.
--
-- Why a FULL OUTER JOIN rather than an inner one: a (station, day) present in one and
-- missing from the other is the most serious disagreement possible, and an inner join
-- deletes precisely those rows. The test would then be most confident when the two
-- implementations had diverged most. Same reasoning as `reconcile`.
--
-- `is distinct from` rather than `<>`: null <> null is null, not true, so a plain
-- inequality quietly ignores every row where one side is null -- which is exactly the
-- station whose readings were all invalid. `is distinct from` treats null as a value.
--
-- **Floats are compared with a tolerance, integers exactly.** The first version of this
-- test demanded bit-identical doubles and failed on 10 of 16 rows:
--
--     dbt  -5.118613138686134        spark  -5.1186131386861335
--     dbt   3.284712553593656        spark   3.2847125535936588
--
-- Every count, every min, every max and every percentage matched. Only `avg_temp_c`
-- differed, in the 16th significant digit, because IEEE 754 addition is not associative
-- and the two engines sum ~22,000 doubles in different orders. `min` and `max` are
-- order-independent and match exactly; `avg` and `sum` are not and never will.
--
-- Two engines will essentially never agree bit-for-bit on a floating-point aggregate.
-- Demanding that they do is a test that fails for a reason having nothing to do with the
-- logic it claims to check -- so it is the assertion that was wrong, not the models.
--
-- 1e-9 is far tighter than any difference that could come from a real logic error (a
-- wrong filter moves an average by whole degrees) and far looser than accumulated
-- rounding over tens of thousands of rows.

with dbt_gold as (
    select * from {{ ref('daily_station_metrics') }}
),

spark_gold as (
    select * from delta_scan('{{ var("lake") }}/gold/daily_station_metrics')
),

compared as (
    select
        coalesce(d.station_id, s.station_id) as station_id,
        coalesce(d.dt, s.dt)                 as dt,
        d.station_id is null                 as missing_from_dbt,
        s.station_id is null                 as missing_from_spark,
        -- order-independent, so exact equality is fair
        d.min_temp_c       is distinct from s.min_temp_c       as min_temp_differs,
        d.max_temp_c       is distinct from s.max_temp_c       as max_temp_differs,
        d.max_wind_ms      is distinct from s.max_wind_ms      as max_wind_differs,
        -- integers: exact, always
        d.reading_count    is distinct from s.reading_count    as reading_count_differs,
        d.valid_count      is distinct from s.valid_count      as valid_count_differs,
        d.completeness_pct is distinct from s.completeness_pct as completeness_differs,
        -- order-dependent floating point: tolerance, and null-safe on both sides
        (d.avg_temp_c is null) <> (s.avg_temp_c is null)
          or abs(coalesce(d.avg_temp_c, 0) - coalesce(s.avg_temp_c, 0)) > 1e-9
                                                             as avg_temp_differs,
        (d.total_precip_mm is null) <> (s.total_precip_mm is null)
          or abs(coalesce(d.total_precip_mm, 0) - coalesce(s.total_precip_mm, 0)) > 1e-9
                                                             as total_precip_differs
    from dbt_gold d
    full outer join spark_gold s
        on d.station_id = s.station_id and d.dt = s.dt
)

select *
from compared
where missing_from_dbt
   or missing_from_spark
   or min_temp_differs
   or max_temp_differs
   or avg_temp_differs
   or max_wind_differs
   or reading_count_differs
   or valid_count_differs
   or completeness_differs
   or total_precip_differs
