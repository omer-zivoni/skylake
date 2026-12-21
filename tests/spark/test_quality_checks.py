"""Specification for the gold quality checks.

Two things every check here is tested for:

1. It fires when it should.
2. **It does not fire when it should not.** A check that always fails gets disabled
   within a week, and a disabled check is worse than no check because everyone believes
   it is running.

And one property that INCIDENTS §6 is about: each test constructs data where the check
could genuinely go either way. An assertion whose environment cannot produce a failure
is decoration.
"""

from __future__ import annotations

from datetime import date

import pytest

from skylake.quality.checks import (
    ERROR,
    WARN,
    check_completeness,
    check_no_null_keys,
    check_temperature_ordering,
    check_unique_key,
    check_volume_change,
)

pytestmark = pytest.mark.spark

DT = date(2026, 7, 15)

GOLD_SCHEMA = (
    "station_id STRING, dt DATE, min_temp_c DOUBLE, max_temp_c DOUBLE, "
    "avg_temp_c DOUBLE, max_wind_ms DOUBLE, total_precip_mm DOUBLE, "
    "reading_count BIGINT, valid_count BIGINT, completeness_pct DOUBLE"
)


def gold(spark, rows):
    """rows: (station, min, avg, max, reading_count, valid_count)"""
    return spark.createDataFrame(
        [
            (s, DT, lo, hi, avg, 5.0, 2.0, total, valid, round(100.0 * valid / total, 1))
            for s, lo, avg, hi, total, valid in rows
        ],
        GOLD_SCHEMA,
    )


HEALTHY = [("A", 10.0, 15.0, 20.0, 100, 98), ("B", 5.0, 8.0, 12.0, 100, 99)]


# --- check_unique_key -------------------------------------------------------------


def test_unique_key_passes_on_one_row_per_station(spark):
    assert check_unique_key(gold(spark, HEALTHY)).passed


def test_unique_key_fails_on_a_repeated_station_and_day(spark):
    """A duplicate here means the Mongo upsert overwrites instead of inserting, and one
    of the two rows disappears with nothing reporting it."""
    rows = HEALTHY + [("A", 1.0, 2.0, 3.0, 100, 100)]
    result = check_unique_key(gold(spark, rows))
    assert not result.passed
    assert result.severity == ERROR
    assert result.blocking


def test_the_same_station_on_different_days_is_not_a_duplicate(spark):
    one = gold(spark, [("A", 10.0, 15.0, 20.0, 100, 98)])
    other = one.withColumn("dt", one.dt + 1)
    assert check_unique_key(one.union(other)).passed


# --- check_temperature_ordering ---------------------------------------------------


def test_ordering_passes_when_min_le_avg_le_max(spark):
    assert check_temperature_ordering(gold(spark, HEALTHY)).passed


def test_ordering_fails_when_min_exceeds_max(spark):
    """Impossible unless something upstream is broken -- a mis-aliased aggregate, a bad
    join, two columns swapped in a refactor."""
    result = check_temperature_ordering(gold(spark, [("A", 30.0, 15.0, 10.0, 100, 98)]))
    assert not result.passed
    assert result.blocking


def test_ordering_fails_when_the_average_sits_outside_the_range(spark):
    result = check_temperature_ordering(gold(spark, [("A", 10.0, 99.0, 20.0, 100, 98)]))
    assert not result.passed


def test_a_station_with_null_aggregates_is_not_a_violation(spark):
    """All readings invalid means null min/avg/max. Null comparisons are null, not
    false -- the row is unknown, not wrong, and `completeness_pct = 0` is where that
    station gets reported."""
    df = spark.createDataFrame([("A", DT, None, None, None, None, None, 100, 0, 0.0)], GOLD_SCHEMA)
    assert check_temperature_ordering(df).passed


def test_equal_values_are_allowed(spark):
    """A station with one valid reading has min == avg == max. Not a violation."""
    assert check_temperature_ordering(gold(spark, [("A", 12.0, 12.0, 12.0, 100, 1)])).passed


# --- check_completeness -----------------------------------------------------------


def test_completeness_passes_on_a_healthy_day(spark):
    assert check_completeness(gold(spark, HEALTHY)).passed


def test_completeness_fails_when_a_station_is_mostly_unusable(spark):
    """Without this, a station with 31% usable data publishes a daily average that looks
    exactly as authoritative as a healthy one."""
    rows = HEALTHY + [("C", 10.0, 15.0, 20.0, 100, 31)]
    result = check_completeness(gold(spark, rows))
    assert not result.passed
    assert result.blocking


def test_completeness_names_the_worst_station(spark):
    """'2 stations below 95%' prompts a second question. Naming the station does not."""
    rows = HEALTHY + [("C", 10.0, 15.0, 20.0, 100, 31), ("D", 10.0, 15.0, 20.0, 100, 80)]
    detail = check_completeness(gold(spark, rows)).detail
    assert "C" in detail and "31" in detail


def test_the_threshold_is_configurable(spark):
    rows = [("A", 10.0, 15.0, 20.0, 100, 90)]
    assert not check_completeness(gold(spark, rows), minimum_pct=95.0).passed
    assert check_completeness(gold(spark, rows), minimum_pct=80.0).passed


# --- check_volume_change ----------------------------------------------------------


def test_volume_passes_when_the_day_looks_like_yesterday(spark):
    today = gold(spark, HEALTHY)
    assert check_volume_change(today, today).passed


def test_volume_warns_when_half_the_readings_vanish(spark):
    """Every surviving row can be perfectly valid while half the data is missing. No
    range check sees this."""
    yesterday = gold(spark, HEALTHY)
    today = gold(spark, [("A", 10.0, 15.0, 20.0, 20, 20)])
    result = check_volume_change(today, yesterday)
    assert not result.passed
    assert result.severity == WARN
    assert not result.blocking, "a volume swing informs; it must not block publication"


def test_volume_passes_when_there_is_no_previous_day(spark):
    """The first day ever processed has nothing to compare against. Not a failure."""
    result = check_volume_change(gold(spark, HEALTHY), None)
    assert result.passed
    assert "no previous" in result.detail.lower() or "first" in result.detail.lower()


def test_volume_tolerates_a_modest_change(spark):
    yesterday = gold(spark, [("A", 10.0, 15.0, 20.0, 100, 100)])
    today = gold(spark, [("A", 10.0, 15.0, 20.0, 120, 120)])
    assert check_volume_change(today, yesterday).passed


# --- the worked example, pinned so it cannot drift --------------------------------


def test_no_null_keys_passes_on_healthy_data(spark):
    assert check_no_null_keys(gold(spark, HEALTHY)).passed


def test_no_null_keys_fails_and_counts(spark):
    df = spark.createDataFrame([(None, DT, 1.0, 2.0, 1.5, 1.0, 0.0, 10, 10, 100.0)], GOLD_SCHEMA)
    result = check_no_null_keys(df)
    assert not result.passed
    assert "1" in result.detail
