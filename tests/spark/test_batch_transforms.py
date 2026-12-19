"""Specification for the batch layer.

Three transformations, and one theme running through all of them: **the batch layer
must be reproducible**. Running it twice over the same input has to produce the same
output, byte for byte, or the backfill in Step 5 is not idempotent and re-running a
broken day becomes a gamble rather than a fix.
"""

from __future__ import annotations

from datetime import date, datetime, timedelta, timezone

import pytest

from skylake.batch.transforms import daily_metrics, deduplicate, flag_quality

pytestmark = pytest.mark.spark

T = datetime(2026, 7, 15, 12, 0, tzinfo=timezone.utc)
DT = date(2026, 7, 15)

BRONZE_SCHEMA = (
    "station_id STRING, observed_at TIMESTAMP, temp_c DOUBLE, humidity_pct DOUBLE, "
    "wind_speed_ms DOUBLE, pressure_hpa DOUBLE, precip_mm DOUBLE, "
    "kafka_offset BIGINT, dt DATE"
)


def bronze(spark, rows):
    """rows: (station, minute_offset, temp_c, kafka_offset) -- the rest is sane."""
    return spark.createDataFrame(
        [(s, T + timedelta(minutes=m), t, 60.0, 3.0, 1013.0, 0.5, o, DT) for s, m, t, o in rows],
        BRONZE_SCHEMA,
    )


# --- deduplicate ------------------------------------------------------------------


def test_a_duplicate_observation_becomes_one_row(spark):
    df = bronze(spark, [("A", 0, 10.0, 100), ("A", 0, 10.0, 101)])
    assert deduplicate(df).count() == 1


def test_distinct_timestamps_are_not_duplicates(spark):
    """Observations one millisecond apart are two readings, not one.

    The bug this guards against is real: at second precision a station producing faster
    than 1/sec collides on the key, and de-duplication deletes legitimate data. See
    docs/DECISIONS.md §5 -- it destroyed 57% of the rows before it was caught.
    """
    df = spark.createDataFrame(
        [
            ("A", T, 10.0, 60.0, 3.0, 1013.0, 0.5, 100, DT),
            ("A", T + timedelta(milliseconds=1), 11.0, 60.0, 3.0, 1013.0, 0.5, 101, DT),
        ],
        BRONZE_SCHEMA,
    )
    assert deduplicate(df).count() == 2


def test_the_same_timestamp_at_different_stations_is_not_a_duplicate(spark):
    df = bronze(spark, [("A", 0, 10.0, 100), ("B", 0, 20.0, 101)])
    assert deduplicate(df).count() == 2


def test_the_first_arrival_wins_deterministically(spark):
    """Reproducibility, not correctness-of-choice.

    dropDuplicates would also return one row, but makes no promise about *which*. Two
    runs over the same input could then disagree, and an idempotent backfill would be
    impossible to guarantee. Ordering by kafka_offset pins it.
    """
    df = bronze(spark, [("A", 0, 99.0, 500), ("A", 0, 10.0, 100)])
    (row,) = deduplicate(df).collect()
    assert row.temp_c == 10.0, "the lower kafka_offset must win"


def test_it_is_stable_across_runs(spark):
    df = bronze(spark, [("A", 0, 1.0, 300), ("A", 0, 2.0, 100), ("A", 0, 3.0, 200)])
    first = [r.temp_c for r in deduplicate(df).collect()]
    second = [r.temp_c for r in deduplicate(df).collect()]
    assert first == second == [2.0]


def test_no_helper_columns_leak_into_silver(spark):
    df = bronze(spark, [("A", 0, 10.0, 100)])
    assert set(deduplicate(df).columns) == set(df.columns)


# --- flag_quality -----------------------------------------------------------------


def test_a_sane_reading_is_valid(spark):
    (row,) = flag_quality(bronze(spark, [("A", 0, 21.0, 100)])).collect()
    assert row.is_valid is True
    assert row.quality_flag is None


def test_an_impossible_temperature_is_flagged_not_dropped(spark):
    """Silver keeps the evidence. Delete it and a faulty station just looks quiet."""
    rows = flag_quality(bronze(spark, [("A", 0, 999.0, 100)])).collect()
    assert len(rows) == 1, "the row must survive"
    assert rows[0].is_valid is False
    assert rows[0].quality_flag == "temp_c_out_of_range"


def test_the_flag_names_the_failing_sensor(spark):
    """An alert that says 'something is wrong' sends nobody anywhere useful."""
    df = spark.createDataFrame([("A", T, 21.0, 60.0, 3.0, 5000.0, 0.5, 100, DT)], BRONZE_SCHEMA)
    (row,) = flag_quality(df).collect()
    assert row.quality_flag == "pressure_hpa_out_of_range"


@pytest.mark.parametrize("temp", [-90.0, 60.0, 0.0])
def test_the_boundaries_are_inclusive(spark, temp):
    (row,) = flag_quality(bronze(spark, [("A", 0, temp, 100)])).collect()
    assert row.is_valid is True


def test_a_null_measurement_is_absent_not_invalid(spark):
    """Null means 'not reported'. Treating it as a fault would flag every station that
    omits an optional field, and the required fields were already checked in Step 3."""
    df = spark.createDataFrame([("A", T, 21.0, None, 3.0, 1013.0, 0.5, 100, DT)], BRONZE_SCHEMA)
    (row,) = flag_quality(df).collect()
    assert row.is_valid is True


def test_flagging_never_changes_the_row_count(spark):
    df = bronze(spark, [("A", 0, 21.0, 100), ("A", 1, 999.0, 101), ("A", 2, -300.0, 102)])
    assert flag_quality(df).count() == 3


# --- daily_metrics ----------------------------------------------------------------


def gold(spark, rows):
    return daily_metrics(flag_quality(bronze(spark, rows)))


def test_one_row_per_station_per_day(spark):
    df = gold(spark, [("A", 0, 10.0, 1), ("A", 1, 20.0, 2), ("B", 0, 30.0, 3)])
    assert df.count() == 2


def test_invalid_readings_are_excluded_from_the_aggregates(spark):
    """THE ONE THAT MATTERS.

    This is where Tel Aviv's live 41 C average becomes a defensible 15 C. The speed
    layer averaged the 999s because bronze faithfully kept them; gold excludes them.
    """
    (row,) = gold(spark, [("A", 0, 10.0, 1), ("A", 1, 20.0, 2), ("A", 2, 999.0, 3)]).collect()
    assert row.avg_temp_c == 15.0
    assert row.max_temp_c == 20.0


def test_but_invalid_readings_are_still_counted(spark):
    """The asymmetry is deliberate. Filter the rows out before aggregating and
    reading_count shrinks with them -- a station reporting pure nonsense would then
    show 100% completeness, because numerator and denominator vanish together."""
    (row,) = gold(spark, [("A", 0, 10.0, 1), ("A", 1, 999.0, 2)]).collect()
    assert row.reading_count == 2
    assert row.valid_count == 1
    assert row.completeness_pct == 50.0


def test_a_perfect_day_is_a_hundred_percent(spark):
    (row,) = gold(spark, [("A", 0, 10.0, 1), ("A", 1, 12.0, 2)]).collect()
    assert row.completeness_pct == 100.0


def test_the_aggregates_are_right(spark):
    (row,) = gold(spark, [("A", 0, 10.0, 1), ("A", 1, 20.0, 2), ("A", 2, 30.0, 3)]).collect()
    assert row.min_temp_c == 10.0
    assert row.max_temp_c == 30.0
    assert row.avg_temp_c == 20.0
    assert row.max_wind_ms == 3.0
    assert row.total_precip_mm == pytest.approx(1.5)
    assert row.reading_count == 3


def test_the_day_is_carried_through(spark):
    (row,) = gold(spark, [("A", 0, 10.0, 1)]).collect()
    assert row.dt == DT


def test_a_station_with_only_bad_readings_reports_zero_completeness(spark):
    """Not an empty row, and not a missing station. 'Reported nothing usable' is a
    fact worth publishing -- it is how a dead sensor becomes visible."""
    (row,) = gold(spark, [("A", 0, 999.0, 1), ("A", 1, 999.0, 2)]).collect()
    assert row.reading_count == 2
    assert row.valid_count == 0
    assert row.completeness_pct == 0.0
    assert row.avg_temp_c is None
