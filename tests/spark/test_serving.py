"""Specification for ``latest_per_station`` and ``five_minute_metrics``.

A note on what is and is not tested here. ``withWatermark`` is a **streaming** concept:
in batch mode Spark accepts the call and ignores it, because there is no notion of a
watermark advancing across micro-batches. So these tests pin the *shape* — correct
windows, correct aggregates, event-time ordering — and the watermark's actual
drop-the-late-record behaviour is demonstrated by ``make watermark-demo`` and tested
properly in Step 7, where testcontainers makes a real multi-batch stream available.

Saying that out loud matters: a test that appears to cover watermarks but cannot is
worse than no test, because it buys false confidence.
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone

import pytest

from skylake.streaming.serving import five_minute_metrics, latest_per_station

pytestmark = pytest.mark.spark

T = datetime(2026, 7, 15, 12, 0, tzinfo=timezone.utc)


def as_collected(moment: datetime) -> datetime:
    """What ``collect()`` will hand back for a given instant.

    Spark stores and computes in the session timezone (UTC, pinned in build_session),
    but ``collect()`` converts to the *driver's* local timezone and strips the tzinfo.
    On a laptop in Israel that shifts every timestamp by two or three hours, so a test
    comparing a collected value against a UTC datetime passes in CI and fails locally.

    Same trap as the Step 2 timestamp assertions; see docs/DECISIONS.md §3.
    """
    return moment.astimezone().replace(tzinfo=None)


OBS_SCHEMA = (
    "station_id STRING, observed_at TIMESTAMP, temp_c DOUBLE, "
    "humidity_pct DOUBLE, wind_speed_ms DOUBLE, pressure_hpa DOUBLE"
)


def obs(spark, rows):
    """rows: (station, minutes_offset, temp_c, wind_ms)"""
    return spark.createDataFrame(
        [(s, T + timedelta(minutes=m), t, 60.0, w, 1013.0) for s, m, t, w in rows],
        OBS_SCHEMA,
    )


# --- latest_per_station -----------------------------------------------------------


def test_one_row_per_station(spark):
    df = obs(spark, [("A", 0, 10.0, 1.0), ("A", 1, 11.0, 1.0), ("B", 0, 20.0, 1.0)])
    assert latest_per_station(df).count() == 2


def test_it_keeps_the_newest_observation(spark):
    df = obs(spark, [("A", 0, 10.0, 1.0), ("A", 5, 15.0, 1.0), ("A", 2, 12.0, 1.0)])
    (row,) = latest_per_station(df).collect()
    assert row.temp_c == 15.0
    assert row.observed_at == as_collected(T + timedelta(minutes=5))


def test_a_late_record_does_not_become_the_latest(spark):
    """THE ONE THAT MATTERS.

    Rows arrive in partition order, not time order. A 45-minute-late record arrives
    *now* but describes *then*; picking "the last row in the batch" would let it
    overwrite a fresher reading and move the station's current temperature backwards.

    Ordering is on event time, so the stale row loses regardless of where it sits.
    """
    df = obs(spark, [("A", 0, 20.0, 1.0), ("A", -45, 5.0, 1.0)])
    (row,) = latest_per_station(df).collect()
    assert row.temp_c == 20.0, "the 45-minute-late record won, which means arrival order"


def test_stations_are_independent(spark):
    df = obs(spark, [("A", 0, 10.0, 1.0), ("B", 30, 20.0, 1.0), ("A", 10, 11.0, 1.0)])
    by_station = {r.station_id: r.temp_c for r in latest_per_station(df).collect()}
    assert by_station == {"A": 11.0, "B": 20.0}


def test_the_serving_fields_survive(spark):
    df = obs(spark, [("A", 0, 10.0, 2.5)])
    (row,) = latest_per_station(df).collect()
    for field in ("station_id", "observed_at", "temp_c", "humidity_pct", "wind_speed_ms"):
        assert field in row.asDict(), field


# --- five_minute_metrics ----------------------------------------------------------


def test_readings_fall_into_five_minute_buckets(spark):
    """12:00 and 12:04 share a window; 12:05 opens the next one."""
    df = obs(spark, [("A", 0, 10.0, 1.0), ("A", 4, 20.0, 1.0), ("A", 5, 30.0, 1.0)])
    rows = sorted(five_minute_metrics(df).collect(), key=lambda r: r.window_start)
    assert len(rows) == 2
    assert rows[0].reading_count == 2
    assert rows[1].reading_count == 1


def test_window_bounds_are_flat_columns_not_a_struct(spark):
    """A nested struct would land in Mongo as a sub-document, and the unique index is
    on a top-level window_start."""
    types = dict(five_minute_metrics(obs(spark, [("A", 0, 10.0, 1.0)])).dtypes)
    assert types["window_start"] == "timestamp"
    assert types["window_end"] == "timestamp"
    assert "window" not in types


def test_the_window_is_five_minutes_wide(spark):
    (row,) = five_minute_metrics(obs(spark, [("A", 2, 10.0, 1.0)])).collect()
    assert row.window_end - row.window_start == timedelta(minutes=5)
    assert row.window_start == as_collected(T)


def test_the_aggregates_are_right(spark):
    df = obs(spark, [("A", 0, 10.0, 1.0), ("A", 1, 20.0, 7.0), ("A", 2, 30.0, 4.0)])
    (row,) = five_minute_metrics(df).collect()
    assert row.avg_temp_c == 20.0
    assert row.min_temp_c == 10.0
    assert row.max_temp_c == 30.0
    assert row.max_wind_ms == 7.0
    assert row.reading_count == 3


def test_stations_are_aggregated_separately(spark):
    df = obs(spark, [("A", 0, 10.0, 1.0), ("B", 0, 30.0, 1.0)])
    by_station = {r.station_id: r.avg_temp_c for r in five_minute_metrics(df).collect()}
    assert by_station == {"A": 10.0, "B": 30.0}


def test_an_out_of_range_reading_is_still_aggregated(spark):
    """Bronze keeps 999 C, so the speed layer sees it and the average is wrecked.

    That is not a bug in this function -- it is the argument for the Step 6 quality
    gate. The live view is best-effort; gold is the one that must be defensible.
    """
    df = obs(spark, [("A", 0, 20.0, 1.0), ("A", 1, 999.0, 1.0)])
    (row,) = five_minute_metrics(df).collect()
    assert row.max_temp_c == 999.0
