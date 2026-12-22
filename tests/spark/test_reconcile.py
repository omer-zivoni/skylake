"""Specification for the reconciliation.

The interesting rows are the asymmetric ones — a station on one side and not the other
— so most of these tests are about what happens at the edges of the join rather than
down the middle.
"""

from __future__ import annotations

from datetime import date

import pytest

from skylake.batch.reconcile import reconcile

pytestmark = pytest.mark.spark

DT = date(2026, 7, 15)

SPEED_SCHEMA = "station_id STRING, dt DATE, speed_readings BIGINT"
BATCH_SCHEMA = "station_id STRING, dt DATE, reading_count BIGINT, completeness_pct DOUBLE"


def speed(spark, rows):
    return spark.createDataFrame([(s, DT, n) for s, n in rows], SPEED_SCHEMA)


def batch(spark, rows):
    return spark.createDataFrame([(s, DT, n, 100.0) for s, n in rows], BATCH_SCHEMA)


def by_station(df):
    return {r["station_id"]: r for r in df.collect()}


# --- the middle of the join -------------------------------------------------------


def test_agreement_is_a_zero_difference(spark):
    (row,) = reconcile(speed(spark, [("A", 100)]), batch(spark, [("A", 100)])).collect()
    assert row["difference"] == 0
    assert row["pct_difference"] == 0.0


def test_batch_ahead_is_positive(spark):
    """The expected direction: the watermark dropped late records, bronze kept them."""
    (row,) = reconcile(speed(spark, [("A", 90)]), batch(spark, [("A", 100)])).collect()
    assert row["speed_readings"] == 90
    assert row["batch_readings"] == 100
    assert row["difference"] == 10
    assert row["pct_difference"] == 10.0


def test_speed_ahead_is_negative(spark):
    """The other direction: the speed layer counted both copies of a duplicate and
    silver collapsed them. A magnitude-only report could not tell these apart."""
    (row,) = reconcile(speed(spark, [("A", 105)]), batch(spark, [("A", 100)])).collect()
    assert row["difference"] == -5
    assert row["pct_difference"] == -5.0


def test_every_station_appears_once(spark):
    result = reconcile(speed(spark, [("A", 10), ("B", 20)]), batch(spark, [("A", 10), ("B", 25)]))
    assert result.count() == 2
    assert by_station(result)["B"]["difference"] == 5


# --- the edges, which is where the value is ---------------------------------------


def test_a_station_only_in_batch_is_reported(spark):
    """Its windows never closed, or it reported nothing the speed layer saw. An inner
    join would delete this row -- the reconciliation would be silent about a station
    the live view is entirely missing."""
    result = by_station(reconcile(speed(spark, [("A", 10)]), batch(spark, [("A", 10), ("B", 50)])))
    assert "B" in result, "an inner join dropped the asymmetric row"
    assert result["B"]["speed_readings"] == 0
    assert result["B"]["batch_readings"] == 50
    assert result["B"]["difference"] == 50


def test_a_station_only_in_speed_is_reported(spark):
    """More alarming than the other direction: gold is authoritative, so a station the
    batch layer never wrote means a missing partition or a blocked gate."""
    result = by_station(reconcile(speed(spark, [("A", 10), ("C", 7)]), batch(spark, [("A", 10)])))
    assert "C" in result
    assert result["C"]["batch_readings"] == 0
    assert result["C"]["difference"] == -7


def test_absent_sides_are_zero_not_null(spark):
    """Null arithmetic yields null, so `difference` would be null for exactly the rows
    that matter most -- and any sort or threshold downstream would skip them."""
    result = by_station(reconcile(speed(spark, []), batch(spark, [("B", 50)])))
    assert result["B"]["speed_readings"] == 0
    assert result["B"]["speed_readings"] is not None
    assert result["B"]["difference"] == 50


def test_the_key_survives_from_either_side(spark):
    """After a full outer join the key is null on whichever side is missing. A row
    labelled `null` tells nobody which station to look at."""
    result = reconcile(speed(spark, [("C", 7)]), batch(spark, [("A", 10)])).collect()
    assert {r["station_id"] for r in result} == {"A", "C"}
    assert all(r["station_id"] is not None for r in result)
    assert all(r["dt"] == DT for r in result)


def test_a_zero_batch_count_does_not_produce_a_broken_percentage(spark):
    """Dividing by zero in Spark does not raise -- it yields null or infinity, which is
    worse than an error because it propagates quietly."""
    (row,) = reconcile(speed(spark, [("C", 7)]), batch(spark, [])).collect()
    assert row["difference"] == -7
    assert row["pct_difference"] is None or row["pct_difference"] == 0.0


# --- more than one day ------------------------------------------------------------


def test_days_are_reconciled_separately(spark):
    from datetime import timedelta

    other = DT + timedelta(days=1)
    s = spark.createDataFrame([("A", DT, 10), ("A", other, 20)], SPEED_SCHEMA)
    b = spark.createDataFrame([("A", DT, 10, 100.0), ("A", other, 30, 100.0)], BATCH_SCHEMA)
    rows = {r["dt"]: r["difference"] for r in reconcile(s, b).collect()}
    assert rows == {DT: 0, other: 10}
