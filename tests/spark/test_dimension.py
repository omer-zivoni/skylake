"""Specification for the slowly-changing dimension.

Four cases — unchanged, changed, new, retired — plus the two properties that make the
whole thing worth having: closed rows are never rewritten, and an as-of join returns
the values that were true at the time.
"""

from __future__ import annotations

from datetime import datetime

import pytest

from skylake.batch.dimension import DIM_SCHEMA, FAR_FUTURE, FAR_PAST, apply_scd2, as_of

pytestmark = pytest.mark.spark

T1 = datetime(2026, 3, 1)
T2 = datetime(2026, 6, 1)
T3 = datetime(2026, 9, 1)

INCOMING_SCHEMA = (
    "station_id STRING, station_name STRING, lat DOUBLE, lon DOUBLE, elevation_m DOUBLE"
)


def incoming(spark, rows):
    """rows: (station_id, name, elevation)"""
    return spark.createDataFrame(
        [(sid, name, 32.0, 34.0, elev) for sid, name, elev in rows], INCOMING_SCHEMA
    )


def history(spark, rows):
    """rows: (station_id, name, elevation, valid_from, valid_to)"""
    return spark.createDataFrame(
        [
            (sid, name, 32.0, 34.0, elev, vf, vt, vt == FAR_FUTURE)
            for sid, name, elev, vf, vt in rows
        ],
        DIM_SCHEMA,
    )


def empty(spark):
    return spark.createDataFrame([], DIM_SCHEMA)


def rows_for(df, station_id):
    return sorted(
        (r for r in df.collect() if r["station_id"] == station_id),
        key=lambda r: r["valid_from"],
    )


# --- the first run ----------------------------------------------------------------


def test_an_empty_history_opens_a_row_for_every_station(spark):
    """The first version reaches back to FAR_PAST, not to effective_from.

    This assertion used to read ``== T1``, and it was wrong. Opening a station's first
    version at "now" means the dimension has no history before the day it was built, so
    every observation older than that joins to nothing and arrives with null metadata.
    Twelve green tests did not notice, because none of them had an observation older
    than the dimension. INCIDENTS.md 12.
    """
    result = apply_scd2(empty(spark), incoming(spark, [("A", "Alpha", 10.0)]), T1)
    (row,) = result.collect()
    assert row["station_id"] == "A"
    assert row["valid_from"] == FAR_PAST, "the first version does not cover earlier facts"
    assert row["valid_to"] == FAR_FUTURE
    assert row["is_current"] is True


# --- unchanged --------------------------------------------------------------------


def test_an_unchanged_station_is_left_exactly_alone(spark):
    """No new version, and the original valid_from survives.

    Re-opening a row on every refresh would turn a daily job into a daily version, and
    the dimension would grow without anything having changed.
    """
    before = history(spark, [("A", "Alpha", 10.0, T1, FAR_FUTURE)])
    result = apply_scd2(before, incoming(spark, [("A", "Alpha", 10.0)]), T2)
    (row,) = result.collect()
    assert row["valid_from"] == T1, "an unchanged station was given a new version"
    assert row["valid_to"] == FAR_FUTURE
    assert row["is_current"] is True


def test_refreshing_twice_changes_nothing(spark):
    """Idempotence, the same property the backfill has."""
    before = history(spark, [("A", "Alpha", 10.0, T1, FAR_FUTURE)])
    once = apply_scd2(before, incoming(spark, [("A", "Alpha", 10.0)]), T2)
    twice = apply_scd2(once, incoming(spark, [("A", "Alpha", 10.0)]), T3)
    assert once.collect() == twice.collect()


# --- changed ----------------------------------------------------------------------


def test_a_changed_attribute_closes_the_old_row_and_opens_a_new_one(spark):
    """THE ONE THAT MATTERS. The station is re-surveyed and its elevation corrected."""
    before = history(spark, [("A", "Alpha", 10.0, T1, FAR_FUTURE)])
    result = apply_scd2(before, incoming(spark, [("A", "Alpha", 25.0)]), T2)

    old, new = rows_for(result, "A")
    assert len(rows_for(result, "A")) == 2

    assert old["elevation_m"] == 10.0
    assert old["valid_from"] == T1
    assert old["valid_to"] == T2, "the old row must close exactly when the new one opens"
    assert old["is_current"] is False

    assert new["elevation_m"] == 25.0
    assert new["valid_from"] == T2
    assert new["valid_to"] == FAR_FUTURE
    assert new["is_current"] is True


def test_the_periods_abut_with_no_gap_and_no_overlap(spark):
    """An observation at exactly T2 must match the new row and only the new row.

    A gap loses observations; an overlap duplicates them. The join uses
    `>= valid_from and < valid_to`, so the boundary belongs to the newer period.
    """
    before = history(spark, [("A", "Alpha", 10.0, T1, FAR_FUTURE)])
    result = apply_scd2(before, incoming(spark, [("A", "Alpha", 25.0)]), T2)
    old, new = rows_for(result, "A")
    assert old["valid_to"] == new["valid_from"]


def test_a_name_change_is_also_a_change(spark):
    before = history(spark, [("A", "Alpha", 10.0, T1, FAR_FUTURE)])
    result = apply_scd2(before, incoming(spark, [("A", "Alpha Coast", 10.0)]), T2)
    assert len(rows_for(result, "A")) == 2


def test_only_the_current_row_is_ever_closed(spark):
    """A row that already ended describes a finished period. Rewriting it would be
    rewriting history, and the whole point of type 2 is that you cannot."""
    before = history(
        spark,
        [
            ("A", "Alpha", 10.0, T1, T2),  # already closed
            ("A", "Alpha", 25.0, T2, FAR_FUTURE),  # current
        ],
    )
    result = apply_scd2(before, incoming(spark, [("A", "Alpha", 40.0)]), T3)
    first, second, third = rows_for(result, "A")
    assert (first["valid_from"], first["valid_to"]) == (T1, T2), "a closed row was rewritten"
    assert (second["valid_from"], second["valid_to"]) == (T2, T3)
    assert (third["valid_from"], third["valid_to"]) == (T3, FAR_FUTURE)


# --- new and retired ---------------------------------------------------------------


def test_a_new_station_is_added_without_disturbing_the_others(spark):
    """B's first version reaches back to FAR_PAST even though history was not empty.

    The rule is about a *station's* first version, not about the table being empty. A
    station registered today may have been reporting since yesterday -- registries lag
    reality -- and opening its first version at ``effective_from`` would orphan exactly
    those facts. That is the same bug as INCIDENTS.md 12, just rarer and therefore
    harder to find.

    The sentinels are symmetric and both mean "unbounded as far as anyone knows":
    FAR_FUTURE says we do not know when this version ends, FAR_PAST says we do not know
    when the first one began. Only a *change* has a knowable moment, and that is the
    one case that uses effective_from.
    """
    before = history(spark, [("A", "Alpha", 10.0, T1, FAR_FUTURE)])
    result = apply_scd2(before, incoming(spark, [("A", "Alpha", 10.0), ("B", "Bravo", 5.0)]), T2)
    assert len(rows_for(result, "A")) == 1, "adding B disturbed A"
    (b,) = rows_for(result, "B")
    assert b["valid_from"] == FAR_PAST
    assert b["is_current"] is True


def test_a_retired_station_is_closed_not_deleted(spark):
    """Its observations are still in the lake and still need a station to join to.

    Deleting the row would orphan every historical fact that referenced it -- the
    as-of join would return nulls for data that was perfectly well described at the
    time.
    """
    before = history(spark, [("A", "Alpha", 10.0, T1, FAR_FUTURE)])
    result = apply_scd2(before, incoming(spark, []), T2)
    (row,) = rows_for(result, "A")
    assert row["valid_to"] == T2
    assert row["is_current"] is False


def test_exactly_one_current_row_per_station(spark):
    """The invariant that makes "what is station A now?" a well-formed question."""
    before = history(spark, [("A", "Alpha", 10.0, T1, FAR_FUTURE)])
    result = apply_scd2(before, incoming(spark, [("A", "Alpha", 25.0), ("B", "Bravo", 5.0)]), T2)
    current = [r for r in result.collect() if r["is_current"]]
    assert sorted(r["station_id"] for r in current) == ["A", "B"]


# --- the payoff: the as-of join ----------------------------------------------------


OBS_SCHEMA = "station_id STRING, observed_at TIMESTAMP, temp_c DOUBLE"


def test_an_observation_gets_the_values_that_were_true_at_the_time(spark):
    """THE WHOLE REASON FOR SCD2.

    The station was re-surveyed in June. An observation from March must still join to
    March's elevation -- otherwise a rebuild of March produces numbers that were never
    true, reproducibly and with no error.
    """
    dim = history(
        spark,
        [("A", "Alpha", 10.0, T1, T2), ("A", "Alpha", 25.0, T2, FAR_FUTURE)],
    )
    observations = spark.createDataFrame(
        [("A", datetime(2026, 4, 1), 20.0), ("A", datetime(2026, 7, 1), 22.0)], OBS_SCHEMA
    )
    by_date = {r["observed_at"]: r["elevation_m"] for r in as_of(dim, observations).collect()}
    assert by_date[datetime(2026, 4, 1)] == 10.0, "March used today's elevation"
    assert by_date[datetime(2026, 7, 1)] == 25.0


def test_an_observation_older_than_the_dimension_still_gets_its_metadata(spark):
    """THE ONE THAT SHIPPED BROKEN.

    A 45-minute-late record is observed before the dimension was ever built. It must
    still join to the station's first version -- which is the whole reason that version
    starts at FAR_PAST.

    The failure mode this guards is silent: the join is a left join, so the row survives
    with the right count and null metadata. Row counts match, the quality gate passes,
    and the data is hollow.
    """
    dim = apply_scd2(empty(spark), incoming(spark, [("A", "Alpha", 10.0)]), T2)
    observations = spark.createDataFrame([("A", T1)], "station_id STRING, observed_at TIMESTAMP")
    (row,) = as_of(dim, observations).collect()
    assert row["station_name"] == "Alpha", (
        "an observation older than the dimension lost its metadata"
    )
    assert row["elevation_m"] == 10.0


def test_the_as_of_join_does_not_multiply_the_facts(spark):
    """A plain equi-join on station_id would match every version and silently turn one
    observation into three. Row-count explosion is the classic SCD2 mistake."""
    dim = history(
        spark,
        [
            ("A", "Alpha", 10.0, T1, T2),
            ("A", "Alpha", 25.0, T2, T3),
            ("A", "Alpha", 40.0, T3, FAR_FUTURE),
        ],
    )
    observations = spark.createDataFrame([("A", datetime(2026, 4, 1), 20.0)], OBS_SCHEMA)
    assert as_of(dim, observations).count() == 1
