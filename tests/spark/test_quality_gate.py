"""The gate must *prevent* a write, not merely report on one.

``tests/spark/test_quality_checks.py`` covers each check in isolation: given a bad
DataFrame, does the check notice? That leaves the more important question untested --
when a check does fail, does gold actually stay unwritten?

The distinction matters because every individual piece can be correct while the wiring
is not. ``gate()`` could return False and ``build_gold`` ignore it; the gate could be
called after ``_write_day`` instead of before. Both would pass every check-level test
and both would publish bad data. The README advertises a BLOCKED path, so something has
to exercise it end to end.

This is the only test in the suite that needs a real Delta table, because "the previous
version is untouched" is a statement about the transaction log and cannot be made about
a DataFrame.
"""

from __future__ import annotations

import os
from datetime import date, datetime, timedelta

import pytest

pytestmark = pytest.mark.spark

DAY = date(2026, 1, 2)
T0 = datetime(2026, 1, 2, 6, 0)

SILVER_SCHEMA = (
    "station_id STRING, observed_at TIMESTAMP, temp_c DOUBLE, wind_speed_ms DOUBLE, "
    "precip_mm DOUBLE, is_valid BOOLEAN, quality_flag STRING, dt DATE"
)


@pytest.fixture(scope="module")
def lake(spark, tmp_path_factory, request):
    """Point the catalog at a throwaway directory. Reuse the suite's one session.

    It does **not** build a session of its own. ``build_session`` is ``getOrCreate``, so
    a second one would hand back the first and ``stop()`` would take the whole suite
    down with it -- which is exactly what the first draft of this file did, and conftest
    now says so at length. Delta lives in the shared session instead.

    ``pytest.MonkeyPatch()`` by hand rather than the fixture, because the built-in one is
    function-scoped and ``SKYLAKE_DATA_DIR`` has to hold for the whole module or the
    second test reads a different lake than the first one wrote.
    """
    monkeypatch = pytest.MonkeyPatch()
    request.addfinalizer(monkeypatch.undo)
    monkeypatch.setenv("SKYLAKE_DATA_DIR", str(tmp_path_factory.mktemp("lake")))
    return spark


@pytest.fixture(autouse=True)
def _no_mongo(monkeypatch):
    """Silence the two Mongo round trips. Neither is what this test is about.

    ``record`` already swallows its own failures and ``_publish`` warns rather than
    raising, so the test would pass without this -- after both of them spent Mongo's
    30-second server-selection timeout discovering there is no server.
    """
    monkeypatch.setattr("skylake.quality.runner.record", lambda *a, **k: None)
    monkeypatch.setattr("skylake.batch.jobs._publish", lambda gold: None)


def silver_rows(spark, *, good: int, bad: int):
    """``good`` healthy readings and ``bad`` out-of-range ones, all on DAY."""
    rows = [
        ("IL-TLV-01", T0 + timedelta(minutes=i), 20.0, 3.0, 0.1, True, None, DAY)
        for i in range(good)
    ] + [
        (
            "IL-TLV-01",
            T0 + timedelta(minutes=good + i),
            999.0,
            3.0,
            0.1,
            False,
            "temp_c_out_of_range",
            DAY,
        )
        for i in range(bad)
    ]
    return spark.createDataFrame(rows, SILVER_SCHEMA)


def write_silver(spark, frame):
    from skylake.common import spark as spark_common

    frame.write.format("delta").mode("overwrite").partitionBy("dt").save(spark_common.silver_path())


def gold_state(spark):
    """Everything that would change if gold were rewritten: contents and version."""
    from skylake.common import spark as spark_common

    path = spark_common.gold_path()
    rows = sorted(
        (r.station_id, r.reading_count, r.valid_count, r.completeness_pct)
        for r in spark.read.format("delta").load(path).collect()
    )
    version = spark.sql(f"DESCRIBE HISTORY delta.`{path}`").agg({"version": "max"}).first()[0]
    return rows, version


def test_a_failing_check_blocks_the_write_and_preserves_the_last_good_version(lake):
    """The whole of Step 6 in one test: publish a good day, then try to ruin it."""
    from skylake.batch.jobs import build_gold

    # --- a clean day publishes normally -------------------------------------------
    write_silver(lake, silver_rows(lake, good=100, bad=1))
    published = build_gold(lake, DAY)
    assert published == 1, "a healthy day should have been written"

    good_rows, good_version = gold_state(lake)
    assert good_rows[0][1:] == (101, 100, 99.0), good_rows

    # --- the same day, now 50% garbage, must not overwrite it ----------------------
    # 50% completeness is far below MIN_COMPLETENESS_PCT (95), so check_completeness
    # fails at severity ERROR and is therefore blocking.
    write_silver(lake, silver_rows(lake, good=50, bad=50))
    assert build_gold(lake, DAY) == 0, "build_gold reported a write on a blocked day"

    blocked_rows, blocked_version = gold_state(lake)
    assert blocked_rows == good_rows, "gold was overwritten with the data the gate rejected"
    assert blocked_version == good_version, (
        f"gold advanced from version {good_version} to {blocked_version}; "
        "the gate ran but something still committed"
    )


def test_the_blocked_day_is_still_readable_at_the_old_values(lake):
    """Not a gap, not a half-written partition -- the previous answer, intact.

    Worth asserting separately from the version check. A transaction that added and
    removed the same files would leave the contents right and the version wrong; one
    that wrote an empty partition would leave the version right and the contents wrong.
    """
    from skylake.common import spark as spark_common

    served = (
        lake.read.format("delta").load(spark_common.gold_path()).filter(f"dt = '{DAY.isoformat()}'")
    )
    (row,) = served.collect()
    assert row.reading_count == 101
    assert row.completeness_pct == 99.0
    assert row.avg_temp_c == 20.0, "the 999 C readings leaked into the published average"


def test_the_fixture_lake_is_not_the_real_one(lake):
    """Cheap insurance. This test writes gold tables; it must never see ./data."""
    assert os.environ["SKYLAKE_DATA_DIR"] != "./data"
    assert "lake" in os.environ["SKYLAKE_DATA_DIR"]
