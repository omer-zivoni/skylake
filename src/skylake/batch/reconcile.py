"""Comparing what the speed layer saw against what the batch layer computed.

The end-to-end suite asserts that the two layers *differ*. This answers the harder
question: **by how much, for which station, and in which direction** — every day,
without a test run.

Two layers over one source should not agree, and the ways they disagree are known:

    batch ahead of speed    late records. The 10-minute watermark dropped them; bronze
                            kept them, so the batch layer counted them. The expected
                            direction, and the reason two layers exist.

    speed ahead of batch    duplicates. The speed layer counts both copies of a
                            re-sent message; silver collapses them to one.

    only in batch           a station that reported nothing inside any closed window —
                            or whose windows have not closed yet.

    only in speed           a station the batch layer never wrote. Much more alarming:
                            gold is the authoritative copy, so an absence here is a
                            missing partition or a gate that blocked.

A reconciliation that only reported "they differ by 3%" would be useless. The sign and
the per-station breakdown are the signal; the magnitude alone is noise.

**Read the magnitude carefully.** The first two effects point in opposite directions at
similar rates, so the expected net gap is near zero -- which means a large consistent gap
is usually telling you something about the *measurement*, not about the layers. On this
job's first real run it was exactly that: ``availableNow`` exits without flushing windows
still open inside the watermark, worth about 1,900 readings per station. See
docs/INCIDENTS.md 9. Reconciling against a speed layer left running on its default
trigger is the comparison that means what it looks like.
"""

from __future__ import annotations

from datetime import datetime, time, timedelta, timezone

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def reconcile(speed: DataFrame, batch: DataFrame) -> DataFrame:
    """Compare the two layers per (station_id, dt).

    INPUT ``speed``  — ``station_id``, ``dt``, ``speed_readings``
    INPUT ``batch``  — gold-shaped: ``station_id``, ``dt``, ``reading_count``, …

    OUTPUT — one row per (station_id, dt) appearing in **either** side::

        station_id       STRING
        dt               DATE
        speed_readings   BIGINT   0 when the speed layer has nothing for that key
        batch_readings   BIGINT   0 when the batch layer has nothing
        difference       BIGINT   batch_readings - speed_readings
        pct_difference   DOUBLE   100 * difference / batch_readings, 1 d.p.

    **Full outer join, not inner.** A station present on one side and absent from the
    other is the single most interesting row this function can produce, and an inner
    join silently deletes exactly those rows. The reconciliation would then be most
    confident precisely when something was most wrong.

    **Zeros, not nulls.** After an outer join the missing side is null, and null
    arithmetic yields null — so `difference` would be null for the rows that matter
    most, and any downstream sort or threshold would skip them. "The speed layer saw
    none" is the number zero, and it should say so.

    ``difference`` is signed, and the sign is the diagnosis: positive means the batch
    layer counted more (late records recovered — expected), negative means the speed
    layer counted more (duplicates the batch layer collapsed).

    ``pct_difference`` is guarded rather than computed directly. ``batch_readings`` can
    legitimately be zero — a station the speed layer saw and the batch layer did not —
    and dividing by it raises nothing in Spark. It yields null or infinity and carries
    on, which is the failure mode this whole project keeps running into: a wrong number
    with no error attached. Null here is deliberate and means "undefined", not "zero
    difference".
    """
    joined = speed.join(batch, on=["station_id", "dt"], how="full_outer")
    joined = (
        joined.withColumn("speed_readings", F.coalesce(F.col("speed_readings"), F.lit(0)))
        .withColumn("batch_readings", F.coalesce(F.col("reading_count"), F.lit(0)))
        .withColumn("difference", F.col("batch_readings") - F.col("speed_readings"))
        .withColumn(
            "pct_difference",
            F.when(F.col("batch_readings") == 0, F.lit(None).cast("double")).otherwise(
                F.round(100 * F.col("difference") / F.col("batch_readings"), 1)
            ),
        )
    )
    return joined.select(
        "station_id", "dt", "speed_readings", "batch_readings", "difference", "pct_difference"
    )


# --- plumbing: getting the two sides, and reporting the result --------------------


def speed_daily(spark, day) -> DataFrame:
    """Roll ``metrics_5min`` up from windows to a day, per station.

    Read back out of Mongo rather than recomputed from bronze. Recomputing would
    compare the batch layer against *a second batch computation* and agree by
    construction — the comparison is only meaningful against what the speed layer
    actually published and is actually serving.
    """
    from skylake.common.mongo import DATABASE, METRICS_5MIN, mongo_client

    start = datetime.combine(day, time.min, tzinfo=timezone.utc)
    end = start + timedelta(days=1)

    with mongo_client() as client:
        windows = list(
            client[DATABASE][METRICS_5MIN].find(
                {"window_start": {"$gte": start, "$lt": end}},
                {"_id": 0, "station_id": 1, "reading_count": 1},
            )
        )

    totals: dict[str, int] = {}
    for window in windows:
        totals[window["station_id"]] = totals.get(window["station_id"], 0) + window["reading_count"]

    rows = [(station, day, count) for station, count in sorted(totals.items())]
    return spark.createDataFrame(rows, "station_id STRING, dt DATE, speed_readings BIGINT")


def report(result: DataFrame) -> None:
    """Print the reconciliation, worst disagreement first."""
    rows = result.orderBy(F.abs(F.col("difference")).desc()).collect()
    if not rows:
        print("  nothing to reconcile: neither layer has data for this day")
        return

    print(f"  {'station':<12}{'speed':>9}{'batch':>9}{'diff':>8}{'pct':>9}")
    for row in rows:
        pct = "-" if row["pct_difference"] is None else f"{row['pct_difference']:+.1f}%"
        print(
            f"  {row['station_id']:<12}{row['speed_readings']:>9}"
            f"{row['batch_readings']:>9}{row['difference']:>+8}{pct:>9}"
        )

    total = sum(row["difference"] for row in rows)
    ahead = sum(1 for row in rows if row["difference"] > 0)
    behind = sum(1 for row in rows if row["difference"] < 0)
    print(
        f"\n  {ahead} station(s) where batch counted more (late records recovered), "
        f"{behind} where the speed layer counted more (duplicates collapsed), "
        f"net {total:+d} readings."
    )


def run(day=None) -> None:
    """Entry point for ``skylake reconcile [--date]``.

    ``day`` defaults to the newest day in gold. This command only reads, so guessing is
    safe -- and demanding a date means having to know which ones exist before you can
    look. ``batch`` keeps its mandatory ``--date`` precisely because it writes.
    """
    from skylake.common import spark as spark_common

    spark = spark_common.build_session("skylake-reconcile")
    try:
        gold = spark.read.format("delta").load(spark_common.gold_path())
    except Exception:  # noqa: BLE001 - the table does not exist yet
        print("no gold table yet -- run `make batch DATE=...` first")
        return

    if day is None:
        day = gold.agg(F.max("dt")).first()[0]
        if day is None:
            print("gold is empty -- run `make batch DATE=...` first")
            return
        print("(no --date given, using the newest day in gold)")

    print(f"=== reconciling {day.isoformat()}: speed layer vs batch layer ===")
    report(reconcile(speed_daily(spark, day), gold.filter(F.col("dt") == F.lit(day))))
