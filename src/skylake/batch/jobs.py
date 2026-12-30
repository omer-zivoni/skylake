"""Orchestration for the batch layer: read one day, rebuild it, write it back.

Everything here is about **one date at a time**, and about being safe to re-run. The
transformations live in ``transforms.py``; this module only decides what to read, where
to write, and how to make the write idempotent.

Why a batch layer at all, when the speed layer already produces numbers? Because the
speed layer is honest about being approximate. Its 10-minute watermark drops the
45-minute-late records, and it averages the 999 °C readings bronze faithfully kept. This
job reads bronze — where every record landed regardless of lateness — excludes the
invalid ones deliberately, and reports how many it excluded. The stream is fast, the
batch is correct, and the batch wins.
"""

from __future__ import annotations

from datetime import date, datetime, timedelta

from pymongo.errors import PyMongoError
from pyspark.errors import AnalysisException
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from skylake.batch.transforms import daily_metrics, deduplicate, flag_quality
from skylake.common import spark as spark_common
from skylake.common.mongo import DATABASE, mongo_client
from skylake.quality.checks import check_station_metadata_present
from skylake.quality.runner import gate

METRICS_DAILY = "metrics_daily"


def station_dim(spark: SparkSession) -> DataFrame:
    """The station dimension, with its validity history.

    Read from the Delta table rather than rebuilt from ``ingest.stations``, because the
    table is the only thing that knows what a station looked like *last March*. The
    tuple in the registry only knows about today.

    Falls back to the registry when the table does not exist yet, so a first run works
    before anyone has called ``skylake dimension``. That fallback is the old behaviour:
    today's values applied to all of history.
    """
    from skylake.batch.dimension import FAR_FUTURE, load_history, registry_snapshot

    history = load_history(spark)
    if history.take(1):
        return history

    print("  (no station dimension yet -- using today's registry for all history)")
    return registry_snapshot(spark).select(
        "*",
        F.lit(datetime(1970, 1, 1)).alias("valid_from"),
        F.lit(FAR_FUTURE).alias("valid_to"),
        F.lit(True).alias("is_current"),
    )


def _write_day(df: DataFrame, path: str, day: date) -> None:
    """Overwrite exactly one ``dt`` partition, atomically.

    ``replaceWhere`` is what makes a backfill safe. It tells Delta "replace the rows
    matching this predicate and leave everything else alone", committed as a single
    transaction. Re-running a day is therefore idempotent: same input, same output, no
    duplicates, and no window during which the day is missing.

    The alternatives are both worse. ``mode("overwrite")`` without a predicate destroys
    the whole table to fix one day. Deleting the directory and rewriting leaves readers
    seeing a day that does not exist, and is not atomic — a crash halfway through loses
    the data outright.

    Delta also *verifies* the predicate: if any row in ``df`` falls outside ``dt = day``
    the write fails rather than silently scattering rows into other partitions. That
    check has caught a wrong filter more than once.
    """
    (
        df.write.format("delta")
        .mode("overwrite")
        .option("replaceWhere", f"dt = '{day.isoformat()}'")
        .partitionBy("dt")
        .save(path)
    )


def _read_day(spark: SparkSession, path: str, day: date) -> DataFrame:
    # Filtering on the partition column means Delta reads only that directory --
    # partition pruning. Filtering on observed_at instead would read the whole table and
    # discard most of it, which is the usual reason a "fast" partitioned table is slow.
    return spark.read.format("delta").load(path).filter(F.col("dt") == F.lit(day))


def build_silver(spark: SparkSession, day: date) -> int:
    """bronze -> silver for one day. Returns the row count written."""
    from skylake.batch.dimension import as_of

    bronze = _read_day(spark, spark_common.bronze_path(), day)
    # as_of, not a plain join on station_id: each observation gets the station as it was
    # when the observation was made. A plain join would apply today's metadata to all of
    # history AND multiply the facts by the number of versions.
    silver = as_of(F.broadcast(station_dim(spark)), flag_quality(deduplicate(bronze))).select(
        "station_id",
        "station_name",
        "lat",
        "lon",
        "elevation_m",
        "observed_at",
        "temp_c",
        "humidity_pct",
        "wind_speed_ms",
        "pressure_hpa",
        "precip_mm",
        "is_valid",
        "quality_flag",
        "dt",
    )
    silver.cache()
    count = silver.count()

    # Silver-tier gate. Checked here rather than in build_gold because gold aggregates
    # the station metadata away -- by then a hollow row is indistinguishable from a
    # good one. Raises rather than returning, so a broken dimension stops the batch
    # instead of quietly producing gold from rows that resolved to nothing.
    metadata = check_station_metadata_present(silver)
    print(f"  {metadata}")
    if metadata.blocking:
        silver.unpersist()
        raise ValueError(f"silver for {day.isoformat()} was NOT written: {metadata.detail}")

    _write_day(silver, spark_common.silver_path(), day)
    silver.unpersist()
    return count


def build_gold(spark: SparkSession, day: date) -> int:
    """silver -> gold for one day, gated, then into Mongo.

    Returns the row count written, or 0 if the quality gate refused to publish.

    The gate sits between computing gold and writing it, which is the only position
    where it can actually prevent anything. Run it after the write and it is a dashboard;
    run it before and it is a gate. Because the writer uses ``replaceWhere``, refusing
    to write leaves the previous version of that partition in place — downstream keeps
    serving the last known good answer rather than today's wrong one.
    """
    gold = daily_metrics(_read_day(spark, spark_common.silver_path(), day))
    gold.cache()
    count = gold.count()

    if not gate(gold, _previous_gold(spark, day), day):
        gold.unpersist()
        return 0

    _write_day(gold, spark_common.gold_path(), day)
    _publish(gold)
    gold.unpersist()
    return count


def _previous_gold(spark: SparkSession, day: date) -> DataFrame | None:
    """Yesterday's published gold, for the volume comparison. None if there is none.

    Read from the *table*, not recomputed, because the comparison is against what was
    actually published. A day that the gate blocked is absent here, which is correct:
    comparing today against a day that never shipped would compare it to nothing.
    """
    previous_day = day - timedelta(days=1)
    try:
        rows = _read_day(spark, spark_common.gold_path(), previous_day)
        return rows if rows.take(1) else None
    except AnalysisException:
        return None  # the table does not exist yet -- the first day ever processed


def _publish(gold: DataFrame) -> None:
    """Mirror gold into Mongo so the API can serve daily numbers without Spark.

    Keyed on (station_id, dt) and upserted, so re-running a backfill updates the
    existing document rather than creating a second one.

    **A Mongo failure here warns rather than raises.** By the time this runs the gold
    Delta table is already committed, so the lake — the authoritative copy — is correct.
    Mongo is a derived view that any later backfill rebuilds. Letting an outage in the
    serving store fail the pipeline would invert the dependency: the thing that must
    never miss a record would be held hostage by the thing that can always be rebuilt.

    The warning is deliberately loud and names the fix. Swallowing it silently would be
    the opposite mistake.
    """
    from pymongo import UpdateOne

    rows = [row.asDict() for row in gold.collect()]
    if not rows:
        return
    operations = [
        UpdateOne(
            {"station_id": row["station_id"], "dt": row["dt"].isoformat()},
            {"$set": {k: v for k, v in row.items() if k not in ("station_id", "dt")}},
            upsert=True,
        )
        for row in rows
    ]
    try:
        with mongo_client() as client:
            client[DATABASE][METRICS_DAILY].bulk_write(operations, ordered=False)
    except PyMongoError as exc:
        day = rows[0]["dt"].isoformat()
        print(
            f"WARNING: gold for {day} is written to Delta but was NOT mirrored to "
            f"Mongo ({type(exc).__name__}). The lake is correct; the serving view is "
            f"stale. Re-run `skylake batch --date {day}` once Mongo is reachable."
        )


def run(day: date) -> None:
    """Rebuild one day, end to end. Safe to run as many times as you like."""
    spark = spark_common.build_session(f"skylake-batch-{day.isoformat()}")
    print(f"=== rebuilding {day.isoformat()} ===")
    print(f"silver: {build_silver(spark, day)} rows")
    written = build_gold(spark, day)
    print(f"gold  : {written} rows" if written else "gold  : not published (gate blocked)")
    # Deliberately does NOT stop the session.
    #
    # build_session uses getOrCreate, so in any process that already has one -- the
    # end-to-end suite, a notebook, a future orchestrator running two days in a row --
    # this would destroy a session it did not create, and every later job would fail
    # with "No active or default Spark session found".
    #
    # Whoever created the session closes it. From the CLI that is the interpreter
    # exiting, which tears down the JVM anyway.
