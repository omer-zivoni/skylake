"""The serving layer: live state and rolling aggregates into MongoDB.

Two sinks, answering two different questions:

    obs_latest     "what is station X doing right now?"   one document per station
    metrics_5min   "how has it behaved recently?"          one per (station, window)

Both are written with ``foreachBatch``. Structured Streaming has no native Mongo sink,
and ``foreachBatch`` is the documented escape hatch: it hands you an ordinary *batch*
DataFrame once per micro-batch and lets you do whatever you like with it. That is also
why this is the one place in the project where a debugger is genuinely useful — inside
``foreachBatch`` you are back in plain Python with real data.

The price of the escape hatch is that it gives **at-least-once**, not exactly-once: if
the job dies after writing to Mongo but before committing the offset, the batch is
replayed. Upserts are what make that survivable — writing the same document twice is
indistinguishable from writing it once. Designing the sink to be idempotent is the
standard answer to "how do you get correctness out of an at-least-once sink?".
"""

from __future__ import annotations

from typing import TYPE_CHECKING

from pymongo import UpdateOne

from skylake.common.mongo import (
    DATABASE,
    METRICS_5MIN,
    OBS_LATEST,
    ensure_indexes,
    mongo_client,
)

# pyspark is imported inside the two functions that need it at runtime, not at module
# scope. ``latest_operations`` and ``metrics_operations`` are pure dict-shuffling and
# tests/unit covers them without a JVM -- but a module-level ``from pyspark.sql import
# ...`` makes importing this file require pyspark whichever function you came for. CI
# installs ``.[dev]`` without it, so collection aborted there while passing locally,
# where ``.[dev,spark]`` hid the problem.
if TYPE_CHECKING:
    from pyspark.sql import DataFrame

#: How long after a window closes we still accept records for it. Beyond this, Spark
#: drops the record and forgets the window's state.
#:
#: The trade-off is memory against completeness: state for every open window is held in
#: the driver, so a longer watermark means more state and more lag before a result is
#: final. 10 minutes against 5-minute windows keeps at most ~3 windows open per station.
#: The Step 5 batch layer recovers whatever this drops, which is the entire argument for
#: having two layers.
WATERMARK = "10 minutes"
WINDOW = "5 minutes"


def latest_per_station(batch: DataFrame) -> DataFrame:
    """Reduce a micro-batch to one row per station: its most recent observation.

    INPUT — bronze-shaped rows (the output of ``classify_rejects``, kept side).
    OUTPUT — at most one row per ``station_id``, the one with the greatest
    ``observed_at``, carrying at least::

        station_id  observed_at  temp_c  humidity_pct  wind_speed_ms  pressure_hpa

    Why reduce at all? A 5-second batch holds ~100 rows across 8 stations, so writing
    every row would mean ~100 upserts to produce 8 final documents. Twelve of every
    thirteen writes would be immediately overwritten.

    **Event time, not arrival order.** Take the greatest ``observed_at``, not the last
    row in the batch. Rows arrive in partition order, not time order, so "the last one"
    is whichever partition Spark happened to read last. The 45-minute-late record is the
    case that exposes the difference: it arrives *now* but describes *then*, and must
    never overwrite a fresher reading.

    ``row_number()`` over a window partitioned by station and ordered by descending
    ``observed_at``, keeping rank 1, is the readable way to say "newest per group".
    """
    from pyspark.sql import functions as F
    from pyspark.sql.window import Window

    window_s_i = Window.partitionBy("station_id").orderBy(F.desc("observed_at"))

    batch = batch.withColumn("rn", F.row_number().over(window_s_i))
    batch = batch.filter("rn = 1")

    return batch.select(
        "station_id", "observed_at", "temp_c", "humidity_pct", "wind_speed_ms", "pressure_hpa"
    )


def five_minute_metrics(observations: DataFrame) -> DataFrame:
    """Tumbling 5-minute aggregates per station, with a 10-minute watermark.

    INPUT — a *streaming* DataFrame of bronze-shaped rows.
    OUTPUT — one row per (station, window)::

        station_id    STRING
        window_start  TIMESTAMP
        window_end    TIMESTAMP
        avg_temp_c    DOUBLE
        min_temp_c    DOUBLE
        max_temp_c    DOUBLE
        max_wind_ms   DOUBLE
        reading_count BIGINT

    The watermark is the point of this function, and the order matters::

        .withWatermark("observed_at", WATERMARK)   # declare the lateness tolerance
        .groupBy(window("observed_at", WINDOW), "station_id")
        .agg(...)

    ``withWatermark`` must come **before** the ``groupBy``. It tells Spark "event time
    never goes backwards by more than this", which is what lets it decide a window is
    finished, emit it, and free the state. Without a watermark, an append-mode
    aggregation either refuses to start or keeps every window open forever.

    ``F.window(col, "5 minutes")`` with no slide argument gives tumbling windows, and it
    returns a *struct* with ``start`` and ``end``. That struct is flattened here, because
    a nested one lands in Mongo as a sub-document and the unique index is on a top-level
    ``window_start``.
    """
    from pyspark.sql import functions as F

    return (
        observations.withWatermark("observed_at", WATERMARK)
        .groupBy(F.window("observed_at", WINDOW), "station_id")
        .agg(
            F.avg("temp_c").alias("avg_temp_c"),
            F.min("temp_c").alias("min_temp_c"),
            F.max("temp_c").alias("max_temp_c"),
            F.max("wind_speed_ms").alias("max_wind_ms"),
            F.count("*").alias("reading_count"),
        )
        .select(
            "station_id",
            F.col("window.start").alias("window_start"),
            F.col("window.end").alias("window_end"),
            "avg_temp_c",
            "min_temp_c",
            "max_temp_c",
            "max_wind_ms",
            "reading_count",
        )
    )


def latest_operations(rows: list[dict]) -> list[UpdateOne]:
    """Turn latest-per-station rows into idempotent Mongo upserts.

    One ``UpdateOne`` per station, keyed on ``_id = station_id``, with ``upsert=True``.

    **Guard against going backwards.** A replayed batch, or a late record that slipped
    through, can carry an *older* ``observed_at`` than what is already stored. Writing it
    would move the "latest" reading backwards in time, which is worse than doing nothing.
    A filter on the ``_id`` alone cannot express that, so the filter says "this document,
    and only if what it holds is older than what I have" -- the ``$lt`` below.

    The first write is the case worth checking: no document exists, so the ``$lt`` cannot
    match, and it is ``upsert=True`` that inserts it rather than the filter matching.
    """
    return [
        UpdateOne(
            {"_id": row["station_id"], "observed_at": {"$lt": row["observed_at"]}},
            {
                "$set": {
                    "station_id": row["station_id"],
                    "observed_at": row["observed_at"],
                    "temp_c": row["temp_c"],
                    "humidity_pct": row["humidity_pct"],
                    "wind_speed_ms": row["wind_speed_ms"],
                    "pressure_hpa": row["pressure_hpa"],
                }
            },
            upsert=True,
        )
        for row in rows
    ]


def metrics_operations(rows: list[dict]) -> list[UpdateOne]:
    """Turn windowed metrics into idempotent Mongo upserts.

    No ordering guard is needed here: a window's aggregate is a pure function of the
    records in it, so recomputing it yields the same answer or a *more complete* one as
    late records arrive. Overwriting is always correct, which is exactly the property
    that makes an at-least-once sink safe.
    """
    return [
        UpdateOne(
            # The compound natural key. Unique index enforces it; upsert makes a replay
            # of the same batch a no-op rather than a duplicate.
            {"station_id": row["station_id"], "window_start": row["window_start"]},
            {
                "$set": {
                    "window_end": row["window_end"],
                    "avg_temp_c": row["avg_temp_c"],
                    "min_temp_c": row["min_temp_c"],
                    "max_temp_c": row["max_temp_c"],
                    "max_wind_ms": row["max_wind_ms"],
                    "reading_count": row["reading_count"],
                }
            },
            upsert=True,
        )
        for row in rows
    ]


# --- the sinks --------------------------------------------------------------------
# Plumbing. foreachBatch hands you an ordinary batch DataFrame once per micro-batch;
# everything below is about getting it into Mongo without leaking connections or
# blowing up on an empty batch.


def _write(collection: str, build_ops, batch: DataFrame, batch_id: int) -> None:
    """Shape one micro-batch into upserts and send them in a single round trip.

    ``collect()`` is safe here only because the batches are tiny by construction:
    ``latest_per_station`` reduces to at most 8 rows, and a 5-minute window across 8
    stations is a similar order. On an unbounded batch this would pull the whole thing
    into driver memory -- the usual reason foreachBatch jobs fall over.
    """
    rows = [row.asDict() for row in batch.collect()]
    operations = build_ops(rows)
    if not operations:
        return  # bulk_write([]) raises; Spark emits empty batches routinely

    with mongo_client() as client:
        result = client[DATABASE][collection].bulk_write(operations, ordered=False)
        # ordered=False: one failing document must not abort the rest of the batch.
    print(
        f"[batch {batch_id}] {collection}: "
        f"{result.upserted_count} inserted, {result.modified_count} updated"
    )


def write_obs_latest(observations: DataFrame, *, checkpoint: str, trigger: str = "5 seconds"):
    """Stream the per-station latest reading into Mongo."""
    mode = {"availableNow": True} if trigger == "availableNow" else {"processingTime": trigger}
    return (
        observations.writeStream.outputMode("update")
        .foreachBatch(
            lambda batch, batch_id: _write(
                OBS_LATEST, latest_operations, latest_per_station(batch), batch_id
            )
        )
        .option("checkpointLocation", checkpoint)
        .trigger(**mode)
        .start()
    )


def write_metrics_5min(observations: DataFrame, *, checkpoint: str, trigger: str = "5 seconds"):
    """Stream closed 5-minute windows into Mongo.

    ``append`` output mode, which for a windowed aggregation means "emit a window only
    once the watermark has passed its end". A window is therefore written once, when it
    is final -- as opposed to ``update`` mode, which would rewrite every open window on
    every trigger and make the sink far chattier for no benefit.

    The consequence to be aware of: results lag by the watermark. A window covering
    12:00-12:05 is not written until event time reaches 12:15.
    """
    mode = {"availableNow": True} if trigger == "availableNow" else {"processingTime": trigger}
    return (
        five_minute_metrics(observations)
        .writeStream.outputMode("append")
        .foreachBatch(
            lambda batch, batch_id: _write(METRICS_5MIN, metrics_operations, batch, batch_id)
        )
        .option("checkpointLocation", checkpoint)
        .trigger(**mode)
        .start()
    )


def run(*, trigger: str = "5 seconds", kafka=None) -> None:
    """Entry point for ``skylake stream-serving``.

    A separate process from ``stream-bronze`` on purpose: the serving layer can be
    restarted, redeployed or fall behind without putting the archive at risk. Bronze is
    the thing that must never miss a record; Mongo is a view that can always be rebuilt
    from it.
    """
    from skylake.common import spark as spark_common
    from skylake.streaming.bronze_job import parse_observations, read_kafka_stream
    from skylake.streaming.validate import classify_rejects

    ensure_indexes()
    spark = spark_common.build_session("skylake-serving")

    kept = classify_rejects(parse_observations(read_kafka_stream(spark, kafka))).filter(
        "reject_reason is null"
    )

    queries = [
        write_obs_latest(
            kept, checkpoint=spark_common.checkpoint_path("obs_latest"), trigger=trigger
        ),
        write_metrics_5min(
            kept, checkpoint=spark_common.checkpoint_path("metrics_5min"), trigger=trigger
        ),
    ]

    if trigger == "availableNow":
        for query in queries:
            query.awaitTermination()
    else:
        spark.streams.awaitAnyTermination()
