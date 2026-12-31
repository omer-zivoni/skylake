"""An interactive REPL for inspecting the pipeline's transformations on real shapes.

    make explore

Drops you into a Python REPL with a SparkSession and a sample Kafka DataFrame already
built, so you can try one expression at a time instead of running the whole test suite
to see what a function does to a DataFrame. The JVM starts once and stays up.

Pre-loaded names:

    spark              a local SparkSession (no Maven packages, starts in ~3s)
    raw                a Kafka-shaped DataFrame: one clean record
    bad                the same, but the payload is truncated mid-document
    missing            valid JSON with temp_c removed
    every              one record of every kind, including a duplicate pair
    kafka_df(fault)    build one: kafka_df("late_event"), kafka_df(None), ...
    parse              parse_observations, re-imported from disk by reload()
    classify           classify_rejects
    to_dlq             to_dlq_records
    latest  metrics    serving layer: latest_per_station, five_minute_metrics
    dedup  flag  daily batch layer: deduplicate, flag_quality, daily_metrics
    bronze_day()       a Kafka-free sample day shaped like bronze, for the batch work
    topic()            the REAL Kafka topic as a batch DataFrame (`make peek` only)
    reload()           re-read bronze_job.py and validate.py from disk, rebinding all three
    F                  pyspark.sql.functions
    OBSERVATION_SCHEMA the target schema

``reload()`` re-imports the transformation modules from disk and rebinds the names
above, so an edit in the editor takes effect without restarting the JVM.

The four lines that make PERMISSIVE mode's behaviour visible — the subject of
INCIDENTS 4 — and the reason ``parse_ok`` keys off a field rather than the struct::

    decoded = every.select(F.col("value").cast("string").alias("raw_value"))
    parsed  = decoded.withColumn("obs", F.from_json("raw_value", OBSERVATION_SCHEMA))
    parsed.select("obs.*").show()
    parsed.select(F.col("obs").isNotNull()).show()   # True, even for garbage
"""

from __future__ import annotations

import os
import random
from datetime import datetime, timedelta, timezone

# F and OBSERVATION_SCHEMA are unused *here* but are the whole point of the REPL:
# pre-imported, so an expression can be typed without an import first.
from pyspark.sql import functions as F  # noqa: F401, N812

from skylake.common.config import KafkaConfig
from skylake.common.spark import build_session
from skylake.ingest.chaos import FAULT_ORDER, ChaosConfig, apply_chaos
from skylake.ingest.simulator import StationSimulator
from skylake.ingest.stations import STATIONS_BY_ID
from skylake.streaming.schema import OBSERVATION_SCHEMA  # noqa: F401

TLV = STATIONS_BY_ID["IL-TLV-01"]
TS = datetime(2026, 7, 15, 12, 30, 45, 123_000, tzinfo=timezone.utc)

# `make explore` keeps this False: no Ivy resolution, no jars, a session in ~3 seconds,
# and the fabricated frames below are enough to build a transformation against.
# `make peek` sets EXPLORE_KAFKA=1 to get the Kafka connector, so you can point the same
# function at the real topic. The first run downloads jars to ~/.ivy2 and takes a minute.
WITH_KAFKA = os.environ.get("EXPLORE_KAFKA") == "1"

spark = build_session("explore", with_packages=WITH_KAFKA)


def topic(name: str = "weather.obs.raw", starting: str = "earliest"):
    """Read a Kafka topic as a *batch* DataFrame — same six columns as the stream.

    Batch, not streaming, so you can call .count() and .show() on it. Needs EXPLORE_KAFKA=1,
    i.e. `make peek`.
    """
    if not WITH_KAFKA:
        raise RuntimeError("no Kafka jars here — use `make peek`, not `make explore`")
    return (
        spark.read.format("kafka")
        .option("kafka.bootstrap.servers", KafkaConfig.from_env().bootstrap_servers)
        .option("subscribe", name)
        .option("startingOffsets", starting)
        .load()
    )


# Same shape Spark's Kafka source produces, so what you build here behaves like the
# real thing.
KAFKA_SOURCE_SCHEMA = (
    "key BINARY, value BINARY, topic STRING, partition INT, offset BIGINT, timestamp TIMESTAMP"  # noqa: E501
)


def _records(fault: str | None):
    cfg = (
        ChaosConfig.disabled()
        if fault is None
        else ChaosConfig(**{n: (1.0 if n == fault else 0.0) for n in FAULT_ORDER})
    )
    return apply_chaos(StationSimulator(TLV, seed=17).observe(TS), random.Random(0), cfg)


def kafka_df(fault: str | None = None, offset: int = 4242):
    rows = [
        (r.key, r.payload, "weather.obs.raw", 3, offset + i, TS)
        for i, r in enumerate(_records(fault))
    ]
    return spark.createDataFrame(rows, KAFKA_SOURCE_SCHEMA)


def all_faults():
    """One record of every kind in a single DataFrame — the fastest way to eyeball
    whether a change handles every case at once."""
    df = kafka_df(None, offset=1000)
    for i, fault in enumerate(FAULT_ORDER, start=1):
        df = df.union(kafka_df(fault, offset=1000 + i * 10))
    return df


def bronze_day(day="2026-07-15"):
    """A small bronze-shaped day for working on the batch layer.

    8 rows for one station: two identical duplicates, one impossible temperature, one
    45-minute-late record, and four clean readings. Enough to exercise deduplicate,
    flag_quality and daily_metrics without touching Kafka.
    """
    from datetime import date as _date

    base = datetime.fromisoformat(f"{day}T12:00:00+00:00")
    d = _date.fromisoformat(day)
    rows = [
        #  minutes, temp, kafka_offset
        (0, 10.0, 100),
        (1, 12.0, 101),
        (1, 12.0, 102),  # duplicate of the row above: same observed_at
        (2, 999.0, 103),  # impossible
        (3, 14.0, 104),
        (4, 16.0, 105),
        (-45, 5.0, 106),  # 45 minutes late: the watermark dropped this, bronze kept it
        (6, 18.0, 107),
    ]
    return spark.createDataFrame(
        [
            ("IL-TLV-01", base + timedelta(minutes=m), t, 60.0, 3.0, 1013.0, 0.5, o, d)
            for m, t, o in rows
        ],
        "station_id STRING, observed_at TIMESTAMP, temp_c DOUBLE, humidity_pct DOUBLE, "
        "wind_speed_ms DOUBLE, pressure_hpa DOUBLE, precip_mm DOUBLE, "
        "kafka_offset BIGINT, dt DATE",
    )


raw = kafka_df(None)
bad = kafka_df("parse_error")
missing = kafka_df("schema_violation")
every = all_faults()


def reload():
    """Re-read the streaming modules from disk and rebind the shortcuts.

    Python caches imported modules, so editing a file has no effect on a running
    interpreter until you reload it. This keeps the JVM alive across edits, which turns
    a 4-second feedback loop into an instant one.

    Order matters: ``validate`` is reloaded before ``bronze_job`` because the latter
    imports from it, and a stale import would leave ``bronze_job`` pointing at the
    previous version.
    """
    import importlib

    from skylake.batch import transforms
    from skylake.streaming import bronze_job, serving, validate

    for module in (validate, bronze_job, serving, transforms):
        importlib.reload(module)

    globals().update(
        parse=bronze_job.parse_observations,
        classify=validate.classify_rejects,
        to_dlq=validate.to_dlq_records,
        latest=serving.latest_per_station,
        metrics=serving.five_minute_metrics,
        dedup=transforms.deduplicate,
        flag=transforms.flag_quality,
        daily=transforms.daily_metrics,
    )
    return bronze_job.parse_observations


parse = reload()

if __name__ == "__main__":
    print(__doc__)
    print(f"\n{every.count()} sample records loaded. spark.version = {spark.version}\n")
