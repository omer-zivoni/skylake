"""The whole pipeline, once, against real Kafka and real Mongo.

Every number here is checked against ``ledger`` — the fault counts the fixture injected
and never told the pipeline. That is what makes these assertions exact rather than
approximate, and it is the difference between a test and a demo.

The expensive work happens once in ``pipeline``; everything below it is a cheap
assertion on the result.
"""

from __future__ import annotations

import pytest

pytestmark = pytest.mark.e2e


@pytest.fixture(scope="module")
def pipeline(spark_session, ledger):
    """Run bronze, serving and batch end to end, then hand back what landed.

    Every streaming job uses ``trigger=availableNow``: drain what is in the topic and
    stop. A ``processingTime`` query would never terminate and the test would have to
    sleep for an arbitrary interval and hope — slow when it works, flaky when it does
    not. This is the reason that branch exists in ``write_bronze``.
    """
    from skylake.batch import jobs
    from skylake.common import spark as spark_common
    from skylake.common.mongo import DATABASE, METRICS_5MIN, mongo_client
    from skylake.streaming import bronze_job, serving

    bronze_job.run(trigger="availableNow")
    serving.run(trigger="availableNow")
    jobs.run(ledger["day"])

    read = spark_session.read.format("delta").load
    with mongo_client() as client:
        windows = list(client[DATABASE][METRICS_5MIN].find({}, {"_id": 0}))

    return {
        "bronze": read(spark_common.bronze_path()),
        "silver": read(spark_common.silver_path()),
        "gold": read(spark_common.gold_path()),
        "windows": windows,
    }


# --- the invariant, end to end ----------------------------------------------------


def test_every_message_is_accounted_for(pipeline, ledger, spark_session):
    """count(raw) == count(bronze) + count(dlq), against a known population.

    The same claim `make invariant` makes, but here the expected numbers come from the
    fixture rather than from counting the topic — so a bug that dropped records from
    *both* sides would still be caught.
    """
    from skylake.common.config import KafkaConfig

    config = KafkaConfig.from_env()

    def topic_count(name: str) -> int:
        return (
            spark_session.read.format("kafka")
            .option("kafka.bootstrap.servers", config.bootstrap_servers)
            .option("subscribe", name)
            .option("startingOffsets", "earliest")
            .option("endingOffsets", "latest")
            .load()
            .count()
        )

    raw = topic_count(config.topic_raw)
    dlq = topic_count(config.topic_dlq)
    bronze = pipeline["bronze"].count()

    assert raw == ledger["produced"], "the topic does not hold what we produced"
    assert bronze + dlq == raw, f"{raw} in, {bronze + dlq} out"
    assert dlq == ledger["rejected"], "the DLQ count must match the injected faults"


def test_each_reject_reason_matches_the_ledger(pipeline, ledger, spark_session):
    """Not just the total -- the breakdown. A classifier that put every reject in the
    wrong bucket would still satisfy a total-only assertion."""
    from pyspark.sql import functions as F

    from skylake.common.config import KafkaConfig

    config = KafkaConfig.from_env()
    dlq = (
        spark_session.read.format("kafka")
        .option("kafka.bootstrap.servers", config.bootstrap_servers)
        .option("subscribe", config.topic_dlq)
        .option("startingOffsets", "earliest")
        .option("endingOffsets", "latest")
        .load()
        .select(F.get_json_object(F.col("value").cast("string"), "$.reason").alias("reason"))
    )
    counts = {
        r["reason"]: r["n"]
        for r in dlq.groupBy("reason").count().withColumnRenamed("count", "n").collect()
    }

    for reason in ("parse_error", "schema_violation", "unit_drift"):
        assert counts.get(reason, 0) == ledger["all_faults"][reason], reason


# --- silver and gold --------------------------------------------------------------


def test_silver_removes_exactly_the_duplicates(pipeline, ledger):
    """bronze - silver == the number of duplicate pairs injected. Not "fewer rows"."""
    assert pipeline["bronze"].count() - pipeline["silver"].count() == ledger["duplicates"]


def test_silver_flags_exactly_the_out_of_range_readings(pipeline, ledger):
    invalid = pipeline["silver"].filter("not is_valid").count()
    assert invalid == ledger["out_of_range"]


def test_gold_has_one_row_per_station(pipeline, ledger):
    assert pipeline["gold"].count() == ledger["stations"]


def test_gold_excludes_the_impossible_readings(pipeline):
    """999 C is in bronze and in silver; it must not be in gold's aggregates."""
    assert pipeline["gold"].filter("max_temp_c > 60").count() == 0


def test_gold_counts_every_row_it_excluded(pipeline, ledger):
    from pyspark.sql import functions as F

    totals = (
        pipeline["gold"]
        .agg(F.sum("reading_count").alias("readings"), F.sum("valid_count").alias("valid"))
        .first()
    )
    assert totals["readings"] - totals["valid"] == ledger["out_of_range"]


# --- the speed layer --------------------------------------------------------------


def test_the_serving_layer_published_windows(pipeline):
    assert pipeline["windows"], "metrics_5min is empty"


def test_the_speed_layer_dropped_the_late_events(pipeline, ledger):
    """THE LAMBDA ARGUMENT, AS A TEST.

    The watermark is 10 minutes and the injected records are 45 minutes late, so the
    speed layer cannot have seen them. The batch layer reads bronze, where they landed
    regardless, and therefore counts more.

    This is the one assertion that distinguishes a two-layer architecture from a
    needlessly complicated one-layer architecture.
    """
    from pyspark.sql import functions as F

    speed_readings = sum(w["reading_count"] for w in pipeline["windows"])
    batch_readings = pipeline["gold"].agg(F.sum("reading_count")).first()[0]

    assert ledger["late"] > 0, "the fixture injected no late events; nothing to prove"
    assert speed_readings < batch_readings, (
        "the speed layer saw at least as much as the batch layer, which means the "
        "watermark dropped nothing -- either the late events are not late enough, or "
        "withWatermark is not being applied"
    )
