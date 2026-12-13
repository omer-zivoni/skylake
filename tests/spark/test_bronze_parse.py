"""Specification for ``parse_observations``.

These tests are the brief. They fail with NotImplementedError until you write the
function; when they are all green, the transformation is correct and you can move on to
the streaming wiring.

The fixtures are built with the *real* chaos injector rather than hand-typed JSON, so
what these tests feed the parser is byte-for-byte what the producer puts on the topic.
"""

from __future__ import annotations

import random
from datetime import date, datetime, timezone

import pytest
from pyspark.sql.types import (
    BinaryType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from skylake.ingest.chaos import ChaosConfig, apply_chaos
from skylake.ingest.simulator import StationSimulator
from skylake.ingest.stations import STATIONS_BY_ID
from skylake.streaming.bronze_job import parse_observations

pytestmark = pytest.mark.spark

TLV = STATIONS_BY_ID["IL-TLV-01"]
TS = datetime(2026, 7, 15, 12, 30, 45, 123_000, tzinfo=timezone.utc)

#: Exactly the shape Spark's Kafka source produces.
KAFKA_SOURCE_SCHEMA = StructType(
    [
        StructField("key", BinaryType(), True),
        StructField("value", BinaryType(), True),
        StructField("topic", StringType(), True),
        StructField("partition", IntegerType(), True),
        StructField("offset", LongType(), True),
        StructField("timestamp", TimestampType(), True),
    ]
)

EXPECTED_COLUMNS = {
    "station_id",
    "observed_at",
    "ingested_at",
    "temp_c",
    "humidity_pct",
    "wind_speed_ms",
    "wind_dir_deg",
    "pressure_hpa",
    "precip_mm",
    "source",
    "schema_version",
    "raw_key",
    "raw_value",
    "parse_ok",
    "kafka_topic",
    "kafka_partition",
    "kafka_offset",
    "kafka_timestamp",
    "dt",
}


def observation():
    return StationSimulator(TLV, seed=17).observe(TS)


def records_for(fault: str | None):
    """Produce the bytes the real producer would send for a given fault."""
    from skylake.ingest.chaos import FAULT_ORDER

    if fault is None:
        cfg = ChaosConfig.disabled()
    else:
        cfg = ChaosConfig(**{name: (1.0 if name == fault else 0.0) for name in FAULT_ORDER})
    return apply_chaos(observation(), random.Random(0), cfg)


def kafka_df(spark, fault: str | None = None, *, partition: int = 3, offset: int = 4242):
    rows = [
        (r.key, r.payload, "weather.obs.raw", partition, offset + i, TS)
        for i, r in enumerate(records_for(fault))
    ]
    return spark.createDataFrame(rows, KAFKA_SOURCE_SCHEMA)


def one(spark, fault: str | None = None):
    return parse_observations(kafka_df(spark, fault)).collect()[0]


# --- the happy path ---------------------------------------------------------------


def test_every_expected_column_is_present(spark):
    assert set(parse_observations(kafka_df(spark)).columns) == EXPECTED_COLUMNS


def test_a_clean_record_becomes_typed_columns(spark):
    obs = observation()
    row = one(spark)
    assert row.parse_ok is True
    assert row.station_id == "IL-TLV-01"
    assert row.temp_c == pytest.approx(obs.temp_c)
    assert row.humidity_pct == pytest.approx(obs.humidity_pct)
    assert row.wind_dir_deg == obs.wind_dir_deg
    assert row.source == "simulator"
    assert row.schema_version == 1


def test_types_are_real_types_not_strings(spark):
    """If observed_at stays a string, windowing in Step 4 cannot work at all."""
    types = dict(parse_observations(kafka_df(spark)).dtypes)
    assert types["observed_at"] == "timestamp"
    assert types["ingested_at"] == "timestamp"
    assert types["temp_c"] == "double"
    assert types["wind_dir_deg"] == "int"
    assert types["dt"] == "date"
    assert types["parse_ok"] == "boolean"


def test_timestamps_are_parsed_as_utc(spark):
    """The payload carries a trailing Z. Interpreting it as local time shifts every
    daily aggregate by the host's UTC offset — on this machine, by two or three hours.

    Asserted via Spark-side formatting rather than on the collected Python value.
    ``collect()`` converts timestamps to the *driver's* local timezone, so comparing a
    collected datetime would pass in UTC and fail in Israel. Rendering inside Spark uses
    ``spark.sql.session.timeZone``, which ``build_session`` pins to UTC — so this test
    gives the same answer on your laptop and in CI.
    """
    from pyspark.sql.functions import date_format

    parsed = parse_observations(kafka_df(spark))
    rendered = parsed.select(
        date_format("observed_at", "yyyy-MM-dd HH:mm:ss.SSS").alias("t")
    ).collect()[0]
    assert rendered.t == "2026-07-15 12:30:45.123"


def test_dt_is_the_date_of_the_observation(spark):
    """Bronze is partitioned on dt, so this column decides which files a backfill
    rewrites. Deriving it from ingestion time instead would scatter a day's data."""
    assert one(spark).dt == date(2026, 7, 15)


def test_dt_comes_from_event_time_not_arrival_time(spark):
    """The midnight case, which is the only one that tells the two clocks apart.

    A reading taken at 23:50 but received by Kafka at 00:05 belongs to the *earlier*
    day. Derive dt from the Kafka timestamp instead and that record lands in tomorrow's
    partition — so a backfill of the 15th silently misses it, and both days' aggregates
    are wrong. Everywhere else in the suite the two clocks agree, so this is the test
    that actually pins the behaviour down.
    """
    observed = datetime(2026, 7, 15, 23, 50, tzinfo=timezone.utc)
    arrived_at_kafka = datetime(2026, 7, 16, 0, 5, tzinfo=timezone.utc)
    obs = StationSimulator(TLV, seed=5).observe(observed)
    rows = [(obs.key, obs.to_json(), "weather.obs.raw", 0, 1, arrived_at_kafka)]

    row = parse_observations(spark.createDataFrame(rows, KAFKA_SOURCE_SCHEMA)).collect()[0]
    assert row.dt == date(2026, 7, 15)


def test_kafka_coordinates_are_preserved(spark):
    """Without these, a bronze row cannot be traced back to the message it came from."""
    from pyspark.sql.functions import date_format

    row = one(spark)
    assert row.kafka_topic == "weather.obs.raw"
    assert row.kafka_partition == 3
    assert row.kafka_offset == 4242

    rendered = (
        parse_observations(kafka_df(spark))
        .select(date_format("kafka_timestamp", "yyyy-MM-dd HH:mm:ss").alias("t"))
        .collect()[0]
    )
    assert rendered.t == "2026-07-15 12:30:45"


def test_raw_value_holds_the_original_payload(spark):
    """Step 3 writes this to the DLQ, and Step 5 may reparse bronze after a parser fix."""
    row = one(spark)
    assert row.raw_value.startswith('{"station_id":"IL-TLV-01"')
    assert row.raw_value.endswith("}")


# --- the faults -------------------------------------------------------------------


def test_malformed_json_sets_parse_ok_false(spark):
    row = one(spark, "parse_error")
    assert row.parse_ok is False
    assert row.station_id is None
    assert row.temp_c is None


def test_malformed_json_still_keeps_the_raw_bytes(spark):
    """A DLQ you cannot replay from is just an expensive logging system."""
    row = one(spark, "parse_error")
    assert row.raw_value.startswith('{"station_id":"IL-TLV-01"')
    assert not row.raw_value.endswith("}")  # truncated mid-document


def test_the_kafka_key_survives_a_parse_failure(spark):
    """The only station identifier left when the payload is unreadable.

    ``station_id`` comes out of the JSON, so it is null for a parse error. The Kafka
    message key is outside the payload and survives — which is what lets Step 3 answer
    "which station is producing garbage?" and lets a DLQ replay be re-keyed to the same
    partition it came from.
    """
    row = one(spark, "parse_error")
    assert row.station_id is None
    assert row.raw_key == "IL-TLV-01"


def test_a_missing_field_still_counts_as_parsed(spark):
    """THE ONE PEOPLE GET WRONG.

    schema_violation is valid JSON. from_json fills the absent field with null and
    returns a perfectly good struct, so parse_ok must be TRUE. It is structurally fine
    and semantically broken, and Step 3 needs to tell those two apart: a parse error is
    a producer bug, a missing field is a contract violation. Different reasons,
    different fixes, different alerts.
    """
    row = one(spark, "schema_violation")
    assert row.parse_ok is True
    assert row.temp_c is None
    assert row.station_id == "IL-TLV-01"
    assert row.humidity_pct is not None


def test_unit_drift_is_invisible_to_the_schema(spark):
    """temp_f is not in OBSERVATION_SCHEMA, so from_json simply ignores it and temp_c
    comes back null. The record looks like a missing field, not like wrong units —
    which is exactly why unit drift is dangerous and needs its own check in Step 6."""
    row = one(spark, "unit_drift")
    assert row.parse_ok is True
    assert row.temp_c is None


def test_out_of_range_values_pass_straight_through(spark):
    """Bronze does not judge. 999 C is physically impossible and perfectly parseable;
    rejecting it here would mean bronze was no longer a faithful record of what arrived."""
    row = one(spark, "out_of_range")
    assert row.parse_ok is True
    assert row.temp_c == 999.0


def test_a_late_event_parses_normally_but_the_clocks_disagree(spark):
    """Nothing in Step 2 cares that this is late. The watermark in Step 4 will."""
    row = one(spark, "late_event")
    assert row.parse_ok is True
    assert row.observed_at < row.ingested_at
    assert (row.ingested_at - row.observed_at).total_seconds() == 45 * 60


def test_a_duplicate_produces_two_identical_rows(spark):
    """Both rows are valid and indistinguishable on the dedup key. Step 5 collapses
    them; Step 2 must not, because bronze records what arrived, not what was wanted."""
    rows = parse_observations(kafka_df(spark, "duplicate")).collect()
    assert len(rows) == 2
    assert rows[0].station_id == rows[1].station_id
    assert rows[0].observed_at == rows[1].observed_at
    assert rows[0].kafka_offset != rows[1].kafka_offset  # different messages, same content


# --- the invariant ----------------------------------------------------------------


def test_no_row_is_ever_dropped(spark):
    """parse_observations transforms; it does not filter. Every message in becomes
    exactly one row out. This is what makes count(raw) == count(bronze) + count(dlq)
    hold in Step 3 — the arithmetic only works if nothing vanishes in between."""
    from skylake.ingest.chaos import FAULT_ORDER

    for fault in (None, *FAULT_ORDER):
        source = kafka_df(spark, fault)
        assert parse_observations(source).count() == source.count(), f"dropped a {fault} row"
