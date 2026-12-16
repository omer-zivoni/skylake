"""Specification for ``classify_rejects`` and ``to_dlq_records``.

One test per row of the fault table, asserting both halves of each decision: that the
faults bronze cannot hold are quarantined with the right reason, and — just as
important — that the faults bronze *can* hold are left alone.

The second half is the one that is easy to get wrong. A validator that rejects too much
is as broken as one that rejects too little; it just fails in a direction nobody
notices until the data is missing.
"""

from __future__ import annotations

import json
import random
from datetime import datetime, timezone

import pytest

from skylake.ingest.chaos import FAULT_ORDER, ChaosConfig, apply_chaos
from skylake.ingest.simulator import StationSimulator
from skylake.ingest.stations import STATIONS_BY_ID
from skylake.streaming.bronze_job import parse_observations
from skylake.streaming.validate import (
    PARSE_ERROR,
    SCHEMA_VIOLATION,
    UNIT_DRIFT,
    classify_rejects,
    to_dlq_records,
)
from tests.spark.test_bronze_parse import KAFKA_SOURCE_SCHEMA

pytestmark = pytest.mark.spark

TLV = STATIONS_BY_ID["IL-TLV-01"]
TS = datetime(2026, 7, 15, 12, 30, 45, 123_000, tzinfo=timezone.utc)


def _records(fault: str | None):
    cfg = (
        ChaosConfig.disabled()
        if fault is None
        else ChaosConfig(**{n: (1.0 if n == fault else 0.0) for n in FAULT_ORDER})
    )
    return apply_chaos(StationSimulator(TLV, seed=17).observe(TS), random.Random(0), cfg)


def classified(spark, fault: str | None, *, offset: int = 4242):
    rows = [
        (r.key, r.payload, "weather.obs.raw", 3, offset + i, TS)
        for i, r in enumerate(_records(fault))
    ]
    df = spark.createDataFrame(rows, KAFKA_SOURCE_SCHEMA)
    return classify_rejects(parse_observations(df))


def reason_for(spark, fault: str | None) -> str | None:
    return classified(spark, fault).collect()[0].reject_reason


# --- what must be quarantined -----------------------------------------------------


def test_malformed_json_is_a_parse_error(spark):
    assert reason_for(spark, "parse_error") == PARSE_ERROR


def test_a_missing_required_field_is_a_schema_violation(spark):
    assert reason_for(spark, "schema_violation") == SCHEMA_VIOLATION


def test_fahrenheit_is_reported_as_unit_drift_not_as_a_missing_field(spark):
    """Structurally identical to a missing temp_c -- from_json ignores temp_f because it
    is not in the schema, so the field comes back null either way.

    Reporting it as schema_violation would be true and useless: it sends whoever reads
    the alert looking for a dropped field, when the cause is a producer emitting the
    wrong unit. The reason recorded is the reason someone acts on.
    """
    assert reason_for(spark, "unit_drift") == UNIT_DRIFT


def test_parse_error_wins_over_schema_violation(spark):
    """Ordering is load-bearing. A malformed payload has every field null, so it matches
    the missing-field test too. Checking parse_ok first keeps the reason accurate."""
    row = classified(spark, "parse_error").collect()[0]
    assert row.reject_reason == PARSE_ERROR
    assert row.station_id is None  # would also have matched SCHEMA_VIOLATION


# --- what must NOT be quarantined -------------------------------------------------


def test_a_clean_record_is_kept(spark):
    assert reason_for(spark, None) is None


def test_an_impossible_temperature_is_kept(spark):
    """999 C is wrong, not unrepresentable. Bronze is an archive of what arrived;
    dropping it here would quietly make the archive a curated view, and the evidence of
    a broken sensor would be gone. Step 6 excludes it from gold."""
    row = classified(spark, "out_of_range").collect()[0]
    assert row.reject_reason is None
    assert row.temp_c == 999.0


def test_a_late_event_is_kept(spark):
    """Perfectly valid, merely stale. The Step 4 watermark drops it from the speed layer
    and the Step 5 batch layer recovers it -- neither is the DLQ's business."""
    assert reason_for(spark, "late_event") is None


def test_both_copies_of_a_duplicate_are_kept(spark):
    """Bronze records what arrived, including the fact that it arrived twice.
    De-duplication is silver's job, where it can be done deliberately and measured."""
    rows = classified(spark, "duplicate").collect()
    assert len(rows) == 2
    assert all(r.reject_reason is None for r in rows)


# --- the invariant ----------------------------------------------------------------


def test_nothing_is_dropped_and_every_row_is_decided(spark):
    """The arithmetic behind count(raw) == count(bronze) + count(dlq).

    classify_rejects routes; it never filters. Every input row comes out with exactly
    one verdict, and the two sides must account for all of them.
    """
    for fault in (None, *FAULT_ORDER):
        df = classified(spark, fault)
        kept = df.filter("reject_reason is null").count()
        quarantined = df.filter("reject_reason is not null").count()
        assert kept + quarantined == df.count(), f"{fault}: a row escaped classification"
        assert df.count() == len(_records(fault)), f"{fault}: row count changed"


def test_every_reason_used_is_a_declared_one(spark):
    """Typos in a reason string are invisible until an alert silently matches nothing."""
    from skylake.streaming.validate import REJECT_REASONS

    for fault in FAULT_ORDER:
        for row in classified(spark, fault).collect():
            assert row.reject_reason is None or row.reject_reason in REJECT_REASONS


# --- the DLQ envelope -------------------------------------------------------------


def dlq_row(spark, fault: str):
    rejected = classified(spark, fault).filter("reject_reason is not null")
    return to_dlq_records(rejected).collect()[0]


def test_the_sink_gets_exactly_key_and_value(spark):
    """Kafka's sink accepts `key` and `value` and nothing else; an extra column is an
    error at start(), not at compile time."""
    rejected = classified(spark, "parse_error").filter("reject_reason is not null")
    assert set(to_dlq_records(rejected).columns) == {"key", "value"}


def test_the_key_is_the_original_station_so_a_replay_lands_on_the_same_partition(spark):
    assert dlq_row(spark, "parse_error").key == "IL-TLV-01"


def test_the_envelope_carries_the_reason_and_the_coordinates(spark):
    envelope = json.loads(dlq_row(spark, "schema_violation").value)
    assert envelope["reason"] == SCHEMA_VIOLATION
    assert envelope["source_topic"] == "weather.obs.raw"
    assert envelope["source_partition"] == 3
    assert envelope["source_offset"] == 4242
    assert envelope["raw_key"] == "IL-TLV-01"
    assert envelope["failed_at"]


def test_the_envelope_carries_the_original_bytes(spark):
    """The difference between a DLQ you can replay from and an expensive log."""
    envelope = json.loads(dlq_row(spark, "parse_error").value)
    assert envelope["raw_value"].startswith('{"station_id":"IL-TLV-01"')
    assert not envelope["raw_value"].endswith("}")  # the truncated original, intact


def test_the_envelope_is_valid_json_for_every_reason(spark):
    for fault in ("parse_error", "schema_violation", "unit_drift"):
        envelope = json.loads(dlq_row(spark, fault).value)
        assert set(envelope) >= {
            "reason",
            "failed_at",
            "source_topic",
            "source_partition",
            "source_offset",
            "raw_key",
            "raw_value",
        }
