"""Specification for the Mongo upsert builders. No Spark, no Mongo — pure dict shuffling.

``foreachBatch`` gives at-least-once delivery: a job that dies after writing to Mongo but
before committing its offset will replay the batch. Every assertion here is really about
one question — **is replaying this write harmless?**
"""

from __future__ import annotations

from datetime import datetime, timezone

import pytest

from skylake.streaming.serving import latest_operations, metrics_operations

T0 = datetime(2026, 7, 15, 12, 0, tzinfo=timezone.utc)
T1 = datetime(2026, 7, 15, 12, 5, tzinfo=timezone.utc)


def latest_row(station="IL-TLV-01", observed_at=T1, temp_c=21.5):
    return {
        "station_id": station,
        "observed_at": observed_at,
        "temp_c": temp_c,
        "humidity_pct": 60.0,
        "wind_speed_ms": 3.0,
        "pressure_hpa": 1013.0,
    }


def metric_row(station="IL-TLV-01", window_start=T0):
    return {
        "station_id": station,
        "window_start": window_start,
        "window_end": T1,
        "avg_temp_c": 21.0,
        "min_temp_c": 20.0,
        "max_temp_c": 22.0,
        "max_wind_ms": 5.0,
        "reading_count": 12,
    }


# --- obs_latest -------------------------------------------------------------------


def test_one_operation_per_row(spark_free=None):
    ops = latest_operations([latest_row("IL-TLV-01"), latest_row("NO-OSL-01")])
    assert len(ops) == 2


def test_the_station_is_the_document_id():
    """_id = station_id makes the upsert a primary-key operation: no secondary index,
    no uniqueness check, and uniqueness per station is guaranteed by construction."""
    (op,) = latest_operations([latest_row("IL-TLV-01")])
    assert op._filter["_id"] == "IL-TLV-01"


def test_it_is_an_upsert():
    """The document will not exist on the first write and must exist after it."""
    (op,) = latest_operations([latest_row()])
    assert op._upsert is True


def test_the_reading_is_written():
    (op,) = latest_operations([latest_row(temp_c=21.5)])
    update = op._doc["$set"]
    assert update["temp_c"] == 21.5
    assert update["observed_at"] == T1


def test_it_refuses_to_move_the_reading_backwards():
    """THE ONE THAT MATTERS.

    A replayed batch, or a late record, can carry an older observed_at than what is
    already stored. Keying only on _id would let it overwrite a fresher reading, and the
    "current" temperature would silently jump back in time -- a corruption no error ever
    reports.

    The filter has to mean "this document, and only if what it holds is older than
    this". Mongo matches no document otherwise, and the upsert becomes a no-op.
    """
    (op,) = latest_operations([latest_row(observed_at=T1)])
    assert "observed_at" in op._filter, "the filter must constrain on observed_at"
    assert op._filter["observed_at"]["$lt"] == T1


def test_the_guard_still_allows_the_very_first_write():
    """A subtlety worth getting right: on the first write there is no document, so
    there is no observed_at to compare against. Mongo's $lt does not match a missing
    field -- but an upsert whose filter matches nothing *inserts*, which is what makes
    this work. The guard blocks stale overwrites without blocking creation."""
    (op,) = latest_operations([latest_row()])
    assert op._upsert is True
    assert set(op._filter) == {"_id", "observed_at"}


def test_an_empty_batch_produces_no_operations():
    """Spark emits empty micro-batches routinely, and bulk_write([]) raises."""
    assert latest_operations([]) == []


# --- metrics_5min (the worked example, pinned so it cannot drift) -----------------


def test_metrics_are_keyed_on_station_and_window():
    (op,) = metrics_operations([metric_row()])
    assert op._filter == {"station_id": "IL-TLV-01", "window_start": T0}
    assert op._upsert is True


def test_metrics_need_no_ordering_guard():
    """A window's aggregate is a pure function of the records in it, so recomputing
    gives the same answer or a more complete one. Overwriting is always correct -- which
    is precisely what makes an at-least-once sink safe here."""
    (op,) = metrics_operations([metric_row()])
    assert "$lt" not in str(op._filter)


@pytest.mark.parametrize(
    "field", ["avg_temp_c", "min_temp_c", "max_temp_c", "max_wind_ms", "reading_count"]
)
def test_every_metric_is_written(field):
    (op,) = metrics_operations([metric_row()])
    assert field in op._doc["$set"]
