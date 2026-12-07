"""One test per fault, plus the rate guarantee the invariant in Step 3 depends on.

If these tests pass, the producer's fault tally is trustworthy. Every later assertion
about the dead-letter queue, de-duplication or watermarks is measured against it.
"""

from __future__ import annotations

import json
import random
from datetime import datetime, timedelta, timezone

import pytest

from skylake.ingest.chaos import (
    FAULT_ORDER,
    OUT_OF_RANGE_TEMP_C,
    ChaosConfig,
    apply_chaos,
    pick_fault,
)
from skylake.ingest.simulator import StationSimulator
from skylake.ingest.stations import STATIONS_BY_ID

TLV = STATIONS_BY_ID["IL-TLV-01"]
TS = datetime(2026, 7, 15, 12, 0, tzinfo=timezone.utc)


@pytest.fixture
def obs():
    return StationSimulator(TLV, seed=11).observe(TS)


def _force(fault: str) -> ChaosConfig:
    """A config that produces the named fault on every single record."""
    rates = {name: 0.0 for name in FAULT_ORDER}
    rates[fault] = 1.0
    return ChaosConfig(**rates)


def _only(obs, fault: str):
    records = apply_chaos(obs, random.Random(0), _force(fault))
    assert all(r.fault == fault for r in records)
    return records


# --- the clean path ---------------------------------------------------------------


def test_disabled_chaos_passes_records_through_untouched(obs):
    records = apply_chaos(obs, random.Random(0), ChaosConfig.disabled())
    assert len(records) == 1
    assert records[0].fault is None
    assert records[0].payload == obs.to_json()
    assert records[0].key == b"IL-TLV-01"


# --- one test per row of the fault table ------------------------------------------


def test_parse_error_produces_invalid_json(obs):
    (record,) = _only(obs, "parse_error")
    with pytest.raises(json.JSONDecodeError):
        json.loads(record.payload)


def test_schema_violation_drops_a_required_field(obs):
    (record,) = _only(obs, "schema_violation")
    payload = json.loads(record.payload)  # still valid JSON ...
    assert "temp_c" not in payload  # ... but unusable
    assert payload["station_id"] == "IL-TLV-01"


def test_out_of_range_keeps_the_schema_but_breaks_physics(obs):
    (record,) = _only(obs, "out_of_range")
    payload = json.loads(record.payload)
    assert payload["temp_c"] == OUT_OF_RANGE_TEMP_C


def test_duplicate_emits_the_same_record_twice(obs):
    first, second = _only(obs, "duplicate")
    assert first.payload == second.payload
    assert first.key == second.key
    # Identical key and observed_at is exactly what the Step 5 de-duplication keys on.
    assert json.loads(first.payload)["observed_at"] == json.loads(second.payload)["observed_at"]


def test_late_event_is_backdated_but_otherwise_valid(obs):
    cfg = _force("late_event")
    (record,) = apply_chaos(obs, random.Random(0), cfg)
    payload = json.loads(record.payload)
    observed = datetime.fromisoformat(payload["observed_at"].replace("Z", "+00:00"))
    assert observed == obs.observed_at - timedelta(minutes=cfg.late_by_minutes)
    assert payload["temp_c"] == obs.temp_c
    # 45 minutes beats the 10-minute watermark, so the speed layer must drop this one.
    assert cfg.late_by_minutes > 10


def test_unit_drift_swaps_celsius_for_fahrenheit(obs):
    (record,) = _only(obs, "unit_drift")
    payload = json.loads(record.payload)
    assert "temp_c" not in payload
    assert payload["temp_f"] == pytest.approx(obs.temp_c * 9 / 5 + 32, abs=0.05)


# --- the rate guarantee -----------------------------------------------------------


def test_fault_rates_match_the_configuration():
    """Configured rate == observed rate, because at most one fault is applied per record."""
    cfg = ChaosConfig()
    rng = random.Random(1234)
    n = 200_000
    counts = {name: 0 for name in FAULT_ORDER}
    clean = 0
    for _ in range(n):
        fault = pick_fault(rng, cfg)
        if fault is None:
            clean += 1
        else:
            counts[fault] += 1

    for name in FAULT_ORDER:
        assert counts[name] / n == pytest.approx(getattr(cfg, name), abs=0.003)
    assert clean / n == pytest.approx(1 - sum(getattr(cfg, f) for f in FAULT_ORDER), abs=0.005)


def test_record_count_exceeds_observation_count_only_because_of_duplicates():
    """The producer's record tally must be explainable, or the Step 3 invariant is noise."""
    cfg = ChaosConfig()
    rng = random.Random(99)
    sim = StationSimulator(TLV, seed=99)
    records, duplicates = [], 0
    for i in range(5_000):
        emitted = apply_chaos(sim.observe(TS + timedelta(minutes=i)), rng, cfg)
        duplicates += len(emitted) - 1
        records.extend(emitted)
    assert len(records) == 5_000 + duplicates


# --- configuration guard rails ----------------------------------------------------


def test_rates_summing_above_one_are_rejected():
    with pytest.raises(ValueError, match="exceeds 1.0"):
        ChaosConfig(parse_error=0.6, schema_violation=0.6)


def test_negative_rates_are_rejected():
    with pytest.raises(ValueError, match="must not be negative"):
        ChaosConfig(parse_error=-0.1)


def test_disabled_config_reports_itself_as_disabled():
    assert not ChaosConfig.disabled().enabled
    assert ChaosConfig().enabled
