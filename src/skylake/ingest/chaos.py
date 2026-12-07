"""The fault injector.

This module is the reason the rest of the project is worth building. A pipeline that only
ever sees clean data proves nothing; every interesting design decision downstream — the
dead-letter queue, the watermark, the de-duplication key, the quality gate — exists to
handle one of the faults defined here.

Each fault maps to a named test and to one row of the table in ``docs/DESIGN.md``:

    parse_error       malformed JSON            -> DLQ, reason=parse_error
    schema_violation  required field missing    -> DLQ, reason=schema_violation
    out_of_range      temp_c = 999              -> flagged in silver, excluded from gold
    duplicate         same key and timestamp    -> de-duplicated in silver
    late_event        observed 45 minutes ago   -> dropped by the watermark, kept by batch
    unit_drift        temp_f instead of temp_c  -> caught by validation, never averaged

At most one fault is applied per observation. That is a deliberate simplification: it
keeps the configured rates equal to the observed rates, so a test can assert on them.
"""

from __future__ import annotations

import json
import random
from dataclasses import dataclass, fields
from datetime import timedelta

from skylake.common.models import Observation, to_iso

#: Evaluated in this order against a single random draw, so the rates are mutually
#: exclusive and each one means "fraction of all observations", not "conditional on
#: surviving the previous check".
FAULT_ORDER = (
    "parse_error",
    "schema_violation",
    "out_of_range",
    "duplicate",
    "late_event",
    "unit_drift",
)

#: A temperature no terrestrial weather station will ever legitimately report.
OUT_OF_RANGE_TEMP_C = 999.0


@dataclass(frozen=True)
class ChaosConfig:
    """Per-fault probabilities. Must sum to at most 1.0."""

    parse_error: float = 0.02
    schema_violation: float = 0.02
    out_of_range: float = 0.02
    duplicate: float = 0.03
    late_event: float = 0.03
    unit_drift: float = 0.01
    late_by_minutes: int = 45

    def __post_init__(self) -> None:
        total = sum(getattr(self, name) for name in FAULT_ORDER)
        if total > 1.0:
            raise ValueError(f"fault probabilities sum to {total:.3f}, which exceeds 1.0")
        for f in fields(self):
            if f.name in FAULT_ORDER and getattr(self, f.name) < 0:
                raise ValueError(f"{f.name} must not be negative")

    @classmethod
    def disabled(cls) -> ChaosConfig:
        """All rates zero — the clean baseline used by most tests."""
        return cls(
            parse_error=0.0,
            schema_violation=0.0,
            out_of_range=0.0,
            duplicate=0.0,
            late_event=0.0,
            unit_drift=0.0,
        )

    @property
    def enabled(self) -> bool:
        return any(getattr(self, name) > 0 for name in FAULT_ORDER)


@dataclass(frozen=True)
class Record:
    """One thing to put on the wire, plus what we did to it.

    ``fault`` is ground truth known only to the producer. Tests use it to assert that the
    pipeline independently reached the same conclusion; it is never sent to Kafka.
    """

    key: bytes
    payload: bytes
    fault: str | None


def pick_fault(rng: random.Random, cfg: ChaosConfig) -> str | None:
    """Choose at most one fault from a single uniform draw."""
    if not cfg.enabled:
        return None
    r = rng.random()
    threshold = 0.0
    for name in FAULT_ORDER:
        threshold += getattr(cfg, name)
        if r < threshold:
            return name
    return None


def apply_chaos(obs: Observation, rng: random.Random, cfg: ChaosConfig) -> list[Record]:
    """Turn one observation into the records that actually get produced.

    Returns a list because ``duplicate`` emits the same record twice; every other
    outcome, including the clean path, returns exactly one.
    """
    fault = pick_fault(rng, cfg)
    if fault is None:
        return [Record(obs.key, obs.to_json(), None)]

    if fault == "parse_error":
        # Truncate the JSON mid-document: valid UTF-8, invalid JSON.
        broken = obs.to_json()[: max(8, len(obs.to_json()) // 2)]
        return [Record(obs.key, broken, fault)]

    if fault == "schema_violation":
        payload = obs.to_dict()
        del payload["temp_c"]
        return [Record(obs.key, _dump(payload), fault)]

    if fault == "out_of_range":
        payload = obs.to_dict()
        payload["temp_c"] = OUT_OF_RANGE_TEMP_C
        return [Record(obs.key, _dump(payload), fault)]

    if fault == "duplicate":
        # Byte-identical, same key: indistinguishable from a producer retry.
        record = Record(obs.key, obs.to_json(), fault)
        return [record, record]

    if fault == "late_event":
        payload = obs.to_dict()
        payload["observed_at"] = to_iso(obs.observed_at - timedelta(minutes=cfg.late_by_minutes))
        return [Record(obs.key, _dump(payload), fault)]

    if fault == "unit_drift":
        # The classic silent corruption: right field name family, wrong unit.
        payload = obs.to_dict()
        payload["temp_f"] = round(payload.pop("temp_c") * 9 / 5 + 32, 1)
        return [Record(obs.key, _dump(payload), fault)]

    raise AssertionError(f"unhandled fault: {fault}")


def _dump(payload: dict) -> bytes:
    return json.dumps(payload, separators=(",", ":")).encode("utf-8")
