"""The one record type that flows through the whole pipeline.

``Observation`` is the contract between the producer and everything downstream. The
Spark-side schema in ``skylake.streaming`` must stay in step with it; ``schema_version``
exists so that when they drift, the pipeline can tell rather than guess.
"""

from __future__ import annotations

import json
from dataclasses import asdict, dataclass
from datetime import datetime, timezone

SCHEMA_VERSION = 1


def utcnow() -> datetime:
    return datetime.now(tz=timezone.utc)


def to_iso(ts: datetime) -> str:
    """Render a timestamp as RFC-3339 with a trailing ``Z``.

    Spark's ``from_json`` parses this without a format string, and it sorts
    lexicographically — both useful properties further down the pipeline.

    **Millisecond precision is load-bearing, not cosmetic.** ``(station_id, observed_at)``
    is the de-duplication key in Step 5. At second precision a station producing faster
    than 1 record/second generates colliding keys, and de-duplication would silently
    delete legitimate observations — wrong numbers, no error. Real stations report every
    15 minutes so this never shows up in production data; the simulator compresses time,
    which is exactly the kind of thing a simulator is for.
    """
    return ts.astimezone(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


@dataclass(frozen=True)
class Observation:
    station_id: str
    observed_at: datetime
    ingested_at: datetime
    temp_c: float
    humidity_pct: float
    wind_speed_ms: float
    wind_dir_deg: int
    pressure_hpa: float
    precip_mm: float
    source: str
    schema_version: int = SCHEMA_VERSION

    def to_dict(self) -> dict:
        d = asdict(self)
        d["observed_at"] = to_iso(self.observed_at)
        d["ingested_at"] = to_iso(self.ingested_at)
        return d

    def to_json(self) -> bytes:
        return json.dumps(self.to_dict(), separators=(",", ":")).encode("utf-8")

    @property
    def key(self) -> bytes:
        """Kafka partition key.

        Keying by station guarantees that every observation for a station lands on the
        same partition, and therefore stays in order. The de-duplication and windowing
        logic downstream relies on that.
        """
        return self.station_id.encode("utf-8")
