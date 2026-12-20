"""A seeded, physically plausible weather generator.

Why not only use the real Open-Meteo API? Three reasons, and they are all testing reasons:

1. The real API gives one observation per station per ~15 minutes. That is far too slow
   to exercise a streaming pipeline.
2. Real data is (mostly) clean. The interesting behaviour of this pipeline is what it does
   with *dirty* data, which we have to manufacture — see ``chaos.py``.
3. Seeded generation is reproducible, so tests can assert on exact values.

The physics here is intentionally crude. It only has to be plausible enough that a
range check or an outlier rule is meaningful.
"""

from __future__ import annotations

import math
import random
from datetime import datetime

from skylake.common.models import Observation, utcnow
from skylake.ingest.stations import Station

SOURCE = "simulator"

#: Peak-to-trough daily temperature swing. Larger inland, damped near the coast.
DIURNAL_AMPLITUDE_C = 6.0

#: Rain is modelled as a two-state process: dry, or raining at some mm/hour. Both the
#: transitions and the amount are drawn against *elapsed time*, never per reading.
#:
#: That is the whole point. ``precip_mm`` means "accumulation since this station's
#: previous reading", so a day's total is the same whether the station reports every
#: 400 ms or every 15 minutes — each reading carries its own slice of elapsed time.
#: It is also how real accumulation gauges report, and why they report that way.
#:
#: The alternative — a random amount per reading — makes the daily total a function of
#: the production rate. This simulator emits ~216,000 readings per station per day where
#: a real station emits ~96, so that version produced a once-in-a-century flood daily.
MEAN_DRY_SPELL_HOURS = 8.0
MEAN_WET_SPELL_HOURS = 1.5
TYPICAL_RAIN_MM_PER_HOUR = 4.0


def _seasonal_offset_c(ts: datetime, lat: float) -> float:
    """Northern-hemisphere seasonal swing, scaled by latitude.

    Day 201 (20 July) is the warmest point; the amplitude grows with distance from the
    equator, which is why Oslo moves far more across the year than Eilat.
    """
    day_of_year = ts.timetuple().tm_yday
    amplitude = 2.0 + 0.28 * abs(lat)
    return amplitude * math.sin(2 * math.pi * (day_of_year - 201) / 365.0 + math.pi / 2)


def _diurnal_offset_c(ts: datetime) -> float:
    """Daily cycle: coldest just before sunrise (~05:00), warmest mid-afternoon (~15:00)."""
    hour = ts.hour + ts.minute / 60.0
    return DIURNAL_AMPLITUDE_C * math.sin(2 * math.pi * (hour - 9.0) / 24.0)


class StationSimulator:
    """Generates a stream of observations for one station.

    Holds a small amount of state (``_temp_drift``) so that consecutive readings are
    correlated rather than independently random — real sensors wander, they do not
    teleport. That also means output depends on call *order*, which is exactly what the
    determinism test pins down.
    """

    def __init__(self, station: Station, seed: int = 0) -> None:
        self.station = station
        self._rng = random.Random(f"{station.station_id}:{seed}")
        self._temp_drift = 0.0
        self._pressure = 1013.25
        self._last_observed_at: datetime | None = None
        self._rain_mm_per_hour = 0.0

    def observe(self, ts: datetime | None = None) -> Observation:
        ts = ts or utcnow()
        st = self.station

        # Random walk, pulled gently back toward zero so it cannot run away.
        self._temp_drift = 0.85 * self._temp_drift + self._rng.gauss(0.0, 0.4)
        temp_c = (
            st.base_temp_c
            + _seasonal_offset_c(ts, st.lat)
            + _diurnal_offset_c(ts)
            - 0.0065 * st.elevation_m  # lapse rate: ~6.5 C per 1000 m
            + self._temp_drift
        )

        # Warm air holds more moisture, so relative humidity falls as temperature rises.
        humidity = 85.0 - 1.4 * (temp_c - st.base_temp_c) + self._rng.gauss(0.0, 4.0)

        self._pressure = 0.98 * self._pressure + 0.02 * 1013.25 + self._rng.gauss(0.0, 0.6)

        wind = abs(self._rng.gauss(3.0, 2.0))
        precip = self._accumulate_precipitation(ts)

        return Observation(
            station_id=st.station_id,
            observed_at=ts,
            ingested_at=ts,
            temp_c=round(temp_c, 1),
            humidity_pct=round(min(100.0, max(5.0, humidity)), 1),
            wind_speed_ms=round(wind, 1),
            wind_dir_deg=self._rng.randrange(0, 360),
            pressure_hpa=round(self._pressure, 1),
            precip_mm=precip,
            source=SOURCE,
        )

    def _accumulate_precipitation(self, ts: datetime) -> float:
        """Millimetres fallen since this station's previous reading.

        Clamped at zero for the first reading and for any backwards step, so a test that
        jumps between months cannot produce negative rainfall.
        """
        elapsed_hours = 0.0
        if self._last_observed_at is not None:
            elapsed_hours = max(0.0, (ts - self._last_observed_at).total_seconds() / 3600.0)
        self._last_observed_at = ts

        # Transition probability scales with elapsed time, so the weather behaves the
        # same at any reporting rate. Drawn per reading instead, a fast producer would
        # flicker between rain and sun several times a second.
        if self._rain_mm_per_hour > 0.0:
            if self._rng.random() < elapsed_hours / MEAN_WET_SPELL_HOURS:
                self._rain_mm_per_hour = 0.0
        elif self._rng.random() < elapsed_hours / MEAN_DRY_SPELL_HOURS:
            self._rain_mm_per_hour = abs(self._rng.gauss(0.0, TYPICAL_RAIN_MM_PER_HOUR)) + 0.2

        return round(self._rain_mm_per_hour * elapsed_hours, 4)


class FleetSimulator:
    """Round-robins over every station so each tick produces one observation."""

    def __init__(self, stations: tuple[Station, ...], seed: int = 0) -> None:
        self._sims = [StationSimulator(s, seed) for s in stations]
        self._i = 0

    def next(self, ts: datetime | None = None) -> Observation:
        sim = self._sims[self._i % len(self._sims)]
        self._i += 1
        return sim.observe(ts)
