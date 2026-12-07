"""Pulls real current conditions from Open-Meteo.

Open-Meteo is free and needs no API key, which keeps the project runnable by anyone who
clones it. It gives one reading per station per call, so it is the *realism* source,
not the *volume* source — see ``simulator.py`` for why both exist.

API reference: https://open-meteo.com/en/docs
"""

from __future__ import annotations

from datetime import datetime, timezone

import requests

from skylake.common.models import Observation, utcnow
from skylake.ingest.stations import STATIONS, Station

SOURCE = "open-meteo"
ENDPOINT = "https://api.open-meteo.com/v1/forecast"
FIELDS = (
    "temperature_2m",
    "relative_humidity_2m",
    "wind_speed_10m",
    "wind_direction_10m",
    "surface_pressure",
    "precipitation",
)


def fetch(station: Station, timeout: float = 10.0) -> Observation:
    response = requests.get(
        ENDPOINT,
        params={
            "latitude": station.lat,
            "longitude": station.lon,
            "current": ",".join(FIELDS),
            "wind_speed_unit": "ms",
            "timezone": "UTC",
        },
        timeout=timeout,
    )
    response.raise_for_status()
    return parse(station, response.json())


def parse(station: Station, body: dict) -> Observation:
    """Map an Open-Meteo response onto our own schema.

    Split out from ``fetch`` so it can be unit-tested against a recorded fixture without
    touching the network — the same pure-function discipline the Spark transforms follow.
    """
    current = body["current"]
    observed_at = datetime.fromisoformat(current["time"]).replace(tzinfo=timezone.utc)
    return Observation(
        station_id=station.station_id,
        observed_at=observed_at,
        ingested_at=utcnow(),
        temp_c=float(current["temperature_2m"]),
        humidity_pct=float(current["relative_humidity_2m"]),
        wind_speed_ms=float(current["wind_speed_10m"]),
        wind_dir_deg=int(current["wind_direction_10m"]),
        pressure_hpa=float(current["surface_pressure"]),
        precip_mm=float(current["precipitation"]),
        source=SOURCE,
    )


def fetch_all(timeout: float = 10.0) -> list[Observation]:
    return [fetch(station, timeout) for station in STATIONS]
