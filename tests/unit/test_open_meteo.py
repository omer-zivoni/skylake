"""Parsing is tested against a recorded response; the network is not part of the test."""

from __future__ import annotations

from datetime import datetime, timezone

from skylake.ingest import open_meteo
from skylake.ingest.stations import STATIONS_BY_ID

TLV = STATIONS_BY_ID["IL-TLV-01"]

# Trimmed from a real api.open-meteo.com/v1/forecast response.
SAMPLE = {
    "latitude": 32.08,
    "longitude": 34.78,
    "current_units": {"temperature_2m": "°C", "wind_speed_10m": "m/s"},
    "current": {
        "time": "2026-12-07T10:00",
        "interval": 900,
        "temperature_2m": 19.3,
        "relative_humidity_2m": 68,
        "wind_speed_10m": 4.1,
        "wind_direction_10m": 287,
        "surface_pressure": 1012.4,
        "precipitation": 0.0,
    },
}


def test_parses_a_real_response_into_our_schema():
    obs = open_meteo.parse(TLV, SAMPLE)
    assert obs.station_id == "IL-TLV-01"
    assert obs.observed_at == datetime(2026, 12, 7, 10, 0, tzinfo=timezone.utc)
    assert obs.temp_c == 19.3
    assert obs.humidity_pct == 68.0
    assert obs.wind_dir_deg == 287
    assert obs.source == "open-meteo"


def test_observed_at_is_timezone_aware():
    """Open-Meteo returns naive timestamps; treating them as local time would be a silent bug."""
    obs = open_meteo.parse(TLV, SAMPLE)
    assert obs.observed_at.tzinfo is not None
    assert obs.to_dict()["observed_at"] == "2026-12-07T10:00:00.000Z"


def test_ingested_at_is_not_the_observation_time():
    """Event time and processing time are different clocks. Step 4 depends on the distinction."""
    obs = open_meteo.parse(TLV, SAMPLE)
    assert obs.ingested_at >= obs.observed_at
