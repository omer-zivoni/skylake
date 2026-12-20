"""The generator has to be boring and repeatable before anything built on it can be trusted."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone

import pytest

from skylake.common.models import Observation
from skylake.ingest.simulator import FleetSimulator, StationSimulator
from skylake.ingest.stations import STATIONS, STATIONS_BY_ID

TLV = STATIONS_BY_ID["IL-TLV-01"]
OSLO = STATIONS_BY_ID["NO-OSL-01"]
NOON_JULY = datetime(2026, 7, 15, 12, 0, tzinfo=timezone.utc)


def _series(station, seed: int, n: int = 50) -> list[Observation]:
    sim = StationSimulator(station, seed=seed)
    return [sim.observe(NOON_JULY + timedelta(minutes=5 * i)) for i in range(n)]


def test_same_seed_gives_identical_output():
    assert _series(TLV, seed=7) == _series(TLV, seed=7)


def test_different_seed_gives_different_output():
    assert _series(TLV, seed=7) != _series(TLV, seed=8)


def test_stations_do_not_share_a_random_stream():
    """Each station seeds off its own id, so two stations never move in lockstep."""
    tlv = [o.temp_c for o in _series(TLV, seed=7)]
    hfa = [o.temp_c for o in _series(STATIONS_BY_ID["IL-HFA-01"], seed=7)]
    assert tlv != hfa


@pytest.mark.parametrize("station", STATIONS, ids=lambda s: s.station_id)
def test_values_are_physically_plausible(station):
    """Every field must sit inside the range the Step 6 quality checks will enforce."""
    for obs in _series(station, seed=3, n=200):
        assert -60.0 < obs.temp_c < 60.0
        assert 5.0 <= obs.humidity_pct <= 100.0
        assert 0.0 <= obs.wind_speed_ms < 60.0
        assert 0 <= obs.wind_dir_deg < 360
        assert 950.0 < obs.pressure_hpa < 1070.0
        assert obs.precip_mm >= 0.0


def test_warmer_in_the_afternoon_than_before_dawn():
    """The diurnal cycle has to actually be a cycle, or windowed aggregates are meaningless."""
    sim = StationSimulator(TLV, seed=1)
    dawn = sim.observe(NOON_JULY.replace(hour=5))
    afternoon = sim.observe(NOON_JULY.replace(hour=15))
    assert afternoon.temp_c > dawn.temp_c


def test_latitude_drives_the_seasonal_swing():
    """Oslo should move far more between January and July than Tel Aviv does."""

    def swing(station):
        sim = StationSimulator(station, seed=1)
        january = sim.observe(NOON_JULY.replace(month=1, day=15))
        july = sim.observe(NOON_JULY)
        return july.temp_c - january.temp_c

    assert swing(OSLO) > swing(TLV)


def test_fleet_round_robins_every_station_once_per_cycle():
    fleet = FleetSimulator(STATIONS, seed=5)
    seen = [fleet.next(NOON_JULY).station_id for _ in range(len(STATIONS))]
    assert sorted(seen) == sorted(s.station_id for s in STATIONS)


def _daily_rainfall(step_seconds: int, seed: int = 7) -> float:
    """Total precipitation over 24 simulated hours at a given reporting interval."""
    sim = StationSimulator(TLV, seed=seed)
    start = datetime(2026, 11, 1, tzinfo=timezone.utc)
    readings = (24 * 3600) // step_seconds
    return sum(
        sim.observe(start + timedelta(seconds=step_seconds * i)).precip_mm for i in range(readings)
    )


@pytest.mark.parametrize("step_seconds", [1, 60, 900])
def test_daily_rainfall_is_plausible_at_any_reporting_rate(step_seconds):
    """THE PROPERTY THAT MAKES SUMMING precip_mm MEANINGFUL.

    ``precip_mm`` is accumulation since the previous reading, so each row carries its
    own slice of elapsed time and a day's total does not depend on how often the station
    reports. One reading per second and one per fifteen minutes both describe the same
    weather.

    The earlier version drew a random amount *per reading*. At one reading per second
    that produced roughly 4,300 mm in a day -- a once-in-a-century flood, every day,
    on every station. It passed every test, because no test looked at a whole day.

    Bounds are deliberately loose: this pins the order of magnitude, which is what
    changed, not the exact figure.
    """
    total = _daily_rainfall(step_seconds)
    assert 0.0 <= total < 300.0, f"{total:.1f} mm in a day at {step_seconds}s intervals"


def test_rainfall_scales_with_elapsed_time_not_with_reading_count():
    """Ten times the readings over the same period must not mean ten times the rain."""
    fast = _daily_rainfall(60)
    slow = _daily_rainfall(600)
    assert fast < 10 * max(slow, 1.0), "the total tracks reading count, not elapsed time"


def test_observed_at_keeps_millisecond_precision():
    """Guards the Step 5 de-duplication key.

    Found the hard way: at second precision, a station producing faster than once per
    second emits records with identical ``(station_id, observed_at)``. They are not
    duplicates, but de-duplication cannot tell the difference and would delete them.
    Silent data loss with no error anywhere — the worst failure mode there is.
    """
    ts = datetime(2026, 7, 15, 12, 0, 0, 123_000, tzinfo=timezone.utc)
    obs = StationSimulator(TLV, seed=1).observe(ts)
    assert obs.to_dict()["observed_at"] == "2026-07-15T12:00:00.123Z"


def test_observations_one_millisecond_apart_do_not_collide():
    sim = StationSimulator(TLV, seed=1)
    first = sim.observe(NOON_JULY)
    second = sim.observe(NOON_JULY + timedelta(milliseconds=1))
    dedup_key = lambda o: (o.station_id, o.to_dict()["observed_at"])  # noqa: E731
    assert dedup_key(first) != dedup_key(second)


def test_json_round_trip_preserves_the_contract():
    import json

    obs = _series(TLV, seed=2, n=1)[0]
    payload = json.loads(obs.to_json())
    assert payload["station_id"] == "IL-TLV-01"
    assert payload["observed_at"].endswith("Z")
    assert payload["schema_version"] == 1
    assert set(payload) == {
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
    }
