"""The fixed set of weather stations this project observes.

Deliberately a hardcoded tuple rather than a database table. In a real system this would
be a feed from whoever owns station metadata; here it is the reference input to
``silver.station_dim``, which keeps the slowly-changing-dimension history built from it.
Keeping the source as plain data made that work about the modelling rather than the
plumbing.
"""

from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True)
class Station:
    station_id: str
    name: str
    lat: float
    lon: float
    elevation_m: float
    #: Mean annual temperature; the simulator's baseline for this station.
    base_temp_c: float


STATIONS: tuple[Station, ...] = (
    Station("IL-TLV-01", "Tel Aviv Coast", 32.0853, 34.7818, 5.0, 21.0),
    Station("IL-JRM-01", "Jerusalem Hills", 31.7683, 35.2137, 754.0, 17.5),
    Station("IL-BSH-01", "Beer Sheva Negev", 31.2518, 34.7913, 260.0, 20.5),
    Station("IL-EIL-01", "Eilat Gulf", 29.5577, 34.9519, 12.0, 25.5),
    Station("IL-HFA-01", "Haifa Bay", 32.7940, 34.9896, 30.0, 20.5),
    Station("DE-BER-01", "Berlin Tegel", 52.5200, 13.4050, 37.0, 10.0),
    Station("NO-OSL-01", "Oslo Fornebu", 59.9139, 10.7522, 20.0, 6.0),
    Station("ES-MAD-01", "Madrid Barajas", 40.4168, -3.7038, 667.0, 15.0),
)

STATIONS_BY_ID: dict[str, Station] = {s.station_id: s for s in STATIONS}
