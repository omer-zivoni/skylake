"""Specification for the read API.

The fixture writes a small **real Delta table** with Spark rather than mocking the data
access. Mocking would test that the endpoint calls a function; this tests that the
endpoint returns the right rows from a table written by the actual pipeline code — which
is the only version of the question anyone cares about.

Mongo is not available here, so the endpoints that read it are expected to fail. That is
asserted explicitly rather than skipped: **"this half is down" is a behaviour worth
pinning**, and `/health` reporting per-backend status is the reason it can be.
"""

from __future__ import annotations

import datetime as dt
import os

import pytest

pytestmark = pytest.mark.spark

GOLD_SCHEMA = (
    "station_id STRING, dt DATE, min_temp_c DOUBLE, max_temp_c DOUBLE, "
    "avg_temp_c DOUBLE, max_wind_ms DOUBLE, total_precip_mm DOUBLE, "
    "reading_count BIGINT, valid_count BIGINT, completeness_pct DOUBLE"
)


@pytest.fixture(scope="module")
def client(tmp_path_factory):
    """A lake on disk, an API pointed at it, and a test client."""
    from fastapi.testclient import TestClient

    from skylake.common.spark import build_session

    data_dir = str(tmp_path_factory.mktemp("api-lake"))
    os.environ["SKYLAKE_DATA_DIR"] = data_dir
    # Nothing is listening on this port; the Mongo-backed endpoints must fail fast
    # rather than hang the suite for the default 30-second server-selection timeout.
    os.environ["MONGO_URI"] = "mongodb://127.0.0.1:1/?serverSelectionTimeoutMS=200"

    spark = build_session("api-fixture", with_packages=True)
    rows = [
        ("IL-TLV-01", dt.date(2026, 7, 14), 10.0, 20.0, 15.0, 5.0, 1.0, 100, 98, 98.0),
        ("IL-TLV-01", dt.date(2026, 7, 15), 12.0, 22.0, 17.0, 6.0, 0.0, 100, 90, 90.0),
        ("NO-OSL-01", dt.date(2026, 7, 15), -2.0, 4.0, 1.0, 3.0, 2.0, 100, 100, 100.0),
    ]
    (
        spark.createDataFrame(rows, GOLD_SCHEMA)
        .write.format("delta")
        .mode("overwrite")
        .partitionBy("dt")
        .save(f"{data_dir}/gold/daily_station_metrics")
    )

    # Imported after the environment is set: the module-level connection is lazy, but
    # the import itself reads config, and a stale value here would point the API at the
    # developer's real ./data.
    from skylake.serving import api

    api._connection = None
    with TestClient(api.app) as test_client:
        yield test_client

    for key in ("SKYLAKE_DATA_DIR", "MONGO_URI"):
        os.environ.pop(key, None)


# --- the front door ---------------------------------------------------------------


def test_the_root_is_not_a_404(client):
    """The first thing anyone sees when they paste the host into a browser. "Not Found"
    is a confusing answer from a service that is working."""
    body = client.get("/").json()
    assert body["service"] == "SkyLake"
    # Matched by prefix: the index documents query parameters alongside the path, and
    # an exact-match assertion would break every time one is added.
    assert any(path.startswith("/stations/{id}/daily") for path in body["endpoints"])
    assert body["docs"] == "/docs"


# --- the station dimension --------------------------------------------------------


def test_stations_lists_every_station(client):
    stations = client.get("/stations").json()
    assert len(stations) == 8
    assert {"station_id", "name", "lat", "lon", "elevation_m"} <= set(stations[0])


def test_an_unknown_station_is_a_404_not_an_empty_list(client):
    """An empty list reads as 'this station reported nothing', which is a different
    fact from 'there is no such station'. Conflating them sends someone looking for a
    data problem that does not exist."""
    assert client.get("/stations/NOPE-01/daily").status_code == 404


# --- gold, via DuckDB -------------------------------------------------------------


def test_daily_returns_the_stations_rows_newest_first(client):
    rows = client.get("/stations/IL-TLV-01/daily").json()
    assert [r["dt"] for r in rows] == ["2026-07-15", "2026-07-14"]


def test_daily_does_not_leak_other_stations(client):
    rows = client.get("/stations/NO-OSL-01/daily").json()
    assert len(rows) == 1
    assert rows[0]["min_temp_c"] == -2.0


def test_daily_filters_by_date_range(client):
    rows = client.get("/stations/IL-TLV-01/daily", params={"start": "2026-07-15"}).json()
    assert [r["dt"] for r in rows] == ["2026-07-15"]


def test_daily_carries_completeness(client):
    """The number that makes gold's exclusions honest has to reach the consumer, or
    the API presents a 90%-complete day exactly like a perfect one."""
    rows = client.get("/stations/IL-TLV-01/daily").json()
    assert rows[0]["completeness_pct"] == 90.0
    assert rows[0]["valid_count"] == 90
    assert rows[0]["reading_count"] == 100


# --- degraded operation -----------------------------------------------------------


def test_health_reports_each_backend_separately(client):
    """Mongo is unreachable in this fixture and DuckDB is fine. A single boolean would
    lose exactly the information an operator needs."""
    health = client.get("/health").json()
    assert health["backends"]["duckdb"]["ok"] is True
    assert "gold" in health["backends"]["duckdb"]["tables"]
    assert health["backends"]["mongo"]["ok"] is False
    assert health["ok"] is False


def test_history_still_works_while_the_live_half_is_down(client):
    """The two backends fail independently, which is the point of having two."""
    assert client.get("/stations/IL-TLV-01/daily").status_code == 200
