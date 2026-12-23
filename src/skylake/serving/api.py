"""A read API over the lakehouse.

**Which store answers which question is the whole design.** Two backends, and the split
is not arbitrary:

    MongoDB   "what is station X doing right now?"      point lookup by key, ms
              "how has it behaved in the last hour?"     small, indexed, pre-aggregated

    DuckDB    "what did last month look like?"           range scan over gold
              "which stations had poor completeness?"    columnar, full-table arithmetic

Mongo is wrong for the second kind — scanning months of history in a document store is
expensive and the documents are shaped for key lookups. DuckDB is wrong for the first —
reading a Delta log to answer "what is the current temperature" costs tens of
milliseconds to serve a single row that Mongo has indexed by primary key.

**Spark serves nothing.** A read API that started a JVM per request would be absurd, and
that is not an exaggeration: the Step 8 benchmark measured 13 seconds for a query DuckDB
answers in 0.09. Spark writes the tables; it does not read them for users.

That three-way split — stream processor, analytical engine, serving store — is the shape
most production data platforms actually have, and the reason this project has three
rather than one.
"""

from __future__ import annotations

import os
from datetime import date, datetime, timedelta, timezone

import duckdb
from fastapi import FastAPI, HTTPException, Query

from skylake.common.mongo import DATABASE, METRICS_5MIN, OBS_LATEST, mongo_client
from skylake.ingest.stations import STATIONS, STATIONS_BY_ID
from skylake.query.duck import connect

app = FastAPI(
    title="SkyLake",
    description="Read API over a weather-telemetry lakehouse. Mongo for now, DuckDB for history.",
    version="1.0.0",
)

#: One DuckDB connection for the process, cursors per request.
#:
#: Opening a connection per request would re-run `INSTALL delta; LOAD delta` and re-read
#: the transaction log every time — about 80 ms of avoidable work. A DuckDB connection
#: is not safe to share across threads, but `.cursor()` gives each request its own view
#: of the same database, which is.
_connection: duckdb.DuckDBPyConnection | None = None


def lake() -> duckdb.DuckDBPyConnection:
    global _connection
    if _connection is None:
        _connection = connect()
    return _connection.cursor()


def _known(station_id: str) -> None:
    if station_id not in STATIONS_BY_ID:
        raise HTTPException(404, f"unknown station: {station_id}")


@app.get("/")
def index() -> dict:
    """What this is and where to go.

    A bare 404 at the root is the first thing anyone sees when they paste the host into
    a browser, and "Not Found" is a confusing answer from a service that is working.
    """
    return {
        "service": "SkyLake",
        "docs": "/docs",
        "endpoints": {
            "/health": "per-backend status",
            "/stations": "the station dimension",
            "/stations/{id}/latest": "most recent reading (Mongo, by key)",
            "/stations/{id}/recent?hours=2": "5-minute windows (Mongo; speed layer, best-effort)",
            "/stations/{id}/daily?start=&end=": "daily metrics (DuckDB over gold; authoritative)",
            "/quality?limit=10": "quality-gate verdicts, blocked days included",
        },
        "note": (
            "live figures come from the speed layer and include invalid readings; "
            "daily figures come from gold, which excludes and counts them"
        ),
    }


@app.get("/health")
def health() -> dict:
    """Liveness plus a note on what each backend can currently answer.

    Deliberately reports per-backend status rather than one boolean. Mongo being down
    means live readings are unavailable while history still works, and a health check
    that collapses that into `{"ok": false}` tells an operator nothing about which half
    of the service to go and look at.
    """
    status: dict[str, object] = {"ok": True, "backends": {}}

    try:
        tables = [r[0] for r in lake().execute("SHOW TABLES").fetchall()]
        status["backends"]["duckdb"] = {"ok": True, "tables": tables}
    except Exception as exc:  # noqa: BLE001
        status["backends"]["duckdb"] = {"ok": False, "error": type(exc).__name__}
        status["ok"] = False

    try:
        with mongo_client() as client:
            client.admin.command("ping")
            count = client[DATABASE][OBS_LATEST].count_documents({})
        status["backends"]["mongo"] = {"ok": True, "stations_reporting": count}
    except Exception as exc:  # noqa: BLE001
        status["backends"]["mongo"] = {"ok": False, "error": type(exc).__name__}
        status["ok"] = False

    return status


@app.get("/stations")
def stations() -> list[dict]:
    """The station dimension. Static, so it is served from the code that defines it."""
    return [
        {
            "station_id": s.station_id,
            "name": s.name,
            "lat": s.lat,
            "lon": s.lon,
            "elevation_m": s.elevation_m,
        }
        for s in STATIONS
    ]


@app.get("/stations/{station_id}/latest")
def latest(station_id: str) -> dict:
    """The most recent reading. **Mongo**, by primary key.

    `_id` is the station id, so this is a single-document lookup with no index
    traversal. Answering it from gold instead would mean reading a day's partition to
    return one row.
    """
    _known(station_id)
    with mongo_client() as client:
        document = client[DATABASE][OBS_LATEST].find_one({"_id": station_id})
    if document is None:
        raise HTTPException(
            404, f"{station_id} has not reported yet, or the serving job is not running"
        )
    document.pop("_id", None)
    return document


@app.get("/stations/{station_id}/recent")
def recent(station_id: str, hours: int = Query(2, ge=1, le=24)) -> list[dict]:
    """Five-minute windows for the last few hours. **Mongo**, indexed on (station, time).

    Served from the speed layer, so these numbers include invalid readings — see
    `/stations/{id}/daily` for the figures that passed the quality gate.
    """
    _known(station_id)
    since = datetime.now(tz=timezone.utc) - timedelta(hours=hours)
    with mongo_client() as client:
        windows = list(
            client[DATABASE][METRICS_5MIN]
            .find({"station_id": station_id, "window_start": {"$gte": since}}, {"_id": 0})
            .sort("window_start", -1)
        )
    return windows


@app.get("/stations/{station_id}/daily")
def daily(
    station_id: str,
    start: date | None = None,
    end: date | None = None,
) -> list[dict]:
    """Daily metrics from gold. **DuckDB**, over a date range.

    This is the authoritative series: invalid readings excluded, and `completeness_pct`
    saying how many were excluded.
    """
    _known(station_id)
    rows = lake().execute(
        """
        SELECT dt, min_temp_c, max_temp_c, round(avg_temp_c, 2) AS avg_temp_c,
               max_wind_ms, round(total_precip_mm, 1) AS total_precip_mm,
               reading_count, valid_count, completeness_pct
        FROM gold
        WHERE station_id = ?
          AND (? IS NULL OR dt >= ?)
          AND (? IS NULL OR dt <= ?)
        ORDER BY dt DESC
        """,
        [station_id, start, start, end, end],
    )
    columns = [d[0] for d in rows.description]
    # strict=True: a mismatch between the described columns and a row would be a
    # DuckDB bug, but silently truncating to the shorter one would hide it.
    return [dict(zip(columns, row, strict=True)) for row in rows.fetchall()]


@app.get("/quality")
def quality(limit: int = Query(10, ge=1, le=100)) -> list[dict]:
    """Recent quality-gate verdicts, newest first. **Mongo**.

    Including the blocked ones. A day that failed the gate is the most interesting row
    this endpoint can return, and omitting it would make the API quietly disagree with
    the pipeline.
    """
    with mongo_client() as client:
        return list(client[DATABASE]["dq_runs"].find({}, {"_id": 0}).sort("dt", -1).limit(limit))


def run() -> None:
    import uvicorn

    uvicorn.run(app, host="0.0.0.0", port=int(os.environ.get("PORT", "8000")))
