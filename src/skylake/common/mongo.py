"""MongoDB connection and schema setup.

Mongo is the *serving* store, not a second copy of the lake. The distinction decides
everything about how these collections are shaped: Delta answers "what happened across
the last six months?" and Mongo answers "what is this station doing right now?". One is
optimised for scans, the other for point lookups.

So the documents here are **read-shaped**: pre-aggregated, keyed by exactly what the API
will ask for, and small enough that a query touches one index and one document.
"""

from __future__ import annotations

import os
from contextlib import contextmanager

from pymongo import ASCENDING, DESCENDING, MongoClient

DATABASE = "skylake"

#: One document per station, holding its most recent reading. Keyed on ``_id`` so an
#: upsert is a single-document operation with no index lookup at all.
OBS_LATEST = "obs_latest"

#: One document per (station, 5-minute window).
METRICS_5MIN = "metrics_5min"


def mongo_uri() -> str:
    # "mongo:27017" inside the compose network, "localhost:27017" from the host.
    return os.environ.get("MONGO_URI", "mongodb://localhost:27017")


@contextmanager
def mongo_client():
    """A client as a context manager, so connections are not leaked per micro-batch.

    ``foreachBatch`` runs on the driver once per batch. Opening a client per batch and
    never closing it exhausts the connection pool within an hour of a 5-second trigger.
    """
    client = MongoClient(mongo_uri(), serverSelectionTimeoutMS=5000)
    try:
        yield client
    finally:
        client.close()


def ensure_indexes() -> None:
    """Create the indexes the serving queries depend on. Idempotent.

    Called once at job startup rather than per batch: ``create_index`` on an existing
    index is a no-op, but it is still a round trip.
    """
    with mongo_client() as client:
        db = client[DATABASE]

        # obs_latest needs no secondary index: _id *is* station_id, and "give me this
        # station's latest reading" is a primary-key lookup. Deliberate -- picking the
        # natural key as _id avoids both an index and a uniqueness check.

        db[METRICS_5MIN].create_index(
            [("station_id", ASCENDING), ("window_start", DESCENDING)],
            name="station_window",
            unique=True,
        )
        # Compound and unique, in that field order, because the query is always
        # "this station, recent windows first". An index on window_start alone would
        # force a scan across every station.

        db[METRICS_5MIN].create_index(
            [("window_start", ASCENDING)],
            name="ttl_window_start",
            expireAfterSeconds=30 * 24 * 3600,
        )
        # TTL index: Mongo deletes documents older than 30 days by itself. The 5-minute
        # metrics are a live view, and the lake already holds the history -- without
        # this the collection grows without bound for data nobody queries.
