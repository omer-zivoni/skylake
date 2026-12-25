"""The station dimension, with history. Slowly-changing dimension, type 2.

The problem it solves. A station's metadata changes — it is re-sited, its sensor is
replaced, its recorded elevation is corrected. Today the silver job joins **today's**
values onto every row, so rebuilding last March silently uses this March's elevation.
The backfill is idempotent and reproducible and produces an answer that was never true.

SCD2 fixes it by keeping one row per *(station, period of validity)*. When an attribute
changes, the existing row is **closed** — its `valid_to` set to the moment of change —
and a new row opened. Nothing is ever updated in place, so a join on
``observed_at BETWEEN valid_from AND valid_to`` returns the values that were true when
the observation was made.

    type 1   overwrite in place; history is lost
    type 2   close the old row, open a new one; history is preserved  <- this
    type 3   keep a "previous value" column; one step of history only

**`valid_to` is a sentinel, not null.** An open row carries ``9999-12-31`` rather than
NULL. Nulls would mean every join needs ``(valid_to IS NULL OR observed_at < valid_to)``
— easy to write, easy to forget, and forgetting it silently drops every current row. A
sentinel makes the range join a plain ``BETWEEN`` that cannot be got wrong.
"""

from __future__ import annotations

from datetime import datetime

from pyspark.sql import DataFrame, SparkSession

#: The "still open" end of a validity period. Far enough out to be unambiguous, and a
#: real timestamp so range joins need no null handling.
FAR_FUTURE = datetime(9999, 12, 31, 0, 0, 0)

#: Attributes whose change opens a new version. `station_id` is the key, so it is not
#: here; a change to it is a different station, not a new version of this one.
TRACKED = ("station_name", "lat", "lon", "elevation_m")

DIM_SCHEMA = (
    "station_id STRING, station_name STRING, lat DOUBLE, lon DOUBLE, "
    "elevation_m DOUBLE, valid_from TIMESTAMP, valid_to TIMESTAMP, is_current BOOLEAN"
)


def apply_scd2(history: DataFrame, incoming: DataFrame, effective_from: datetime) -> DataFrame:
    """Fold a new snapshot of the registry into the dimension's history.

    INPUT ``history``  — the dimension as it stands, ``DIM_SCHEMA``. May be empty.
    INPUT ``incoming`` — the registry as it is now: ``station_id`` plus ``TRACKED``.
    OUTPUT — the **complete new history**, same schema as ``history``.

    Four cases, and every one of them is a test:

        unchanged     the station exists and no tracked attribute differs
                      -> its current row is left exactly as it is

        changed       a tracked attribute differs
                      -> close the current row (valid_to = effective_from,
                         is_current = false) AND open a new one from effective_from

        new           the station is not in history at all
                      -> open a row from effective_from

        retired       a station in history is absent from incoming
                      -> close its current row, open nothing

    Closed rows are **never touched again**. A row whose `is_current` is already false
    describes a period that has ended, and rewriting it would be rewriting history.

    This returns the whole history rather than issuing a MERGE. For eight stations that
    is simpler, pure, and testable without a Delta table; at a million rows you would
    want `DeltaTable.merge` so the untouched majority is not rewritten. The trade is
    worth stating out loud rather than discovering later.

    Hints:
      - Split ``history`` into the closed rows (passed through untouched) and the
        current ones (the only rows this function reasons about).
      - A full outer join of current-rows against ``incoming`` on ``station_id`` gives
        you all four cases at once: matched, left-only (retired), right-only (new).
      - ``reduce`` over ``TRACKED`` with ``|`` tells you whether anything changed. Use
        ``~a.eqNullSafe(b)`` rather than ``a != b``: a null on either side must count as
        a difference, and ``null != null`` is null, which ``where`` treats as false.

        PySpark has no ``isDistinctFrom``. Reaching for it is worse than a typo --
        ``Column.__getattr__`` is overloaded for struct field access, so a misspelled
        method silently becomes a Column referring to a field of that name, and the
        error you get is ``'Column' object is not callable`` pointing at the call
        rather than at the name.
      - Build each case as its own DataFrame and ``unionByName`` them. Clearer than one
        heroic select, and each piece can be eyeballed on its own.
    """
    raise NotImplementedError("Step 10: implement apply_scd2")


# --- plumbing ----------------------------------------------------------------------


def registry_snapshot(spark: SparkSession) -> DataFrame:
    """The station registry as it is right now, from ``ingest.stations``.

    In a real system this would be a feed from whoever owns station metadata. Here it is
    a hardcoded tuple, which is fine — the point of the exercise is what happens when it
    *changes*, not where it comes from.
    """
    from skylake.ingest.stations import STATIONS

    return spark.createDataFrame(
        [(s.station_id, s.name, s.lat, s.lon, s.elevation_m) for s in STATIONS],
        "station_id STRING, station_name STRING, lat DOUBLE, lon DOUBLE, elevation_m DOUBLE",
    )


def load_history(spark: SparkSession) -> DataFrame:
    from skylake.common import catalog

    path = catalog.path("silver.station_dim")
    try:
        return spark.read.format("delta").load(path)
    except Exception:  # noqa: BLE001 - the table does not exist on the first run
        return spark.createDataFrame([], DIM_SCHEMA)


def refresh(spark: SparkSession, effective_from: datetime | None = None) -> int:
    """Apply the current registry to the dimension. Returns the row count written."""
    from skylake.common import catalog
    from skylake.common.models import utcnow

    effective_from = effective_from or utcnow().replace(tzinfo=None)
    updated = apply_scd2(load_history(spark), registry_snapshot(spark), effective_from)
    updated.cache()
    count = updated.count()
    # Whole-table overwrite, because apply_scd2 returns the whole history. Safe here
    # precisely because the table is tiny; see the note in apply_scd2.
    updated.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(
        catalog.path("silver.station_dim")
    )
    updated.unpersist()
    return count


def as_of(dim: DataFrame, observations: DataFrame) -> DataFrame:
    """Join each observation to the dimension row that was valid when it was made.

    This is the whole payoff. ``observed_at`` decides which version of the station is
    used, so a rebuild of last March uses March's elevation rather than today's.

    A plain equi-join on ``station_id`` would match every version and multiply the fact
    table by the number of versions -- a row-count explosion that looks like duplicate
    data and is one of the classic ways to get SCD2 wrong.
    """
    from pyspark.sql import functions as F

    return observations.join(
        dim.select(
            F.col("station_id").alias("_dim_station"),
            "station_name",
            "lat",
            "lon",
            "elevation_m",
            "valid_from",
            "valid_to",
        ),
        on=(
            (observations["station_id"] == F.col("_dim_station"))
            & (observations["observed_at"] >= F.col("valid_from"))
            & (observations["observed_at"] < F.col("valid_to"))
        ),
        how="left",
    ).drop("_dim_station", "valid_from", "valid_to")
