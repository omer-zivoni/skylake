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
from functools import reduce

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

#: The "still open" end of a validity period. Far enough out to be unambiguous, and a
#: real timestamp so range joins need no null handling.
FAR_FUTURE = datetime(9999, 12, 31, 0, 0, 0)

#: Where a station's **first** version starts.
#:
#: Not ``effective_from``. The dimension records when metadata was true, and for a
#: station's first version nobody knows when that began -- all we know is that it is
#: true now. Opening it at "now" orphans every observation older than the moment the
#: dimension was first built: the as-of join matches nothing and the fact comes back
#: with null metadata.
#:
#: That is not hypothetical. It shipped. See INCIDENTS.md 12 -- 33 of 922 silver rows,
#: exactly the 45-minute-late records, with null station_name and a passing quality gate.
FAR_PAST = datetime(1970, 1, 1, 0, 0, 0)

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

    One full outer join of the current rows against ``incoming`` produces all four cases
    at once -- matched, left-only (retired), right-only (new) -- and the four collapse
    into **two** projections, because three of them share a shape:

        from_history   every row that was current. Kept open if nothing changed,
                       closed at effective_from if it changed or the station is gone.
                       Covers unchanged, the closing half of changed, and retired.

        from_incoming  every row that should be open from now: brand-new stations and
                       the post-change version of changed ones.

    ``changed`` is the only case emitting two rows from one joined row, and a projection
    is strictly one-to-one -- which is the irreducible reason there is a union here at
    all rather than a single select.
    """

    closed = history.filter(~F.col("is_current"))
    current = history.filter(F.col("is_current"))

    joined = current.alias("h").join(incoming.alias("i"), on="station_id", how="full_outer")

    # station_id is merged by the join, so it is never null and cannot say which side
    # matched. These test a column only one side could have filled.
    in_history = F.col("h.valid_from").isNotNull()
    in_incoming = F.col("i.station_name").isNotNull()

    # eqNullSafe, not !=, so a change to or from null counts as a change.
    changed = reduce(
        lambda a, b: a | b,
        (~F.col(f"h.{field}").eqNullSafe(F.col(f"i.{field}")) for field in TRACKED),
    )
    # `changed` is already true for a retired station -- its incoming side is all null --
    # but relying on that would be working by accident. See docs/DECISIONS.md.
    closing = changed | ~in_incoming

    from_history = joined.where(in_history).select(
        "station_id",
        *(F.col(f"h.{field}").alias(field) for field in TRACKED),
        # The original, not effective_from: reopening an unchanged row would turn a
        # daily refresh into a daily version.
        F.col("h.valid_from").alias("valid_from"),
        F.when(closing, F.lit(effective_from)).otherwise(F.lit(FAR_FUTURE)).alias("valid_to"),
        (~closing).alias("is_current"),
    )

    from_incoming = joined.where(in_incoming & (~in_history | changed)).select(
        "station_id",
        *(F.col(f"i.{field}").alias(field) for field in TRACKED),
        # A station's first version reaches back to FAR_PAST; a new version of an
        # existing station starts when the change happened. `in_history` is exactly
        # that distinction -- it is false only for a station being seen for the
        # first time.
        F.when(in_history, F.lit(effective_from)).otherwise(F.lit(FAR_PAST)).alias("valid_from"),
        F.lit(FAR_FUTURE).alias("valid_to"),
        F.lit(True).alias("is_current"),
    )

    return closed.unionByName(from_history).unionByName(from_incoming)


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
