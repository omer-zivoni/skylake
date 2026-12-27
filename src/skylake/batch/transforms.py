"""Pure transformations for the batch layer: bronze -> silver -> gold.

Where the speed layer is fast and approximate, this is slow and correct. It reads
bronze — which kept *everything*, including the records the 10-minute watermark
dropped — and recomputes a whole day from scratch. That is the entire argument for
having two layers, and the reason the batch number is the one anyone reports.

The layer contract, which decides what each function may do:

    bronze   everything that could be represented. No judgement, no de-duplication.
    silver   one row per real observation, conformed, enriched, and *flagged* —
             bad readings are marked, never deleted. Someone investigating a broken
             sensor needs to see its output.
    gold     business numbers. Invalid readings are excluded here, where the
             exclusion is deliberate, counted, and visible as a completeness figure.

Every function here is DataFrame in, DataFrame out. No I/O, no session, no dates —
``jobs.py`` handles all of that.
"""

from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.window import Window

#: Physically possible ranges for a terrestrial weather station. Anything outside is a
#: broken sensor, not weather. Deliberately wide: the job is to catch nonsense like
#: 999 °C, not to second-guess an unusual but real reading.
VALID_RANGES = {
    "temp_c": (-90.0, 60.0),  # Vostok Station to Death Valley, with room to spare
    "humidity_pct": (0.0, 100.0),
    "wind_speed_ms": (0.0, 120.0),  # above this is a tornado, not a measurement
    "pressure_hpa": (850.0, 1100.0),
    # Accumulation since the station's previous reading, so the bound is per-reading
    # rather than per-day. 200 mm in one interval is a broken gauge at any sane
    # reporting rate; the world record for a *day* is around 1800 mm.
    "precip_mm": (0.0, 200.0),
}


def deduplicate(bronze: DataFrame) -> DataFrame:
    """Collapse repeated observations to one row per ``(station_id, observed_at)``.

    INPUT — bronze rows for one day.
    OUTPUT — the same columns, with duplicates removed.

    Bronze records that a message arrived twice, because that is what happened. Silver
    records the observation once, because the station only measured once. Both are
    correct at their own layer.

    **Which copy survives matters more than it looks.** The chaos injector's duplicates
    are byte-identical, so any choice gives the same answer — but a real duplicate can
    differ (a producer retry after a partial write, the same reading re-sent with a
    corrected field). Picking deterministically means a re-run produces the same silver
    table, which is what makes the backfill in ``jobs.py`` idempotent. Pick arbitrarily
    and two runs over identical input can disagree.

    Order by ``kafka_offset``: it is monotonic within a partition and unique across the
    topic, so "first arrival wins" is both meaningful and reproducible.

    ``dropDuplicates(["station_id", "observed_at"])`` would be one line instead of five,
    and is rejected for precisely that reason: it does not say which row survives, and
    Spark does not promise the same one twice. ``row_number()`` over an explicit window
    costs four extra lines and buys a reproducible table.
    """
    return (
        bronze.withColumn(
            "rn",
            F.row_number().over(
                Window.partitionBy("station_id", "observed_at").orderBy("kafka_offset")
            ),
        )
        .filter("rn = 1")
        .drop("rn")
    )


def flag_quality(observations: DataFrame) -> DataFrame:
    """Mark physically impossible readings. Never drop them.

    OUTPUT — the input columns plus::

        is_valid       BOOLEAN   every measured field within VALID_RANGES
        quality_flag   STRING    which field failed, or null when valid

    Flagging rather than filtering is the whole point of silver. A station reporting
    999 °C is evidence of a fault, and deleting the evidence makes the fault
    invisible — the station simply appears to go quiet. Gold excludes these rows and
    reports a completeness percentage, so the exclusion is counted rather than silent.

    ``quality_flag`` names the first field that failed, as ``"<field>_out_of_range"``:
    ``temp_c_out_of_range``, ``pressure_hpa_out_of_range``. The string is what an alert
    groups by, so it has to say which sensor to go and look at.

    A null measurement is **not** invalid. Nulls are absent, not wrong, and the rows
    that reach silver have already passed the Step 3 required-field check.

    ``between`` is what makes that work: ``null.between(lo, hi)`` is null rather than
    false, so a ``when`` on it never matches and an absent reading falls through the
    chain untouched. ``is_valid`` is then derived from the flag rather than computed
    separately, so the two can never disagree.

    The chain names each field explicitly instead of looping over ``VALID_RANGES``.
    Driving it from the dict would be shorter, but the explicit version is the one that
    reads like the contract it enforces -- see docs/DECISIONS.md.
    """
    return observations.withColumn(
        "quality_flag",
        F.when(~F.col("temp_c").between(*VALID_RANGES["temp_c"]), "temp_c_out_of_range")
        .when(
            ~F.col("humidity_pct").between(*VALID_RANGES["humidity_pct"]),
            "humidity_pct_out_of_range",
        )
        .when(
            ~F.col("wind_speed_ms").between(*VALID_RANGES["wind_speed_ms"]),
            "wind_speed_ms_out_of_range",
        )
        .when(
            ~F.col("pressure_hpa").between(*VALID_RANGES["pressure_hpa"]),
            "pressure_hpa_out_of_range",
        )
        .when(
            ~F.col("precip_mm").between(*VALID_RANGES["precip_mm"]),
            "precip_mm_out_of_range",
        )
        .otherwise(None),
    ).withColumn("is_valid", F.col("quality_flag").isNull())


def daily_metrics(silver: DataFrame) -> DataFrame:
    """One row per (station, day): the gold table.

    OUTPUT::

        station_id        STRING
        dt                DATE
        min_temp_c        DOUBLE   }
        max_temp_c        DOUBLE   } computed over VALID readings only
        avg_temp_c        DOUBLE   }
        max_wind_ms       DOUBLE   }
        total_precip_mm   DOUBLE   }
        reading_count     BIGINT   every row in silver for that day
        valid_count       BIGINT   how many were usable
        completeness_pct  DOUBLE   100 * valid_count / reading_count, 1 decimal place

    **Aggregate the valid rows; count all of them.** That asymmetry is the point. If
    invalid rows were filtered out before the aggregation, ``reading_count`` would also
    shrink and a station reporting pure nonsense would look perfectly healthy —
    completeness would read 100% because the denominator vanished with the numerator.

    This is where Tel Aviv's 41 °C live average becomes a defensible 14 °C: the speed
    layer averaged the 999s, gold excludes them and says so.

    The asymmetry is implemented by ``F.when(col("is_valid"), col(measure))``, which
    yields null for an invalid row. Spark's aggregates skip nulls, so that one
    expression excludes the bad readings from ``min``/``max``/``avg``/``sum`` while
    ``F.count("*")`` alongside it still counts every row. No filter is applied anywhere,
    which is why the denominator survives.
    """
    valid_temp = F.when(F.col("is_valid"), F.col("temp_c"))
    valid_wind = F.when(F.col("is_valid"), F.col("wind_speed_ms"))
    valid_precip = F.when(F.col("is_valid"), F.col("precip_mm"))

    return (
        silver.groupBy("station_id", "dt")
        .agg(
            F.min(valid_temp).alias("min_temp_c"),
            F.max(valid_temp).alias("max_temp_c"),
            F.avg(valid_temp).alias("avg_temp_c"),
            F.max(valid_wind).alias("max_wind_ms"),
            F.sum(valid_precip).alias("total_precip_mm"),
            F.count("*").alias("reading_count"),
            F.sum(F.col("is_valid").cast("int")).alias("valid_count"),
        )
        .withColumn(
            "completeness_pct", F.round(F.col("valid_count") / F.col("reading_count") * 100, 1)
        )
    )
