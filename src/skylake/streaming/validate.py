"""Deciding which records bronze can hold, and which must be quarantined.

The line this module draws:

    Bronze is a faithful record of everything that *could be represented*. It does not
    judge whether a value is sensible — 999 °C is physically impossible and perfectly
    storable, and removing it here would make bronze a curated view rather than an
    archive. Silver and the Step 6 quality gates are where judgement happens.

    The DLQ is for records bronze *cannot* represent: the payload did not parse, or a
    field bronze is keyed on is missing. There is no row to write.

So the test is not "is this record good?" but "can bronze hold it at all?".

Which gives:

    parse_error       malformed JSON, nothing extracted          -> DLQ
    schema_violation  parsed, but a required field is missing    -> DLQ
    unit_drift        temp_f sent instead of temp_c              -> DLQ
    out_of_range      temp_c = 999, storable and wrong           -> bronze, flagged later
    duplicate         a second identical message                 -> bronze, deduped in silver
    late_event        observed 45 minutes ago                    -> bronze, dropped by the watermark

``unit_drift`` is the interesting one. Structurally it looks identical to a missing
``temp_c`` — ``from_json`` ignores ``temp_f`` because it is not in the schema, so the
field simply comes back null. Reporting it as ``schema_violation`` would be true but
useless: "a field is missing" sends you looking for a dropped field, when the actual
cause is a producer emitting Fahrenheit. The reason you record is the reason someone
acts on, so it is worth detecting separately.
"""

from __future__ import annotations

from functools import reduce

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

#: Written into the DLQ envelope. Used to group and alert, so the names are a contract:
#: changing one breaks every dashboard and alert built on the topic.
PARSE_ERROR = "parse_error"
SCHEMA_VIOLATION = "schema_violation"
UNIT_DRIFT = "unit_drift"

REJECT_REASONS = (PARSE_ERROR, SCHEMA_VIOLATION, UNIT_DRIFT)

#: Absent from a parsed payload, bronze has nothing usable to store. ``station_id`` and
#: ``observed_at`` are the de-duplication key and the partition source; ``temp_c`` is the
#: measurement the table exists for.
REQUIRED_FIELDS = ("station_id", "observed_at", "temp_c")


def classify_rejects(parsed: DataFrame) -> DataFrame:
    """Add a ``reject_reason`` column: null to keep, otherwise why it is quarantined.

    INPUT — the output of ``parse_observations``: the 19 bronze columns.

    OUTPUT — the same columns plus ``reject_reason STRING``.

    Rows are never dropped here. A reason is attached and the routing happens later, so
    that ``count(in) == count(kept) + count(rejected)`` is arithmetic rather than hope.

    The checks are ordered, and the order is load-bearing — a malformed payload has every
    field null, so it would also match the missing-field test:

        1. ``parse_ok`` is false                      -> PARSE_ERROR
        2. ``temp_c`` null and ``temp_f`` in the raw  -> UNIT_DRIFT
        3. any of REQUIRED_FIELDS is null             -> SCHEMA_VIOLATION
        4. otherwise                                  -> null (keep)

    A ``when(...).when(...).otherwise(...)`` chain has exactly those semantics: evaluated
    in order, stopping at the first match.

    Detecting the Fahrenheit payload by substring-matching ``raw_value`` is crude, and
    the alternative is worse — reparsing every rejected payload against a second schema
    to recover a field the first schema deliberately excluded. What the crude version
    costs is a false ``unit_drift`` on a record that mentions ``temp_f`` elsewhere in its
    JSON, which no producer here can currently emit.

    ``reduce`` over ``REQUIRED_FIELDS`` builds the "any required field is null" condition
    from the tuple rather than restating the three names, so adding a required field is a
    one-line change in one place.
    """

    missing_required = reduce(
        lambda a, b: a | b,
        (F.col(f).isNull() for f in REQUIRED_FIELDS),
    )

    return parsed.withColumn(
        "reject_reason",
        F.when(~F.col("parse_ok"), PARSE_ERROR)
        .when(F.col("temp_c").isNull() & F.col("raw_value").contains("temp_f"), UNIT_DRIFT)
        .when(missing_required, SCHEMA_VIOLATION)
        .otherwise(F.lit(None).cast("string")),
    )


def to_dlq_records(rejected: DataFrame) -> DataFrame:
    """Shape quarantined rows into Kafka messages.

    OUTPUT — exactly two columns, because that is what the Kafka sink accepts:

        key    STRING    the original message key, so a replay lands on the same partition
        value  STRING    a JSON envelope

    The envelope, and why each field is in it:

        reason            machine-readable category -- what you group and alert on
        failed_at         when the pipeline rejected it (processing time)
        source_topic      }
        source_partition  } the coordinates. With these you can read the neighbouring
        source_offset     } messages and tell one bad record from a bad partition.
        raw_key           which station, even when the payload is unreadable
        raw_value         the original bytes. Without this the DLQ is a logging system
                          rather than a recovery system.

    ``to_json(struct(...))`` builds the whole envelope in one expression, and the
    ``alias`` on each struct field is what names the JSON keys.

    ``failed_at`` is ``current_timestamp()`` -- processing time, not event time. It
    records when the pipeline rejected the record, which is the question you ask of a
    DLQ; the event time is inside ``raw_value`` where it belongs.
    """
    return rejected.select(
        F.col("raw_key").alias("key"),
        F.to_json(
            F.struct(
                F.col("reject_reason").alias("reason"),
                F.current_timestamp().alias("failed_at"),
                F.col("kafka_topic").alias("source_topic"),
                F.col("kafka_partition").alias("source_partition"),
                F.col("kafka_offset").alias("source_offset"),
                F.col("raw_key"),
                F.col("raw_value"),
            )
        ).alias("value"),
    )
