"""The Spark-side mirror of ``skylake.common.models.Observation``.

Two representations of one contract, in two languages, that must stay in step. There is
a test that fails if they drift (``tests/spark/test_schema.py``) — without it, adding a
field to the dataclass would silently produce a column of nulls in bronze.

**The schema is declared, never inferred.** Spark cannot infer a schema from a stream
(it would have to read the whole thing first), and inferring from a sample is worse than
useless: the day a malformed batch arrives, the inferred schema changes and the table
shape changes with it.
"""

from __future__ import annotations

from pyspark.sql.types import (
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

#: Mirrors Observation field-for-field, in declaration order.
#:
#: Every field is nullable (the ``True`` argument). That is deliberate and it is not
#: laziness: ``from_json`` in PERMISSIVE mode fills missing fields with null rather than
#: failing, which is precisely how a ``schema_violation`` record survives parsing with a
#: null ``temp_c``. Declaring a field non-nullable would turn a recoverable data problem
#: into a job crash.
OBSERVATION_SCHEMA = StructType(
    [
        StructField("station_id", StringType(), True),
        StructField("observed_at", TimestampType(), True),
        StructField("ingested_at", TimestampType(), True),
        StructField("temp_c", DoubleType(), True),
        StructField("humidity_pct", DoubleType(), True),
        StructField("wind_speed_ms", DoubleType(), True),
        StructField("wind_dir_deg", IntegerType(), True),
        StructField("pressure_hpa", DoubleType(), True),
        StructField("precip_mm", DoubleType(), True),
        StructField("source", StringType(), True),
        StructField("schema_version", IntegerType(), True),
    ]
)

#: Columns carried through to bronze on top of the observation's own fields.
#:
#: ``raw_value`` is the undecoded original. Keeping it costs storage and buys the ability
#: to reprocess bronze after fixing a parser bug, without going back to Kafka — which may
#: have aged the records out by then. The Kafka coordinates make every bronze row
#: traceable to the exact message it came from.
BRONZE_METADATA_COLUMNS = (
    "raw_key",
    "raw_value",
    "parse_ok",
    "kafka_topic",
    "kafka_partition",
    "kafka_offset",
    "kafka_timestamp",
    "dt",
)
