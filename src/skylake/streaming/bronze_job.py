"""Step 2: Kafka -> bronze Delta.

YOUR JOB. Four functions are stubbed out below; the tests in ``tests/spark/`` are the
specification. Work top to bottom:

    make test-spark          # all failing to start with
    # implement parse_observations  -> most of the tests go green
    # implement the three streaming functions -> `make stream` works end to end

Read ``docs/STEP2.md`` first. It explains the concepts, in the order you need them.

The design that matters, before you start:

``parse_observations`` is a **pure DataFrame transformation** — DataFrame in, DataFrame
out, no I/O, no session, no Kafka. That is what lets the tests feed it a hand-built
DataFrame and assert on exact values. Every transformation in this project follows that
rule, and it is the single biggest reason this pipeline is testable at all. The streaming
functions around it do nothing but wire it to a source and a sink.
"""

from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import col, from_json, to_date

from skylake.common import spark as spark_common  # noqa: F401  (you will need it)
from skylake.common.config import KafkaConfig
from skylake.streaming.schema import OBSERVATION_SCHEMA


def parse_observations(raw: DataFrame) -> DataFrame:
    """Turn raw Kafka rows into typed observation rows.

    INPUT — exactly what Spark's Kafka source produces:

        key            BINARY      the station id, as bytes
        value          BINARY      the JSON payload, as bytes
        topic          STRING
        partition      INT
        offset         BIGINT
        timestamp      TIMESTAMP   when Kafka received it (processing time)

    OUTPUT — every one of these columns, in any order:

        station_id     STRING      } the eleven fields of OBSERVATION_SCHEMA,
        observed_at    TIMESTAMP   } lifted out of the parsed struct into
        ingested_at    TIMESTAMP   } top-level columns. Null when absent or
        temp_c         DOUBLE      } when the payload did not parse.
        humidity_pct   DOUBLE      }
        wind_speed_ms  DOUBLE      }
        wind_dir_deg   INT         }
        pressure_hpa   DOUBLE      }
        precip_mm      DOUBLE      }
        source         STRING      }
        schema_version INT         }

        raw_key         STRING     the Kafka message key, UTF-8 decoded
        raw_value       STRING     the original payload, UTF-8 decoded
        parse_ok        BOOLEAN    did it parse as JSON at all?
        kafka_topic     STRING     }
        kafka_partition INT        } renamed from the Kafka columns, so that
        kafka_offset    BIGINT     } `timestamp` never collides with our own
        kafka_timestamp TIMESTAMP  } time fields
        dt              DATE       date of observed_at — the bronze partition column

    THE DISTINCTION THAT MATTERS, and the thing most people get wrong:

        malformed JSON        -> parse_ok = FALSE   (a producer bug)
        valid JSON, no temp_c -> parse_ok = TRUE    (a contract violation)

    A ``schema_violation`` record parses perfectly well. It is structurally fine and
    semantically broken. Step 3 is built on telling those two apart, because they have
    different causes, different fixes and different alerts. If your ``parse_ok`` is true
    only when every field is present, the tests will tell you.

    THE TRAP, and it is a good one:

        ``from_json`` defaults to PERMISSIVE mode, and PERMISSIVE does not do what the
        name suggests. On malformed input it returns a *struct whose every field is
        null* — NOT a null struct. So ``col("obs").isNotNull()`` is TRUE even for
        complete garbage, and the obvious implementation of ``parse_ok`` is true for
        everything. What you actually have to distinguish is:

            malformed JSON        -> struct with ALL fields null
            valid JSON, no temp_c -> struct with ONLY temp_c null

        Which single field, present in every well-formed message, separates those?

    Hints, in the order you will want them:
      - ``col("value").cast("string")`` decodes the bytes.
      - ``from_json(json_string, OBSERVATION_SCHEMA)`` gives you a struct column.
      - ``obs.*`` in a ``select`` explodes a struct into top-level columns.
      - ``to_date(...)`` for ``dt``.
      - ``isNotNull()`` on the right column for ``parse_ok`` — see the trap above.
    """
    # Stage 1 — everything that comes off the Kafka envelope. `value` is used twice:
    # kept verbatim as raw_value (so a DLQ record can be replayed, and so bronze can be
    # reparsed after a parser fix) and, below, parsed.
    decoded = raw.select(
        col("key").cast("string").alias("raw_key"),
        col("value").cast("string").alias("raw_value"),
        col("topic").alias("kafka_topic"),
        col("partition").alias("kafka_partition"),
        col("offset").alias("kafka_offset"),
        col("timestamp").alias("kafka_timestamp"),
    )

    # Stage 2 — parse. PERMISSIVE mode, so malformed input yields an all-null struct
    # rather than an exception; nothing is dropped here.
    parsed = decoded.withColumn("obs", from_json(col("raw_value"), OBSERVATION_SCHEMA))

    # Stage 3 — flatten, and derive the two computed columns. Both depend on `obs`, so
    # neither can be built before stage 2.
    return parsed.select(
        "obs.*",
        "raw_key",
        "raw_value",
        # station_id is present in every well-formed message and is never optional, so
        # its absence means the payload did not parse at all. Checking `obs` itself
        # would be true even for garbage; checking temp_c would wrongly condemn the
        # schema_violation records, which parse fine and are merely incomplete.
        col("obs.station_id").isNotNull().alias("parse_ok"),
        "kafka_topic",
        "kafka_partition",
        "kafka_offset",
        "kafka_timestamp",
        # Event time, not arrival time: a reading taken at 23:50 and received at 00:05
        # belongs to the earlier day's partition.
        to_date(col("obs.observed_at")).alias("dt"),
    )


def read_kafka_stream(spark: SparkSession, kafka: KafkaConfig | None = None) -> DataFrame:
    """Open a streaming read on the raw topic.

    Returns a *streaming* DataFrame — a query definition, not data. Nothing is read
    until a write stream starts.

    Decisions to make, and to be able to justify:
      - ``startingOffsets``: ``earliest`` or ``latest``? Note that this only applies when
        there is no checkpoint; afterwards the checkpoint always wins.
      - ``maxOffsetsPerTrigger``: bounding a micro-batch is what stops the first run
        against a full topic from trying to read everything at once.
      - ``failOnDataLoss``: what *should* happen if Kafka aged out records the job had
        not reached yet? There is a defensible answer either way; pick one on purpose.
    """

    kafka = kafka or KafkaConfig.from_env()

    return (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", kafka.bootstrap_servers)
        .option("subscribe", kafka.topic_raw)
        .option("startingOffsets", "earliest")
        .option("maxOffsetsPerTrigger", "2000")
        .option("failOnDataLoss", "true")
        .load()
    )


def write_bronze(parsed: DataFrame, *, checkpoint: str, path: str, trigger: str = "5 seconds"):
    """Write the parsed stream to a Delta table, partitioned by ``dt``.

    Return the ``StreamingQuery`` so the caller can await or stop it.

    For now, write only rows where ``parse_ok`` is true and let the rest fall on the
    floor. That is the wrong behaviour and you should feel slightly uncomfortable about
    it — silently dropping data is the failure mode this whole project exists to argue
    against. Step 3 replaces the drop with a DLQ write. Leave it wrong for one step so
    that the fix has something to fix.

    ``trigger``: a processing-time interval like "5 seconds", or the literal string
    ``"availableNow"``, which drains everything currently in the topic and then stops.
    ``availableNow`` is what makes a streaming job testable — a test cannot wait forever.
    """

    mode = {"availableNow": True} if trigger == "availableNow" else {"processingTime": trigger}

    return (
        parsed.filter("parse_ok")
        .writeStream.format("delta")
        .outputMode("append")
        .partitionBy("dt")
        .option("checkpointLocation", checkpoint)
        .trigger(**mode)
        .start(path)
    )


def run(*, trigger: str = "5 seconds", kafka: KafkaConfig | None = None) -> None:
    """Wire the three together and block until the query ends.

    Build a session with ``spark_common.build_session``, read, parse, write, then
    ``awaitTermination()``. Use ``spark_common.bronze_path()`` and
    ``spark_common.checkpoint_path("bronze")`` for the locations.
    """
    spark = spark_common.build_session("skylake-bronze")
    stream = read_kafka_stream(spark, kafka)

    query = write_bronze(
        parse_observations(stream),
        checkpoint=spark_common.checkpoint_path("bronze"),
        path=spark_common.bronze_path(),
        trigger=trigger,
    )

    query.awaitTermination()
