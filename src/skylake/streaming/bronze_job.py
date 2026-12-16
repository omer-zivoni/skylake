"""The speed layer: Kafka -> bronze Delta.

Reads ``weather.obs.raw`` as a stream, turns each Kafka message into a typed row, and
appends it to a Delta table partitioned by observation date.

The shape of this module is the point. ``parse_observations`` is a **pure DataFrame
transformation** — DataFrame in, DataFrame out, no session, no I/O, no Kafka. The three
functions around it do nothing but attach it to a source and a sink. That split is why
the logic can be tested against fabricated input, and why the identical function runs
unchanged over a batch DataFrame and a streaming one.

Every option chosen here is explained in ``docs/DECISIONS.md`` §6.
"""

from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import col, from_json, to_date

from skylake.common import spark as spark_common
from skylake.common.config import KafkaConfig
from skylake.streaming.schema import OBSERVATION_SCHEMA
from skylake.streaming.validate import classify_rejects, to_dlq_records  # noqa: F401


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

    ``parse_ok`` separates two different failures that are easy to conflate:

        malformed JSON        -> parse_ok = FALSE   a producer bug
        valid JSON, no temp_c -> parse_ok = TRUE    a contract violation

    A record missing a field parses perfectly well — it is structurally fine and
    semantically broken. The two have different causes, fixes and alerts, and Step 3
    routes them differently.

    Nothing is filtered here. Every input row yields exactly one output row, which is
    what makes ``count(raw) == count(bronze) + count(dlq)`` arithmetic hold.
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

    The three options, each argued in ``docs/DECISIONS.md`` §6:

      - ``startingOffsets=earliest`` — bronze is an archive, so it reads the backlog
        rather than starting with a hole. Applies only when there is no checkpoint;
        afterwards the checkpoint wins, so this is not "re-read everything on restart".
      - ``maxOffsetsPerTrigger=2000`` — caps a micro-batch at ~400 rec/s against 20
        rec/s production, so an hour of downtime recovers in about three minutes
        without one enormous catch-up batch.
      - ``failOnDataLoss=true`` — crash rather than skip a retention gap silently. Note
        this also fires after a topic is deleted and recreated; the fix is to delete the
        checkpoint, not to flip the flag.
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

    Returns the ``StreamingQuery`` so the caller can await or stop it.

    ``trigger`` is either a processing-time interval like ``"5 seconds"`` or the literal
    ``"availableNow"``, which drains whatever is currently in the topic and then stops.

    Expects a ``reject_reason`` column from ``classify_rejects``: rows with a reason are
    quarantined by ``write_dlq`` instead, so this writes only the complement. Between
    them the two sinks account for every input row.
    """
    # Two different keyword arguments, not two values of one. availableNow is what makes
    # the job testable -- a processingTime query never terminates. See DECISIONS §6.
    mode = {"availableNow": True} if trigger == "availableNow" else {"processingTime": trigger}

    return (
        parsed.filter("reject_reason is null")
        .drop("reject_reason")
        .writeStream.format("delta")
        .outputMode("append")
        .partitionBy("dt")
        .option("checkpointLocation", checkpoint)
        .trigger(**mode)
        .start(path)
    )


def write_dlq(
    classified: DataFrame,
    *,
    checkpoint: str,
    kafka: KafkaConfig | None = None,
    trigger: str = "5 seconds",
):
    """Publish quarantined rows to the dead-letter topic.

    Returns the ``StreamingQuery``.

    The filter here is the exact complement of ``write_bronze``'s — ``is not null``
    against ``is null``. Together the two sinks partition every input row, which is what
    makes ``count(raw) == count(bronze) + count(dlq)`` arithmetic rather than hope.

    Takes **its own checkpoint**, separate from bronze's. Two independent queries means
    two independent offset positions, so one sink can restart or fall behind without
    disturbing the other. Two queries sharing a checkpoint directory corrupt both.

    No ``outputMode`` or ``partitionBy``: append is the only mode a Kafka sink supports,
    and partitioning is decided by the message key. ``start()`` takes no argument
    because the destination is the ``topic`` option rather than a path.
    """
    mode = {"availableNow": True} if trigger == "availableNow" else {"processingTime": trigger}

    kafka = kafka or KafkaConfig.from_env()

    return (
        to_dlq_records(classified.filter("reject_reason is not null"))
        .writeStream.format("kafka")
        .option("kafka.bootstrap.servers", kafka.bootstrap_servers)
        .option("topic", kafka.topic_dlq)
        .option("checkpointLocation", checkpoint)
        .trigger(**mode)
        .start()
    )


def run(*, trigger: str = "5 seconds", kafka: KafkaConfig | None = None) -> None:
    """Entry point for ``skylake stream-bronze``: read, parse, classify, write, block.

    Deliberately thin. All of the logic is in ``parse_observations`` and
    ``classify_rejects``; this only names the locations and joins the pieces up.

    Two queries fan out from one classified stream — bronze to Delta, rejects to Kafka —
    each with its own checkpoint.

    How to wait depends on the trigger, and getting it wrong loses data:

    ``processingTime`` — the queries never end, so ``awaitAnyTermination`` is right. If
    either sink dies the call returns and the process exits, rather than staying alive
    while only half the pipeline works. A half-dead job that still passes a health check
    is worse than a dead one.

    ``availableNow`` — both queries finish on their own, and ``awaitAnyTermination``
    returns the moment the *first* one does. The process would then exit and kill the
    other mid-flight. Each query has to be awaited individually.
    """
    spark = spark_common.build_session("skylake-bronze")
    classified = classify_rejects(parse_observations(read_kafka_stream(spark, kafka)))

    queries = [
        write_bronze(
            classified,
            checkpoint=spark_common.checkpoint_path("bronze"),
            path=spark_common.bronze_path(),
            trigger=trigger,
        ),
        write_dlq(
            classified,
            checkpoint=spark_common.checkpoint_path("dlq"),
            kafka=kafka,
            trigger=trigger,
        ),
    ]

    if trigger == "availableNow":
        for query in queries:
            query.awaitTermination()
    else:
        spark.streams.awaitAnyTermination()
