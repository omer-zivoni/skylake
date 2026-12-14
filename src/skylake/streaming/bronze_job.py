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

    .. warning::
       Rows with ``parse_ok = false`` are dropped here, silently. That is temporary and
       deliberate: it is the exact failure mode this project argues against, left in
       place for one step so Step 3's dead-letter queue has something concrete to fix.
       Roughly 2% of input is destroyed with no error and no record of it. See
       ``docs/DECISIONS.md`` §6.
    """
    # Two different keyword arguments, not two values of one. availableNow is what makes
    # the job testable -- a processingTime query never terminates. See DECISIONS §6.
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
    """Entry point for ``skylake stream-bronze``: read, parse, write, block.

    Deliberately thin. All of the logic is in ``parse_observations``; this only names
    the locations and joins the three pieces together.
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
