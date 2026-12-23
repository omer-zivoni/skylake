"""SparkSession construction, and the version pins that make it work.

This module is almost entirely about *versions*. Spark's Python API, the Kafka
connector and Delta Lake are three separately-released artefacts that must agree,
and when they disagree the error message is useless. Everything here is pinned
deliberately — changing one number means changing the others.
"""

from __future__ import annotations

import os

from pyspark.sql import SparkSession

#: Must match the `pyspark` pin in pyproject.toml.
SPARK_VERSION = "3.5.3"

#: Spark 3.5 is built against Scala 2.12. The connector jars carry this suffix in their
#: artifact id, and a 2.13 jar on a 2.12 Spark fails at *runtime* with a NoSuchMethodError
#: that names an internal class and explains nothing. This is the single most common way
#: to lose an evening to Spark.
SCALA_VERSION = "2.12"

#: Delta 3.2.x is the release line built for Spark 3.5.x.
DELTA_VERSION = "3.2.1"

#: Resolved from Maven by Ivy. Pre-downloaded at image build time (see docker/Dockerfile)
#: so that container startup does not depend on reaching the network.
MAVEN_PACKAGES = (
    f"org.apache.spark:spark-sql-kafka-0-10_{SCALA_VERSION}:{SPARK_VERSION}",
    f"io.delta:delta-spark_{SCALA_VERSION}:{DELTA_VERSION}",
)


def data_dir() -> str:
    """Root of the lakehouse. A bind-mounted local directory, not object storage."""
    return os.environ.get("SKYLAKE_DATA_DIR", "./data")


def bronze_path() -> str:
    return f"{data_dir()}/bronze/observations"


def silver_path() -> str:
    return f"{data_dir()}/silver/observations"


def gold_path() -> str:
    return f"{data_dir()}/gold/daily_station_metrics"


def checkpoint_path(name: str) -> str:
    """Where Spark records which Kafka offsets it has committed.

    Delete this directory and the job reprocesses the topic from ``startingOffsets``.
    Keep it and a restarted job resumes exactly where it stopped. This directory *is*
    the exactly-once guarantee — it is not a cache, and it is not disposable.
    """
    return f"{data_dir()}/_checkpoints/{name}"


def build_session(app_name: str, *, with_packages: bool = True, **extra: str) -> SparkSession:
    """Build a local-mode SparkSession.

    Local mode until Step 8: the driver and executors run in one JVM inside one
    container. Nothing about the code changes when a real cluster arrives — that is
    the point, and demonstrating it is the exercise in Step 8.

    Pass ``with_packages=False`` for tests that only need DataFrame operations. It skips
    Ivy resolution entirely, which turns a ~30 second session startup into about three.
    """
    builder = (
        SparkSession.builder.appName(app_name)
        # One JVM, as many worker threads as cores.
        .master(os.environ.get("SPARK_MASTER", "local[*]"))
        # Default is 200 shuffle partitions — absurd on a laptop, and it produces
        # hundreds of tiny files. Step 10 revisits the small-files problem properly.
        .config("spark.sql.shuffle.partitions", "8")
        # Parse and render every timestamp as UTC regardless of the host's timezone.
        # Without this, the same job gives different answers on different machines, and
        # daily aggregates silently shift by the UTC offset.
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.showConsoleProgress", "false")
    )

    if with_packages:
        builder = (
            builder.config("spark.jars.packages", ",".join(MAVEN_PACKAGES))
            # These two lines are what turn "Spark" into "Spark with Delta": they
            # register Delta's SQL parser extensions and its catalog implementation.
            .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
            .config(
                "spark.sql.catalog.spark_catalog",
                "org.apache.spark.sql.delta.catalog.DeltaCatalog",
            )
        )

    # Cluster mode needs the driver to be reachable *from* the executors, which local
    # mode never does -- there, everything is one JVM.
    #
    # Note what this is and is not. No job changes when SPARK_MASTER switches from
    # local[*] to spark://spark-master:7077: not a transformation, not a test, not a
    # line of batch or streaming code. What changes is session *deployment* config,
    # which lives here precisely so the jobs never have to know about it.
    if not os.environ.get("SPARK_MASTER", "local[*]").startswith("local"):
        import socket

        builder = (
            # Executors dial the driver by address, and a container's hostname is not
            # resolvable from its peers under `compose run`. Its IP on the network is.
            builder.config("spark.driver.host", socket.gethostbyname(socket.gethostname()))
            # Bind to every interface: the address the executors use is not the one the
            # driver sees on its loopback.
            .config("spark.driver.bindAddress", "0.0.0.0")
        )

    for key, value in extra.items():
        builder = builder.config(key.replace("__", "."), value)

    session = builder.getOrCreate()
    session.sparkContext.setLogLevel(os.environ.get("SPARK_LOG_LEVEL", "WARN"))
    return session
