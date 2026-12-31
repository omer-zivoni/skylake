"""SparkSession construction, and the version pins that make it work.

This module is almost entirely about *versions*. Spark's Python API, the Kafka
connector and Delta Lake are three separately-released artefacts that must agree,
and when they disagree the error message is useless. Everything here is pinned
deliberately — changing one number means changing the others.
"""

from __future__ import annotations

import os

from pyspark.sql import SparkSession

# Paths and the layer graph live in `catalog`. These re-exports keep every existing
# call site working while leaving exactly one file that knows where a table is -- which
# `tests/unit/test_catalog.py` enforces by failing if any other module builds a table
# path by hand.
from skylake.common.catalog import (  # noqa: E402
    bronze_path,
    checkpoint_path,
    data_dir,
    gold_path,
    silver_path,
)
from skylake.common.versions import MAVEN_PACKAGES

__all__ = [
    "MAVEN_PACKAGES",
    "bronze_path",
    "build_session",
    "checkpoint_path",
    "data_dir",
    "gold_path",
    "silver_path",
]


def build_session(app_name: str, *, with_packages: bool = True, **extra: str) -> SparkSession:
    """Build a local-mode SparkSession.

    Local mode by default: the driver and executors run in one JVM inside one container.
    Setting ``SPARK_MASTER`` points the same code at the real cluster, and nothing else
    changes — not a transformation, not a test, not a line of batch or streaming code.

    Pass ``with_packages=False`` for tests that only need DataFrame operations. It skips
    Ivy resolution entirely, which turns a ~30 second session startup into about three.
    """
    builder = (
        SparkSession.builder.appName(app_name)
        # One JVM, as many worker threads as cores.
        .master(os.environ.get("SPARK_MASTER", "local[*]"))
        # Default is 200 shuffle partitions — absurd on a laptop, and it produces
        # hundreds of tiny files. `make maintain` (OPTIMIZE) is the other half of the
        # small-files answer; see docs/MEDALLION.md.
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
