"""Version pins, and nothing else.

**This module must import nothing.** `docker/Dockerfile` copies it alone into the image
to pre-resolve the Maven jars, before `src/` is present — so any import of another
`skylake` module breaks the build with `ModuleNotFoundError` at a step that looks
unrelated to the change that caused it. That happened once; hence the file.

It is also better separation than it was. These are *data*: three strings that must
agree with each other and with `pyproject.toml`. They were living in `spark.py` next to
session-building behaviour, and the only reason to open `spark.py` to change a version
number was that nobody had split them out.
"""

from __future__ import annotations

#: Must match the `pyspark` pin in pyproject.toml.
SPARK_VERSION = "3.5.3"

#: Spark 3.5 is built against Scala 2.12. The connector jars carry this suffix in their
#: artifact id, and a 2.13 jar on a 2.12 Spark fails at *runtime* with a
#: NoSuchMethodError that names an internal class and explains nothing.
SCALA_VERSION = "2.12"

#: Delta 3.2.x is the release line built for Spark 3.5.x.
DELTA_VERSION = "3.2.1"

#: Resolved from Maven by Ivy, pre-downloaded at image build time so container startup
#: does not depend on reaching the network.
MAVEN_PACKAGES = (
    f"org.apache.spark:spark-sql-kafka-0-10_{SCALA_VERSION}:{SPARK_VERSION}",
    f"io.delta:delta-spark_{SCALA_VERSION}:{DELTA_VERSION}",
)
