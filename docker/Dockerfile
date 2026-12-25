# One image for every service that runs our code: producer, Spark jobs, and later the
# API. Different commands, same image — one Dockerfile, one dependency set, one rebuild.
#
# Python 3.10 is pinned deliberately: PySpark 3.5 is not happy on 3.12, and matching the
# host interpreter keeps local pytest runs identical to container runs.
#
# The Debian release is pinned, not just the Python version. Plain `python:3.10-slim`
# followed its base to trixie, which ships only OpenJDK 21 — and Spark 3.5 supports
# Java 8/11/17, not 21. An unpinned base image silently changing your JVM is exactly
# the kind of thing that breaks a build you have not touched in a month.
FROM python:3.10-slim-bookworm

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PIP_NO_CACHE_DIR=1

# Spark needs a JVM. Debian bookworm ships OpenJDK 17, which Spark 3.5 supports.
# procps is for `jps`/`ps` when you need to see what the JVM is doing.
RUN apt-get update \
    && apt-get install -y --no-install-recommends openjdk-17-jre-headless procps \
    && rm -rf /var/lib/apt/lists/*

ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64

WORKDIR /app

RUN pip install --no-cache-dir uv

# Dependencies before source, so editing a .py file does not invalidate this layer.
COPY pyproject.toml README.md ./
RUN mkdir -p src/skylake && touch src/skylake/__init__.py \
    && uv pip install --system --no-cache ".[spark]"

# Pre-resolve the Kafka and Delta jars into the image.
#
# Without this, `spark.jars.packages` makes Ivy download them from Maven on *every*
# container start: slow, and a hard failure the moment the network is unavailable. One
# throwaway SparkSession at build time populates /root/.ivy2, which then ships inside
# the image. This is the single biggest startup-time win in the project.
#
# Only versions.py is copied here, not all of src/: the coordinates live in that one
# file, so this layer is invalidated when a version changes and not when any other
# source file is edited.
#
# That file imports NOTHING, which is what makes this work. It used to be spark.py,
# until spark.py grew an import of skylake.common.catalog and the build died with
# ModuleNotFoundError at a step that looked unrelated to the change. Hence a module
# whose entire job is to hold three strings and have no dependencies.
COPY src/skylake/common/versions.py /tmp/spark_versions.py
RUN python -c "import sys; sys.path.insert(0, '/tmp'); \
from spark_versions import MAVEN_PACKAGES; \
from pyspark.sql import SparkSession; \
SparkSession.builder.appName('warm-ivy-cache').master('local[1]') \
  .config('spark.jars.packages', ','.join(MAVEN_PACKAGES)).getOrCreate().stop()"

COPY src ./src
RUN uv pip install --system --no-cache --no-deps .

ENTRYPOINT ["python", "-m", "skylake.cli"]
CMD ["--help"]
