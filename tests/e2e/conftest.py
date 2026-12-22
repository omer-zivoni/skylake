"""Real Kafka and real MongoDB, in containers, for the end-to-end suite.

Everything here is **session-scoped and expensive**: Kafka takes about a minute to come
up, Mongo about ten seconds, and a Spark session with the Maven packages another thirty.
Paying that once and then making many cheap assertions is the only shape that works —
a container per test would put this suite at twenty minutes and nobody would run it.

Why containers rather than the compose stack? Because these tests must be able to run
on a machine where `make up` was never typed, and in CI, and against a topic nobody else
is writing to. The compose Kafka is shared mutable state; this one is created, used and
destroyed inside the test run.

Spark itself runs **in-process** in local mode. Only the things Spark talks to are
containerised — there is nothing to learn from running the driver in Docker here, and
in-process means a failure surfaces as a Python traceback rather than a container log.
"""

from __future__ import annotations

import os
import random
from datetime import datetime, timedelta, timezone

import pytest

from skylake.common.config import KafkaConfig
from skylake.ingest.chaos import FAULT_ORDER, ChaosConfig, apply_chaos
from skylake.ingest.simulator import StationSimulator
from skylake.ingest.stations import STATIONS

pytestmark = pytest.mark.e2e

#: A fixed, known population. Every assertion downstream is measured against these
#: numbers rather than against "roughly 2%", which is what makes the e2e exact.
RECORDS_PER_STATION = 60
FIXTURE_SEED = 20261222

#: Seconds between a station's readings. **Deliberately not a divisor of 45 minutes.**
#:
#: The first version used 60 seconds, and two tests disagreed by exactly two rows. The
#: cause: `late_event` shifts observed_at back exactly 45 minutes, so on a one-minute
#: grid a late record at minute 50 lands precisely on the genuine reading from minute 5.
#: Same station, same observed_at — indistinguishable from a duplicate, and correctly
#: merged by de-duplication.
#:
#: Nothing was broken; the *fixture* made two fault categories overlap, so "bronze minus
#: silver equals the duplicates injected" stopped being true. 70 seconds does not divide
#: 2700, so a shifted record can never land on another reading and each fault stays
#: measurable on its own.
#:
#: Worth knowing beyond this test: real stations report on a fixed grid, so a replayed
#: or late record genuinely *is* a duplicate under a (station, event-time) key. "Late"
#: and "duplicate" are not independent categories in production either — here that
#: coupling is removed so the arithmetic stays legible.
READING_INTERVAL_SECONDS = 70

#: The day the fixture describes. Fixed rather than "today" so a test run at 23:59 does
#: not scatter observations across two partitions and fail only at midnight.
FIXTURE_DAY = datetime(2026, 6, 15, 10, 0, tzinfo=timezone.utc)


@pytest.fixture(scope="session")
def kafka():
    from testcontainers.kafka import KafkaContainer

    with KafkaContainer() as container:
        yield container.get_bootstrap_server()


@pytest.fixture(scope="session")
def mongo_uri():
    from testcontainers.mongodb import MongoDbContainer

    with MongoDbContainer("mongo:7.0") as container:
        yield container.get_connection_url()


@pytest.fixture(scope="session")
def data_dir(tmp_path_factory):
    """A lakehouse per test session. No shared state with ./data."""
    return str(tmp_path_factory.mktemp("lakehouse"))


@pytest.fixture(scope="session")
def env(kafka, mongo_uri, data_dir):
    """Point the application's config at the containers.

    The code reads its configuration from the environment, which is exactly what makes
    it testable here: nothing had to be refactored to accept an injected client.
    """
    os.environ["KAFKA_BOOTSTRAP_SERVERS"] = kafka
    os.environ["MONGO_URI"] = mongo_uri
    os.environ["SKYLAKE_DATA_DIR"] = data_dir
    os.environ["SPARK_MASTER"] = "local[2]"
    yield
    for key in ("KAFKA_BOOTSTRAP_SERVERS", "MONGO_URI", "SKYLAKE_DATA_DIR", "SPARK_MASTER"):
        os.environ.pop(key, None)


@pytest.fixture(scope="session")
def spark_session(env):
    from skylake.common.spark import build_session

    session = build_session("skylake-e2e", with_packages=True)
    yield session
    session.stop()


@pytest.fixture(scope="session")
def ledger(env) -> dict:
    """Produce the fixture to Kafka and return what was produced.

    The return value is the **oracle**: the exact fault counts, known because this code
    injected them and never told the pipeline. Every assertion in the suite compares the
    pipeline's behaviour against this dict rather than against a tolerance.

    This is the same trick as the producer's own tally (DECISIONS §2), which is what
    caught the millisecond de-duplication bug. Build the oracle before you need it.
    """
    from collections import Counter

    from confluent_kafka import Producer
    from confluent_kafka.admin import AdminClient, NewTopic

    config = KafkaConfig.from_env()
    admin = AdminClient({"bootstrap.servers": config.bootstrap_servers})
    futures = admin.create_topics(
        [
            NewTopic(config.topic_raw, num_partitions=3, replication_factor=1),
            NewTopic(config.topic_dlq, num_partitions=1, replication_factor=1),
        ]
    )
    for future in futures.values():
        try:
            future.result(timeout=30)
        except Exception:  # noqa: BLE001 - already exists is fine
            pass

    producer = Producer(config.producer_config())
    rng = random.Random(FIXTURE_SEED)
    chaos = ChaosConfig()
    faults: Counter = Counter()
    produced = 0

    for station in STATIONS:
        simulator = StationSimulator(station, seed=FIXTURE_SEED)
        for i in range(RECORDS_PER_STATION):
            observation = simulator.observe(
                FIXTURE_DAY + timedelta(seconds=READING_INTERVAL_SECONDS * i)
            )
            for record in apply_chaos(observation, rng, chaos):
                producer.produce(config.topic_raw, key=record.key, value=record.payload)
                produced += 1
                if record.fault:
                    faults[record.fault] += 1
    producer.flush(60)

    return {
        "produced": produced,
        "faults": dict(faults),
        "rejected": sum(faults[f] for f in ("parse_error", "schema_violation", "unit_drift")),
        "duplicates": faults.get("duplicate", 0) // 2,
        "late": faults.get("late_event", 0),
        "out_of_range": faults.get("out_of_range", 0),
        "stations": len(STATIONS),
        "day": FIXTURE_DAY.date(),
        "all_faults": {f: faults.get(f, 0) for f in FAULT_ORDER},
    }
