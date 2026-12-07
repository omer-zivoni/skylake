"""Produces observations to Kafka.

Keeps a tally of the faults it injected and prints it on exit. That tally is the expected
value for the ``count(raw) == count(bronze) + count(dlq)`` invariant in Step 3 — the
producer is the only component that knows the ground truth.
"""

from __future__ import annotations

import random
import signal
import sys
import time
from collections import Counter
from dataclasses import dataclass, field

from confluent_kafka import Producer

from skylake.common.config import KafkaConfig
from skylake.ingest.chaos import ChaosConfig, apply_chaos
from skylake.ingest.simulator import FleetSimulator
from skylake.ingest.stations import STATIONS


@dataclass
class ProduceStats:
    produced: int = 0
    delivered: int = 0
    failed: int = 0
    faults: Counter = field(default_factory=Counter)

    def report(self) -> str:
        lines = [
            "",
            "--- producer summary ---",
            f"records produced : {self.produced}",
            f"delivered        : {self.delivered}",
            f"failed           : {self.failed}",
            f"clean            : {self.produced - sum(self.faults.values())}",
        ]
        for fault, n in sorted(self.faults.items()):
            lines.append(f"  fault {fault:<18}: {n}")
        return "\n".join(lines)


def run(
    *,
    rate_per_sec: float,
    duration_sec: float | None,
    chaos: ChaosConfig,
    seed: int,
    kafka: KafkaConfig | None = None,
) -> ProduceStats:
    kafka = kafka or KafkaConfig.from_env()
    producer = Producer(kafka.producer_config())
    fleet = FleetSimulator(STATIONS, seed=seed)
    rng = random.Random(seed)
    stats = ProduceStats()

    stopping = False

    def _stop(_signum, _frame):
        nonlocal stopping
        stopping = True

    signal.signal(signal.SIGINT, _stop)
    signal.signal(signal.SIGTERM, _stop)

    def _on_delivery(err, _msg):
        if err is None:
            stats.delivered += 1
        else:
            stats.failed += 1
            print(f"delivery failed: {err}", file=sys.stderr)

    interval = 1.0 / rate_per_sec if rate_per_sec > 0 else 0.0
    started = time.monotonic()
    print(
        f"producing to {kafka.topic_raw} at {kafka.bootstrap_servers} "
        f"({rate_per_sec}/s, chaos={'on' if chaos.enabled else 'off'}, seed={seed})"
    )

    while not stopping:
        if duration_sec is not None and time.monotonic() - started >= duration_sec:
            break

        for record in apply_chaos(fleet.next(), rng, chaos):
            producer.produce(
                topic=kafka.topic_raw,
                key=record.key,
                value=record.payload,
                on_delivery=_on_delivery,
            )
            stats.produced += 1
            if record.fault:
                stats.faults[record.fault] += 1

        # Serve delivery callbacks without blocking the generation loop.
        producer.poll(0)
        if interval:
            time.sleep(interval)

    # Block until every outstanding record is acknowledged, so the printed tally is true.
    producer.flush(30)
    print(stats.report())
    return stats


def run_poll(
    *,
    interval_sec: float,
    iterations: int | None,
    kafka: KafkaConfig | None = None,
) -> ProduceStats:
    """Produce *real* observations from Open-Meteo. No chaos: this is the honest source."""
    from skylake.ingest import open_meteo

    kafka = kafka or KafkaConfig.from_env()
    producer = Producer(kafka.producer_config())
    stats = ProduceStats()
    n = 0

    def _on_delivery(err, _msg):
        if err is None:
            stats.delivered += 1
        else:
            stats.failed += 1
            print(f"delivery failed: {err}", file=sys.stderr)

    while iterations is None or n < iterations:
        for obs in open_meteo.fetch_all():
            producer.produce(
                topic=kafka.topic_raw,
                key=obs.key,
                value=obs.to_json(),
                on_delivery=_on_delivery,
            )
            stats.produced += 1
        producer.poll(0)
        n += 1
        if iterations is None or n < iterations:
            time.sleep(interval_sec)

    producer.flush(30)
    print(stats.report())
    return stats
