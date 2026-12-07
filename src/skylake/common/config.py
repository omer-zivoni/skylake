"""Runtime configuration, read from the environment with sane local defaults.

Every service in the stack is the same Docker image with a different command, so
configuration is the only thing that differs between them. Keeping it in one place
means there is exactly one answer to "where does this setting come from?".
"""

from __future__ import annotations

import os
from dataclasses import dataclass


def _env(name: str, default: str) -> str:
    return os.environ.get(name, default)


@dataclass(frozen=True)
class KafkaConfig:
    bootstrap_servers: str
    topic_raw: str
    topic_dlq: str

    @classmethod
    def from_env(cls) -> KafkaConfig:
        return cls(
            # "kafka:9092" inside the compose network, "localhost:29092" from the host.
            bootstrap_servers=_env("KAFKA_BOOTSTRAP_SERVERS", "localhost:29092"),
            topic_raw=_env("KAFKA_TOPIC_RAW", "weather.obs.raw"),
            topic_dlq=_env("KAFKA_TOPIC_DLQ", "weather.obs.dlq"),
        )

    def producer_config(self) -> dict[str, object]:
        """Producer settings we can defend in an interview.

        - ``acks=all``: the write is acknowledged only once every in-sync replica has it.
        - ``enable.idempotence``: the broker de-duplicates producer retries, so a network
          blip cannot silently double-write a record. This is what makes the
          ``raw == bronze + dlq`` invariant meaningful.
        - ``linger.ms``: wait a few ms to batch records; throughput for a little latency.
        """
        return {
            "bootstrap.servers": self.bootstrap_servers,
            "acks": "all",
            "enable.idempotence": True,
            "linger.ms": 10,
            "compression.type": "snappy",
        }
