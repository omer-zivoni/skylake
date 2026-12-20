# SkyLake

A weather-telemetry streaming lakehouse: **Kafka → Spark Structured Streaming → MongoDB**,
with a batch layer that corrects the stream, and a test suite that proves it.

The interesting part of this project is not that data moves. It is what happens when the
data is **wrong** — malformed, duplicated, 45 minutes late, or quietly in the wrong unit.
Every design decision here exists to handle one of those cases, and every one of them has
a test.

> **Status: Steps 0–4 complete, Step 5 in progress.** Kafka → Spark → {bronze Delta,
> DLQ, MongoDB} runs end to end, with 92 tests and three verification scripts:
>
> - `make verify-restart` — `kill -9` the job mid-batch; row count still equals the
>   number of distinct `(kafka_partition, kafka_offset)` pairs.
> - `make invariant` — from a clean slate, `count(raw) == count(bronze) + count(dlq)`.
>   Last run: 991 = 947 + 44, every reject reason matching the producer's own ledger.
> - `make latest` / `make metrics` — live documents in Mongo.
>
> Step 5 adds the batch layer: silver, gold, and an idempotent per-day backfill.
>
> **[docs/INCIDENTS.md](docs/INCIDENTS.md)** — what went wrong and how it was found. Five
> of six failures raised no error at the time; one filled a 413 GB disk.
>
> **[docs/DATA_MODEL.md](docs/DATA_MODEL.md)** lists every table and collection with
> its columns and its layer contract.
>
> **[docs/DECISIONS.md](docs/DECISIONS.md) is the one to read** — every non-obvious
> choice, why it was made, what was rejected, and what it costs. Full plan in
> [docs/DESIGN.md](docs/DESIGN.md).

## Architecture

```
  Open-Meteo API ─┐
                  ├─▶ producer ──▶ Kafka ──▶ Spark Streaming ──┬─▶ MongoDB  (live)
  simulator ──────┘   (+ chaos)              │                 └─▶ bronze Delta
    (fault injection)                        └─▶ DLQ                   │
                                                                       ▼
                                              Spark batch ──▶ silver ──▶ gold ──▶ MongoDB
```

Six containers: `kafka`, `kafka-ui`, `kafka-init`, `mongo`, and the application services —
all built from **one** image with different commands.

## Quick start

```bash
make venv     # local env for PyCharm and pytest
make test     # unit tests, no Docker needed
make up       # start Kafka + kafka-ui + the producer
make demo     # 30s of chaotic traffic, then tail the topic
```

Then open **http://localhost:8080** to watch messages arrive.

```bash
make topics   # partition counts and retention
make logs     # producer output, including its fault tally
make down     # stop (keeps data)  /  make clean  (deletes it)
```

## The fault injector

`src/skylake/ingest/chaos.py` deliberately corrupts a configurable fraction of records.
This table is the project's spine — each row is a pipeline requirement and a named test:

| Fault | Rate | What the pipeline must do |
|---|---|---|
| `parse_error` | 2% | malformed JSON → DLQ, `reason=parse_error` |
| `schema_violation` | 2% | required field missing → DLQ, `reason=schema_violation` |
| `out_of_range` | 2% | `temp_c = 999` → flagged in silver, excluded from gold |
| `duplicate` | 3% | same key + timestamp → de-duplicated in silver |
| `late_event` | 3% | observed 45 min ago → dropped by the watermark, **kept** by the batch layer |
| `unit_drift` | 1% | `temp_f` instead of `temp_c` → caught by validation, never averaged |

At most one fault is applied per record, so the configured rate equals the observed rate —
which is what makes the Step 3 invariant `count(raw) == count(bronze) + count(dlq)`
assertable rather than approximate.

## Layout

```
src/skylake/
  cli.py            # one entry point; each service is a subcommand
  common/           # config, the Observation record contract
  ingest/           # simulator, Open-Meteo client, chaos, Kafka producer
  streaming/        # bronze job, validation + DLQ, Mongo serving layer
  batch/            # (Step 5) silver + gold + backfill
  quality/          # (Step 6) data-quality checks as a publication gate
tests/unit/         # pure functions, seeded and deterministic
tests/spark/        # local-JVM tests of the DataFrame transformations
tests/e2e/          # (Step 7) full pipeline + stream-vs-batch reconciliation
```

## Development

Python **3.10** and Java **17** (for Spark, from Step 2). Dependencies via
[uv](https://github.com/astral-sh/uv).

```bash
make venv     # .venv/ with dev extras
make lint     # ruff check + format --check
make format   # apply fixes
```

In PyCharm: mark `src/` as **Sources Root**, point the interpreter at `.venv`, and install
the Docker plugin to drive the stack from the IDE.

## Deliberately left out

Judgment is part of the deliverable, so here is what this project does *not* use and why:

| Rejected | Why | When I would add it |
|---|---|---|
| **Kubernetes** | Compose is the right tool for a single-node local stack. K8s here would teach K8s, not data engineering. | Multi-node scheduling and self-healing — then Strimzi for Kafka and the Spark operator for jobs. |
| **MinIO / S3** | `s3a://` credentials are friction; Delta on a local path behaves identically for everything being demonstrated. | Any real deployment — it is a one-line path change. |
| **Great Expectations** | A heavy config model would mean learning GE instead of learning data quality. 80 lines I can explain beat a framework I cannot. | A team needing a shared expectation catalog and data docs. |
| **Schema Registry / Avro** | JSON plus an explicit `schema_version` demonstrates the same reasoning at a tenth of the setup cost. | Multiple independent producers, where contract enforcement must be central. |
| **Airflow** | One daily batch job parameterised by `--date` does not need a scheduler. Cron is the honest answer. | More than a handful of jobs, or real inter-task dependencies and retries. |
| **Prometheus / Grafana** | Real value, but it would double the container count to observe a pipeline one person runs. | Production, or any pipeline someone else depends on. |
| **An image per service** | One image with different commands: one Dockerfile, one dependency set, one rebuild. | Genuinely divergent dependency sets. |

## License

MIT
