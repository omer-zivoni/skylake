# SkyLake

[![CI](https://github.com/omer-zivoni/skylake/actions/workflows/ci.yml/badge.svg)](https://github.com/omer-zivoni/skylake/actions/workflows/ci.yml)

*Green means: lint (`src`, `tests`, `scripts`), the 81 JVM-free unit tests, the 120 Spark
tests, and the Docker image builds. The 9 end-to-end tests need real containers and run locally — `make test-e2e`.*

A weather-telemetry streaming lakehouse: **Kafka → Spark Structured Streaming → MongoDB**,
with a batch layer that corrects the stream, and a test suite that proves it.

The interesting part of this project is not that data moves. It is what happens when the
data is **wrong** — malformed, duplicated, 45 minutes late, or quietly in the wrong unit.
Every design decision here exists to handle one of those cases, and every one of them has
a test.

> **Status: all 12 steps complete (0–11).**
> Kafka → Spark → {bronze, DLQ, Mongo} → silver → gold, behind a quality gate that
> refuses to publish, with a read API, a reconciliation job, an enforced medallion
> catalog, an SCD2 station dimension, and the same gold table built twice — once in
> PySpark and once in dbt. **210 tests** and five verification scripts — see
> *See it work* below.
>
> **[docs/INCIDENTS.md](docs/INCIDENTS.md)** — what went wrong and how it was found.
> Seven of twelve raised no error at all; one filled a 413 GB disk.
>
> **[docs/DATA_MODEL.md](docs/DATA_MODEL.md)** lists every table and collection with
> its columns and its layer contract.
>
> **[docs/DECISIONS.md](docs/DECISIONS.md) is the one to read** — every non-obvious
> choice, why it was made, what was rejected, and what it costs. Three of them are
> below, before the runbook. Full plan in [docs/DESIGN.md](docs/DESIGN.md).

## Architecture

```
  Open-Meteo API ─┐
                  ├─▶ producer ──▶ Kafka ──▶ Spark Streaming ──┬─▶ MongoDB  (live, approximate)
  simulator ──────┘   (+ chaos)              │                 └─▶ bronze Delta
    (fault injection)                        └─▶ DLQ                   │
                                                                       ▼
                                           Spark batch ──▶ silver ──▶ gold ──▶ MongoDB
                                                   (quality gate)       │        (authoritative)
                                                                        ▼
                                                      DuckDB ──▶ FastAPI ──▶ Streamlit
```

Ten services, all the application ones built from **one** image with different commands.
Three stores, and which one answers which question follows the shape of the question:
**Mongo** for point lookups, **DuckDB** for range scans over history, **Spark** for
neither — it writes the tables, it does not serve them.

## Three decisions, and what each one cost

The rest of the README is how to run it. This is the part worth arguing with.

### Bad readings are flagged, never deleted

A sensor reporting 999 °C stays in silver carrying `is_valid = false`. Gold excludes it
from the averages but keeps it in `reading_count`, so the exclusion surfaces as a
`completeness_pct` rather than vanishing.

*Why:* delete it and a broken sensor becomes indistinguishable from a quiet one — the
station simply appears to report less, and nothing says why.

*Cost:* every downstream query has to know about `is_valid`. One forgotten filter and the
999 is back in an average. The quality gate exists partly to catch that.

### The gate runs before the write, and fails closed

A failing ERROR check means the partition is **not written at all**, and `replaceWhere`
leaves the previous version serving.

*Why:* run it after the write and it is a dashboard; run it before and it is a gate.
Publishing bad data and alerting means the bad number is in someone's report before the
alert is read.

*Cost:* a blocked day is a gap in freshness, and someone has to be looking. The verdict
is written to Mongo on every run, pass or fail, because the history is what turns one
failure into a pattern.

### At most one fault is injected per record

The chaos injector corrupts 13% of records across six fault types, but never two faults
on the same record — and it keeps a ledger of exactly what it did.

*Why:* it makes `count(raw) == count(bronze) + count(dlq)` **arithmetic rather than
approximation**, and gives every later check an independent oracle to be measured
against. `make invariant` asserts that total and prints the per-reason breakdown beside
the producer's own tally, so a mismatch in *which* records were rejected is visible even
though only the total is asserted.

*Cost:* it is not a realistic failure model. Real data arrives late *and* malformed. The
project trades realism for an assertable invariant, and that trade is the reason the
de-duplication bug in [INCIDENTS §2](docs/INCIDENTS.md) was caught before it destroyed
57% of the data.

**[docs/DECISIONS.md](docs/DECISIONS.md) has all forty-nine**, in the same
Decision / Why / Rejected / Cost shape. If you read four, read
[Delta, not plain Parquet](docs/DECISIONS.md#delta-lake-not-plain-parquet),
[three stores](docs/DECISIONS.md#three-stores-and-which-one-answers-which-question),
[two trigger modes](docs/DECISIONS.md#two-trigger-modes-because-availablenow-is-the-testability-hook),
and [`valid_to` is a sentinel](docs/DECISIONS.md#valid_to-is-a-sentinel-not-null).

## Quick start

```bash
make venv     # local env for PyCharm and pytest
make test     # 81 unit tests, ~3s, no Docker needed
make up       # Kafka, Mongo, kafka-ui, the producer (not the Spark services)
```

`make help` lists every target. **`make down` when you finish** — a dev stack left running
overnight once filled a 413 GB disk ([INCIDENTS §1](docs/INCIDENTS.md)), and `make disk`
will tell you what it is costing.

## See it work

Five things worth running, in order. Each takes a couple of minutes and proves something
different.

### 1. Data arrives, and some of it is broken on purpose

```bash
make up                        # then http://localhost:8080  (kafka-ui)
make demo                      # 30s of traffic, then tail the topic
```

~2% of messages are deliberately malformed, 3% duplicated, 3% backdated by 45 minutes.
The producer prints a tally of exactly what it corrupted — that tally is the **oracle**
every later check is measured against.

### 2. Nothing is ever lost

```bash
make invariant
```

Clean slate, a fixed number of records, one draining pass, then three counts compared:

```
raw     = 991
bronze  = 947
dlq     =  44
PASS: every one of the 991 messages is accounted for.
```

Every reject reason matches the producer's own ledger, individually — not just the total.

### 3. Killing the job mid-batch loses nothing and duplicates nothing

```bash
make verify-restart
```

Starts the streaming job, `kill -9`s it mid-batch, restarts it, and asserts the bronze row
count equals the number of distinct `(kafka_partition, kafka_offset)` pairs.

### 4. A corrupted day heals, and only that day

```bash
make batch DATE=2026-12-19     # bronze -> silver -> gold, through the quality gate
make verify-backfill           # rebuild twice, corrupt it, rebuild again
```

Three claims: a second run is byte-identical, a deliberately corrupted day is restored
exactly, and **other days are never touched** — which is what `replaceWhere` buys over a
whole-table overwrite.

The gate prints its verdict on every run, and refuses to publish when a check fails:

```
[ERROR] completeness: IL-TLV-01 at 97.8% (8 station(s) below 99.0%)
BLOCKED: gold was NOT written; the previous version is untouched and still being served.
```

### 5. The two layers disagree, and the disagreement is explained

```bash
make serving                   # Kafka -> Mongo, the speed layer. Runs until you stop it.
make reconcile                 # speed vs batch, per station
```

One row from the run written up in [INCIDENTS §9](docs/INCIDENTS.md) — the batch layer
ahead on **every one of eight stations, +8.4% to +8.9%, net +15,435 readings**:

```
station         speed    batch    diff      pct
IL-TLV-01       20201    22098   +1897    +8.6%
```

**That the two layers disagree is the entire argument for having both.** The sign is the
first diagnosis: positive means the batch layer recovered records the stream lost,
negative means it collapsed duplicates the stream counted twice.

The size, though, is not what it looks like — and working that out was more interesting
than the headline. Late events put the batch layer ahead and duplicates put the speed
layer ahead, at similar rates, so the two effects roughly **cancel** and the expected gap
is near zero. A gap of the same size on all eight stations is therefore not the
late-record story.

It is **windows that had not closed yet.** In append mode a 5-minute window publishes
only once the watermark passes its end, so at any instant the most recent ~10 minutes of
readings are in Mongo's future, not its present. In the §9 run that tail was permanent:
the speed layer had been drained with `--trigger availableNow`, which stops as soon as
the topic is empty and never advances the watermark again — about 1,900 readings per
station left unpublished, which is the gap almost exactly.

Nothing to fix. Left running as above, the next batch advances the watermark and those
windows publish; what remains is only whatever is still inside the 10 minutes. And the
batch layer reads bronze, where every record landed regardless of window state — which is
the argument for having a batch layer, demonstrated rather than asserted.

The reason it is worth this much text: **every test in the project uses `availableNow`**,
because that is what makes a streaming job terminate. So the entire suite shares this
blind spot exactly, and a reconciliation against production state was the only thing that
could see it.

### Then look at it

```bash
make api                       # http://localhost:8000/docs
make dashboard                 # http://localhost:8501
make query                     # DuckDB over the lake, instantly
make benchmark                 # the same question via DuckDB and Spark, timed
make cluster                   # http://localhost:8090  (a real Spark master)
make cluster-batch DATE=...    # the same job, distributed, zero code changes
```

| | |
|---|---|
| **8080** | kafka-ui — topics, partitions, messages |
| **8000** | the read API — Mongo for now, DuckDB for history |
| **8501** | Streamlit dashboard |
| **8090 / 8091** | Spark master and worker |

### Running the tests

```bash
make test        #  81 unit tests, ~3s, no JVM        } in CI
make test-spark  # 120 Spark tests, ~110s             }
make test-e2e    #   9 end-to-end against real Kafka + Mongo containers, ~4 min
```

The first two run on every push; the end-to-end suite does not, because spinning up
Kafka and Mongo for four minutes per push buys less than it costs. That is a choice, so
the badge says what it covers rather than implying all 210.

`make test` installs **without** the `spark` extra in CI, deliberately. `tests/unit`
advertises itself as JVM-free, and **two** things keep that true: in CI a stray
`import pyspark` cannot resolve, and on a laptop — where it resolves fine —
`tests/unit/test_no_jvm.py` imports each module in a clean subprocess and fails if
pyspark reaches `sys.modules`. Neither covers both environments alone, which is why
there are two. It was broken exactly once, and passed locally the whole time.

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
  cli.py            # one entry point; every service is a subcommand
  common/           # config, the Observation contract, Spark + Mongo clients
  ingest/           # simulator, Open-Meteo client, chaos injector, Kafka producer
  streaming/        # bronze job, validation + DLQ, Mongo serving layer
  batch/            # silver, gold, backfill, reconciliation, SCD2 dimension
  quality/          # data-quality checks, and the gate that blocks publication
  query/            # DuckDB over the Delta tables
  serving/          # FastAPI read API + Streamlit dashboard
tests/unit/         #  81 — pure functions, seeded and deterministic
tests/spark/        # 120 — DataFrame transformations against a local JVM
tests/e2e/          #   9 — the whole pipeline against real Kafka + Mongo containers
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
| **Great Expectations** | A heavy config model would mean learning GE instead of learning data quality. ~350 lines I can explain beat a framework I cannot. | A team needing a shared expectation catalog and data docs. |
| **Schema Registry / Avro** | JSON plus an explicit `schema_version` demonstrates the same reasoning at a tenth of the setup cost. | Multiple independent producers, where contract enforcement must be central. |
| **Airflow** | One daily batch job parameterised by `--date` does not need a scheduler. Cron is the honest answer. | More than a handful of jobs, or real inter-task dependencies and retries. |
| **Prometheus / Grafana** | Real value, but it would double the container count to observe a pipeline one person runs. | Production, or any pipeline someone else depends on. |
| **An image per service** | One image with different commands: one Dockerfile, one dependency set, one rebuild. | Genuinely divergent dependency sets. |

## What I'd change at 1000x scale

Everything above is tuned for eight stations on one laptop. Most of it would survive a
hundred times more data unchanged; these are the places that would not, and roughly in
the order they'd break.

### Things that break first

| | Why it works here | What breaks | The fix |
|---|---|---|---|
| **`collect()` in `foreachBatch`** | `latest_per_station` reduces to at most 8 rows | the driver pulls the whole batch into its heap and OOMs | write from the executors — the Mongo Spark connector, or `foreachPartition` with a per-partition client |
| **`F.broadcast(station_dim)`** | the dimension is 8 rows | every executor holds a copy; past ~100 MB the broadcast itself is the bottleneck | drop the hint and let the optimiser choose, or bucket both sides on `station_id` |
| **`apply_scd2` rewrites the whole history** | eight stations, a handful of versions | rewriting a million unchanged rows to close three | `DeltaTable.merge` — stated in `DECISIONS.md §9` as the known ceiling, not discovered later |
| **`spark.sql.shuffle.partitions = 8`** | absurd to use 200 on a laptop; 8 keeps the file count sane | 8 tasks for a terabyte shuffle | adaptive query execution, and stop hardcoding it |
| **Local-filesystem Delta** | one writer, one machine, POSIX rename is atomic | object stores have no atomic rename, so concurrent writers can corrupt the log | S3/ADLS plus a commit coordinator — DynamoDB log store or a managed catalog |

### Things that need a different answer, not a bigger one

**Orchestration.** One `--date` job is honestly a cron line. At scale the questions
change shape: which days failed, what do they block, how do I backfill ninety days
without flooding the cluster, who gets paged. That's a DAG with dependencies and
retries — Airflow or Dagster, and the choice stops being about the scheduler and starts
being about the backfill semantics.

**The serving store.** Mongo is one container. A real deployment means a replica set,
and sharding on `station_id` since every query is already keyed that way. The upside of
having built it as a *derived view* is that losing it is still an inconvenience rather
than an incident — that property is worth more at scale than at this one.

**DuckDB.** The benchmark here shows DuckDB beating Spark by **~150x** on the gold table
(`make benchmark`; it is JVM-startup-dominated, so expect anything from 150x to 180x),
because the data fits in memory and Spark is paying for a JVM and a scheduler it cannot
amortise. That result inverts somewhere above a single machine's RAM. The lesson is not
"DuckDB is fast", it's that **the right engine is a function of data size**, and the
project is deliberately set up so either can read the same tables.

**Lambda becomes a liability.** Two code paths computing the same numbers is the single
biggest ongoing cost here — `make reconcile` exists precisely because they drift, and the
gap it measures took a full investigation ([INCIDENTS §9](docs/INCIDENTS.md)) to
attribute correctly. At
eight stations that gap is a teaching aid. At scale it's two implementations of every
business rule, and the question becomes whether to collapse to one streaming path and
accept replay as the correction mechanism.

### Things that would stay exactly as they are

Worth saying, because "what I'd change" is only honest if something survives:

- **The DLQ carrying `raw_value`.** This is what makes it a recovery system rather than
  a logging system, and it gets *more* valuable with volume, not less.
- **Flag, never delete.** Silver keeping a 999 °C reading with `is_valid = false` is a
  modelling decision, not a scale decision.
- **The quality gate refusing to publish.** Failing closed and keeping the last known
  good is more defensible at scale, not less — the blast radius of a bad number grows
  with the number of people reading it.
- **The catalog tests.** They assert the shape of the project, run in milliseconds, and
  need neither Spark nor data. Nothing about them cares how big the tables are.
- **`OPTIMIZE`.** Already a scale fix: a reader on gold went from opening ~126 files
  to 2. The small-files problem arrives earlier at volume, not later.

### The honest summary

The thing I'd actually do first is none of the above: **measure**. Every entry in the
first table is a prediction, and this project's own history is twelve incidents, seven of which
raised no error at all and produced confident, plausible, wrong answers instead. The defence that
worked every time was comparing against an independent oracle, not reasoning carefully.
I'd rather instrument the pipeline and find out which of these five actually binds than
rewrite all five on the strength of an argument.

## License

MIT
