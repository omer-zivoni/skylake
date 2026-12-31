# SkyLake — a weather telemetry streaming lakehouse

A portfolio data-engineering project built to learn **Kafka, Spark/PySpark, MongoDB and Docker**,
with a real testing and data-quality layer. Domain: weather station observations.

**Guiding rule: if you can't explain a component on a whiteboard, it doesn't go in.**
Every tool below earns its place by teaching you something you can defend in an interview.
A short list of deliberately rejected tools is in §9 — that list is itself an interview asset.

---

## 1. Why this shape

Interviewers don't care that you moved rows. They care that you can answer:

- "What happens when a message is malformed?" → DLQ + quarantine, provable with a test.
- "What happens when an event arrives 40 minutes late?" → watermarks, and a batch layer that
  corrects the stream.
- "How do you backfill one bad day?" → idempotent partitioned batch job, re-runnable.
- "How do you know the data is right?" → quality checks as a gate, plus a stream-vs-batch
  reconciliation job.

Every step exists to let you answer one of those with a live demo, not a story.

## 2. Architecture

```
                   ┌─────────────────────┐
  Open-Meteo API ─▶│ producer            │   ← app image, command: produce
  Synthetic sim  ─▶│ (fault injection)   │
                   └──────────┬──────────┘
                   ┌──────────▼───────────────────────────────┐
                   │ Kafka (KRaft, single broker)             │
                   │  weather.obs.raw   (keyed by station_id) │
                   │  weather.obs.dlq   (rejects + reason)    │
                   └──────────┬───────────────────────────────┘
          ┌───────────────────┴────────────────────┐
          │ SPEED LAYER — Spark Structured Streaming
          │  parse → validate → enrich             │   ← app image, command: stream
          │   ├─ bad  ──▶ weather.obs.dlq          │
          │   └─ good ──▶ bronze (Delta, ./data)   │
          │              ├─▶ Mongo obs_latest  (upsert per station)
          │              └─▶ 5-min windowed agg ──▶ Mongo metrics_5min
          └───────────────────┬────────────────────┘
          ┌───────────────────▼────────────────────┐
          │ BATCH LAYER — Spark batch, per day     │   ← app image, command: batch --date
          │  bronze → silver (dedup, conform)      │
          │  silver → gold   (daily aggregates)    │
          │  idempotent: replaceWhere on date      │
          └───────────────────┬────────────────────┘
                              ▼
            Mongo metrics_daily  +  gold Delta tables
                              ▼
            FastAPI + Streamlit                        ← app image, command: serve
```

**Six containers.** `kafka`, `kafka-ui`, `mongo`, and three services (`producer`, `spark-job`,
`api`) all built from **one** application image with different commands. `docker compose up` is
the entire setup.

Storage is a bind-mounted `./data` directory holding Delta tables — no object store, no S3
credentials. Spark runs in **local mode inside the app container** until Step 8.

## 3. Stack — what each piece teaches you

| Layer | Tool | Why it's here |
|---|---|---|
| Ingest | Python + `confluent-kafka` | producer semantics: keys, partitions, acks, idempotence |
| Bus | **Kafka** (KRaft, no ZooKeeper) | topics, partitions, consumer groups, offsets, retention, DLQ |
| Processing | **PySpark 3.5** | Structured Streaming, watermarks, stateful aggs, checkpoints; batch partitioning, joins, shuffle |
| Lake | **Delta Lake** on a local path | ACID on files, `MERGE`, time travel, idempotent overwrite |
| Serving store | **MongoDB** | upserts, aggregation pipeline, indexes, TTL, read-shaped schema design |
| Packaging | **Docker** + compose | one app image, multi-service stacks, healthchecks, volumes, networks |
| Tests | pytest, chispa, **testcontainers** | unit / integration / e2e separation |
| Data quality | your own `quality/` module (a couple of hundred lines) | you can explain every check; swap in Great Expectations later if you want |
| Query layer | **DuckDB** | the right tool for single-machine analysis; reads the lake's Parquet directly, no JVM |
| SQL transforms | **dbt** (dbt-duckdb) | `ref()` DAGs, materializations, declarative tests, lineage docs — the gold layer built a second way, for comparison |
| Serving | FastAPI + Streamlit | a visible, demoable front door |
| CI | GitHub Actions | the whole suite on every push |

## 4. Data model

**Raw observation** (Kafka value, JSON):

```json
{
  "station_id": "IL-TLV-01",
  "observed_at": "2026-12-07T10:05:00Z",
  "ingested_at": "2026-12-07T10:05:12Z",
  "temp_c": 21.4,
  "humidity_pct": 62.0,
  "wind_speed_ms": 3.2,
  "pressure_hpa": 1013.2,
  "precip_mm": 0.0,
  "source": "open-meteo",
  "schema_version": 1
}
```

**Medallion layers** (formalized in Step 10)

- **bronze** — everything that parsed. Append-only, partitioned by `dt=YYYY-MM-DD`. Never edited.
- **silver** — deduped on `(station_id, observed_at)`, units conformed, station metadata joined.
  Invalid-but-parseable rows are *flagged*, not dropped.
- **gold** — `daily_station_metrics` (min/max/avg temp, total precip, record count,
  completeness %), `station_dim`.

**MongoDB collections**

| Collection | Shape | Index |
|---|---|---|
| `obs_latest` | one doc per station, upserted | `_id = station_id` |
| `metrics_5min` | one doc per (station, window) | compound `(station_id, window_start)`, TTL 30d |
| `metrics_daily` | one doc per (station, date) | compound unique |
| `dq_runs` | one doc per quality-check run | `(run_ts)` |

## 5. The fault injector — the heart of the testing story

The synthetic producer has a `--chaos` profile that deliberately emits:

| Fault | What the pipeline must do |
|---|---|
| malformed JSON | → DLQ, `reason=parse_error` |
| missing required field | → DLQ, `reason=schema_violation` |
| `temp_c = 999` | → flagged in silver, excluded from gold |
| duplicate message (same key + ts) | → deduped in silver; gold counts unchanged |
| event 45 min late | → dropped by the 10-min watermark in the speed layer, **present** in batch |
| `temp_f` sent instead of `temp_c` | → caught by a validation rule, not silently averaged |
| station silent for 2h | → freshness check fires, completeness % drops |

Each row becomes a named test. **That table is your interview whiteboard.**

---

## 6. Steps

Each step is independently demoable. Don't start the next until the current one has a green test.

### Step 0 — Scaffolding (½ day)
New git repo, opened as a PyCharm project. `uv` for deps, Makefile (`make up`, `make test`,
`make demo`), empty `docker-compose.yml`, ruff + black, GitHub Actions running pytest.
**Done when:** `make test` is green in CI on one trivial test.

### Step 1 — Kafka up, data flowing (1 day)
Kafka in KRaft mode + `kafka-ui`. Topics created by an init container. Two producers: the
Open-Meteo poller and the synthetic simulator (with `--chaos`). Watch bytes move in kafka-ui.
**Learn:** keys → partition assignment, `acks=all`, idempotent producer, retention vs compaction.
**Test:** unit-test the generator (seeded, deterministic); assert the chaos rates.
**Done when:** `make demo` shows messages scrolling in kafka-ui.

### Step 2 — Spark reads Kafka, lands bronze (1–2 days)
First Structured Streaming job: Kafka → parse → bronze Delta in `./data`, with checkpointing.
**Learn:** `readStream`, `from_json`, triggers, checkpoint semantics, exactly-once sinks.
**Test:** kill the job mid-run, restart it, assert bronze has no duplicates and no gaps.
**Done when:** bronze row count == produced count, across a restart.

### Step 3 — Validation and the DLQ (1 day)
Split the stream: valid → bronze, invalid → `weather.obs.dlq` with a structured reason.
Validation lives in a **pure function** (`validate(df) -> (good, bad)`), unit-testable without Kafka.
**Test:** one table-driven test per fault in §5, plus the invariant
`count(raw) == count(bronze) + count(dlq)` — no silent data loss.
**Done when:** that invariant holds under `--chaos`.

### Step 4 — MongoDB serving + windowed aggregations (1–2 days)
Mongo in compose. Sink 1: upsert `obs_latest` via `foreachBatch` + bulk upsert.
Sink 2: 5-minute tumbling windows, 10-minute watermark → `metrics_5min`.
**Learn:** event time vs processing time, watermarks, output modes, why `foreachBatch` is the
escape hatch; Mongo bulk upserts, indexes, TTL.
**Test:** testcontainers-mongo integration test — feed a fixed sequence including a late event,
assert the exact documents produced.
**Done when:** you can explain, with a test, which late events survive and which don't.

### Step 5 — Batch layer: silver, gold, backfill (2 days)
Spark batch job: bronze → silver (dedup, conform, join station dim) → gold daily aggregates →
`metrics_daily`. Parameterized by `--date`, **idempotent** via Delta `replaceWhere`.
Deliberately corrupt a day, re-run the backfill, watch the numbers heal.
**Learn:** partitioning, `MERGE`, repartition vs coalesce, broadcast joins, reading the Spark UI.
**Test:** run the batch job twice on one date → identical gold output.
**Done when:** `make backfill DATE=...` fixes a deliberately broken day.

### Step 6 — Data quality gates (1 day)
Your own `quality/` module: not-null, ranges (`-90 <= temp_c <= 60`), uniqueness of
`(station_id, observed_at)`, row-count-vs-yesterday, freshness (`max(observed_at) > now - 15min`),
per-station completeness %. Wire it as a **gate**: gold doesn't publish if checks fail; results
land in `dq_runs`.
**Learn:** data contracts, fail-closed vs fail-open, alerting on quality rather than on crashes.
**Done when:** injecting a bad day blocks publication and leaves a readable failure record.

### Step 7 — Integration tests and reconciliation (2 days)
Full e2e with testcontainers: Kafka + Mongo, a fixed 500-message chaos fixture, streaming job with
`trigger(availableNow=True)`, then the batch job, then assert the *exact* final state.
Add the **reconciliation job**: for a completed day, compare speed-layer `metrics_5min` rollups
against batch `metrics_daily` and assert the deltas are explained only by late events.
**Done when:** `make test-e2e` runs from zero, green, repeatably, in CI.

### Step 8 — Real Spark cluster, DuckDB, and serving (2 days)
Add `spark-master` + `spark-worker` containers (≈15 lines of compose); submit the same jobs to the
cluster instead of local mode. Nothing in your code changes — that's the lesson. Open the Spark UI
and find a skewed stage.

Then add **DuckDB** as the interactive query layer — `make query`:

```sql
SELECT dt, count(*) FROM 'data/bronze/observations/dt=*/*.parquet' GROUP BY dt;
```

Milliseconds, in-process, no JVM. Compare it against `make bronze`, which takes ~15 seconds to
answer the same question because it starts a Spark session first. **The point isn't the speed,
it's the tool choice:** Spark is a distributed engine, and using it to count rows on one machine is
the wrong instrument. *"Spark for the pipeline, DuckDB for analysis, and here is the measured
difference"* is a more senior answer than reaching for Spark reflexively.

DuckDB reads the Parquet files directly — no export, no copy — which also demonstrates the
lakehouse isn't locked to one engine. Its Delta extension can honour the transaction log if you
want correctness over convenience.

Then FastAPI: `/stations`, `/stations/{id}/latest`, `/stations/{id}/daily`, `/health`, `/dq/latest`,
plus a small Streamlit dashboard. The API should query DuckDB, not Spark — a read API that boots a
JVM per request would be absurd, and noticing that is part of the exercise.
**Done when:** you can screen-record a 90-second demo, and `make query` answers in under a second.

### Step 9 — Write-up (1 day)
README with the architecture diagram, the fault table from §5, how to run it, and two sections that
matter more than the code: **"what I deliberately left out and why"** (see §9) and **"what I'd
change at 1000× scale."**

### Step 10 — Formalize the medallion architecture (2 days)
Steps 2–5 grow bronze/silver/gold *organically*. This phase turns that into a **declared,
governed architecture** — deliberately last, so you refactor against green tests with real tables
in front of you. That refactor-with-a-safety-net story is itself worth telling.

- **Layer contracts** in `docs/MEDALLION.md`: per layer, who writes it, who may read it,
  mutability, schema-evolution policy, retention, partitioning, quality bar. Bronze = immutable,
  no guarantee. Silver = conformed and gated. Gold = business-defined, serving-only.
- **Naming and a tiny catalog**: `bronze.obs_raw`, `silver.obs_clean`, `gold.daily_station_metrics`
  resolved through a `catalog.yaml`. Rip every hardcoded path out of the jobs.
- **Enforced boundaries**: a test asserting no job reads a layer more than one step upstream of
  what it writes (no gold job touching bronze).
- **Retention and compaction**: bronze 90 days then `VACUUM`, silver 2 years, gold forever. Run
  `OPTIMIZE`, measure the file count before and after — fixing the small-files problem yourself is
  a great thing to have done.
- **SCD2 on `station_dim`**: station metadata changes over time. Delta `MERGE` with
  `valid_from`/`valid_to`, and a test that a historical gold re-run reproduces the *old* values.
- **Quality tiering**: bronze checks "did it land", silver checks correctness, gold checks business
  invariants (`daily_max_temp >= daily_min_temp`, completeness ≥ 95% before publish).

**Done when:** you can add a new gold metric without touching any ingestion code, and the
layer-boundary test fails if you shortcut to bronze.

### Step 11 — The same gold table, built twice: Spark and dbt (1 day)
Build a small `dbt-duckdb` project that produces **the identical gold table** from silver, in SQL,
alongside the PySpark version from Step 5. Not instead of — *beside*.

```
dbt/
├── models/
│   ├── sources.yml                      # silver, as Parquet on disk
│   ├── silver_observations.sql
│   └── gold_daily_station_metrics.sql   # ~20 lines of SELECT
├── tests/
└── dbt_project.yml
```

**The deliverable is the comparison, not the table.** A test asserts that the dbt gold and the
Spark gold agree row-for-row — same keys, same values, zero difference. Two engines, two
paradigms, provably identical output. That test is the whole point of the step.

**Learn:** `ref()` and the dependency DAG, materializations (`table` / `view` / `incremental`),
declarative tests (`unique`, `not_null`, `accepted_values`, `relationships`), and
`dbt docs generate` for lineage. DuckDB from Step 8 is the engine, so there is nothing new to
install beyond dbt itself.

**Why it earns a step.** dbt appears in more data-engineering job ads than Delta, and arguably
than Spark for analytics-engineering roles. More importantly it gives you a real answer to a
question that *will* be asked:

> *"The same aggregate, built both ways. Spark when the transformation needs code — the streaming
> parse, the fault handling, the window logic. dbt when it is declarative SQL over tables that
> already exist: the gold layer is twenty lines, and dbt gives me lineage, tests and docs for free.
> I would reach for dbt at a company with a warehouse, and Spark for anything not expressible as
> SQL."*

**Worth knowing, not using:** SQLMesh is the serious dbt competitor — column-level lineage, better
incremental semantics, virtual data environments. Technically stronger in several respects, far
smaller market share. Mentioning it is a good signal; betting a portfolio on it is not.

**Done when:** `make dbt-run && make dbt-test` is green, the equivalence test passes, and
`dbt docs generate` renders the lineage graph.

---

## 7. PyCharm setup

- **Its own repo**, not inside this sandbox — a portfolio project needs its own README and history.
- Mark `src/` as **Sources Root** so imports resolve.
- Local `.venv` via `uv` for autocomplete and pytest, even though real runs happen in Docker.
  PySpark autocomplete needs the package installed locally.
- Install the **Docker** plugin: containers, logs and `compose up` from the IDE.
- Run configurations for: `pytest tests/unit`, `pytest tests/integration`, the producer, and the
  streaming job (local mode, so you can set breakpoints in `foreachBatch`).
- **Debugging Spark:** breakpoints work in driver code and inside `foreachBatch`, but *not* inside
  UDFs or executor-side lambdas. Keep transforms as pure functions on DataFrames and test them
  directly — this is also why §6 Step 3 insists on a pure `validate()`.

## 8. Local environment notes (this machine)

- **Java 11 is installed; Spark 4.x needs 17+.** Pin **Spark 3.5.x** (fine on Java 11/17), or
  install `openjdk-17-jdk` for local pytest runs. Spark in Docker is unaffected.
- **Python 3.10** — correct for PySpark 3.5. Don't jump to 3.12.
- **`uv` is not installed:** `curl -LsSf https://astral.sh/uv/install.sh | sh`.
- 12 cores / 38 GB RAM — comfortable for the whole stack at once.
- **The #1 cryptic failure:** Scala suffixes must match. Spark 3.5 ships Scala 2.12, so use
  `spark-sql-kafka-0-10_2.12:3.5.x`, `mongo-spark-connector_2.12:10.x`, and a matching
  `delta-spark`. A `_2.13` jar on a `_2.12` Spark dies with an unhelpful `NoSuchMethodError`.

## 9. Deliberately rejected

| Rejected | Why | When I'd add it |
|---|---|---|
| **Kubernetes** | Compose is the right tool for a single-node local stack. K8s here teaches K8s, not data engineering. | Multi-node scheduling and self-healing — then Strimzi for Kafka, the Spark operator for jobs. |
| **MinIO / S3** | `s3a://` credentials are friction; Delta on a local path behaves identically for what I'm learning. | Any real deployment — it's a one-line path change. |
| **Great Expectations** | Heavy config model; I'd be learning GE instead of data quality. A couple of hundred lines I can explain beat a framework I can't. | A team needing a shared expectation catalog and data docs. |
| **Schema Registry / Avro** | JSON + an explicit `schema_version` field shows the same reasoning with a tenth of the setup. | Multiple independent producers, where contract enforcement must be central. |
| **Airflow** | One daily batch job on a `--date` parameter doesn't need a scheduler; cron is honest. | More than ~5 jobs, or real inter-task dependencies and retries. |
| **Prometheus / Grafana, OpenLineage** | Real value, but they'd triple the container count for observability of a pipeline one person runs. | Production, or any pipeline someone else depends on. |
| **A separate image per service** | One app image with different commands: one Dockerfile, one dependency set, one rebuild. | Genuinely divergent dependency sets. |

## 10. Repo layout

```
skylake/
├── docker/Dockerfile        # ONE image for all app services
├── docker-compose.yml
├── data/                    # bind-mounted Delta tables (gitignored)
├── src/skylake/
│   ├── ingest/              # open_meteo.py, simulator.py, chaos.py
│   ├── streaming/           # bronze_job.py, agg_job.py, validate.py (pure)
│   ├── batch/               # silver_job.py, gold_job.py, backfill.py
│   ├── quality/             # checks.py, runner.py
│   ├── serving/             # api.py, dashboard.py
│   └── common/              # schemas.py, config.py, spark.py, mongo.py
├── tests/{unit,integration,e2e}/
├── fixtures/                # golden input/output datasets
├── Makefile
└── README.md
```

## 11. Schedule

Estimated at ~15–18 focused days. All twelve steps (0–11) are done, with one deliberate
gap noted in [MEDALLION.md](MEDALLION.md); the plan above is kept
as written rather than tidied up, because the gap between it and the result is the
interesting part.

Two things the estimate got wrong. Steps 2–5 took far longer than budgeted, almost entirely
in the failures now written up in [INCIDENTS.md](INCIDENTS.md) — none of which appear here,
because none of them were foreseeable from a plan. And Step 9, the write-up, turned out not
to be a step at all: the README, DECISIONS and INCIDENTS grew alongside the code, so when
Step 9 arrived four of its five deliverables already existed.
