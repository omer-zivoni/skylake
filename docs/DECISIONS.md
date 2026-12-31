# Decisions

Every non-obvious choice in this project, with the reasoning and the alternative that was
rejected. Written as it was built, not reconstructed afterwards.

This file exists because *what* the code does is readable from the code; *why it does that
rather than the obvious other thing* is not. If you are reviewing this project, this is
the file to read.

A note on format: each entry gives the decision, why, what was rejected, and what it
costs. Nothing here is free — a decision with no downside is usually a decision that
wasn't actually made.

## If you only read four

Forty-nine entries is a lot to land on. These four carry the most reasoning per word, and
between them cover storage, serving, testability and modelling:

1. **[Delta Lake, not plain Parquet](#delta-lake-not-plain-parquet)** — why a transaction
   log buys atomicity, time travel and idempotent writes, and what it costs to maintain.
   [Appendix A](#appendix-a-how-delta-lake-actually-works) is the long version.
2. **[Three stores, and which one answers which question](#three-stores-and-which-one-answers-which-question)**
   — Mongo, DuckDB and Spark doing three different jobs, chosen by the shape of the query
   rather than by preference.
3. **[Two trigger modes, because `availableNow` is the testability hook](#two-trigger-modes-because-availablenow-is-the-testability-hook)**
   — how a streaming job is made assertable without a clock in the test.
4. **[`valid_to` is a sentinel, not null](#valid_to-is-a-sentinel-not-null)** — a small
   modelling choice that removes a whole class of silently-wrong join.

Three more are in the [README](../README.md#three-decisions-and-what-each-one-cost),
summarised with their costs.

## Contents

| | |
|---|---|
| [1. Infrastructure](#1-infrastructure) | Kafka, partitions, keys, retention |
| [2. Producer](#2-producer) | the simulator, the fault injector, the ledger |
| [3. Spark](#3-spark) | versions, local vs cluster, Delta, the three stores |
| [4. `parse_observations`](#4-parse_observations) | the bronze contract |
| [5. Timestamps](#5-timestamps) | millisecond precision, and why it mattered |
| [6. The streaming job](#6-the-streaming-job) | offsets, triggers, the DLQ, verification |
| [7. Packaging](#7-packaging) | one image, tmpfs, pinning, what was rejected |
| [8. Testing](#8-testing) | three layers, and the reference-implementation method |
| [9. The station dimension (SCD2)](#9-the-station-dimension-scd2) | sentinels, the four cases, MERGE |
| [Appendix A](#appendix-a-how-delta-lake-actually-works) | how Delta actually works |

---

## 1. Infrastructure

### Kafka in KRaft mode, no ZooKeeper

**Decision.** Single broker, `apache/kafka:3.9.1`, KRaft (the broker is its own controller).

**Why.** ZooKeeper is deprecated in Kafka and removed in 4.0. Running it in a project
built in 2026 would be teaching myself a dead architecture.

**Cost.** Nothing, at this scale. A single-node KRaft cluster has no quorum, so this says
nothing about how a real controller quorum behaves.

### Six partitions on `weather.obs.raw`, three on the DLQ

**Decision.** More partitions than currently needed.

**Why.** Partition count can be increased but never decreased, and increasing it breaks
key-to-partition stability — records for a station would start landing on a different
partition, which destroys per-key ordering. Over-provisioning early is the cheap side of
an asymmetric mistake. Six also lets Step 8 demonstrate parallel consumption without a
reshuffle.

**Observed consequence.** With 8 stations hashed over 6 partitions, two partitions are
empty and one holds three stations. That is data skew, visible in the real topic:

```
partition 0:     0      partition 3:  1006
partition 1:   982      partition 4:  1489   ← 3 stations
partition 2:   492      partition 5:     0
```

Harmless at 8 keys; the same mechanism is the "one hot key" problem at scale.

### Keyed by `station_id`

**Decision.** Every record is produced with the station id as the Kafka key.

**Why.** Kafka guarantees ordering only *within* a partition. Keying by station puts all
of a station's records on one partition, in order — which de-duplication (Step 5) and
windowed aggregation (Step 4) both depend on.

**Rejected.** No key (round-robin). Even partition balance, no ordering guarantee.

**Cost.** Balance now depends on key distribution — see the skew above. **Ordering and
balance are in direct tension**, and this project chooses ordering.

### Retention: 7 days raw, 30 days DLQ

**Decision.** Rejects are kept four times longer than good data.

**Why.** Good records are durable in bronze within seconds. A DLQ record is evidence of a
bug, and bugs are investigated days or weeks later. The data you most need to still have
is the data you have not yet looked at.

### Topics created by an init container, not auto-created

**Decision.** `kafka-init` runs `kafka-topics.sh --create` and exits.

**Why.** Auto-created topics take broker defaults — usually one partition — and the
configuration exists nowhere in git. Explicit creation makes partition count and
retention reviewable.

---

## 2. Producer

### Two sources: a simulator and the real Open-Meteo API

**Decision.** Both, with different roles.

**Why.** The API gives realism but one reading per station per ~15 minutes — far too slow
to exercise a streaming pipeline, and almost always clean. The simulator gives volume,
reproducibility (seeded), and deliberate corruption.

**Cost.** Two code paths to maintain, and simulated data is only as realistic as its
crude physics.

### At most one fault per record

**Decision.** `pick_fault` draws once and walks cumulative thresholds, so faults are
mutually exclusive.

**Why.** It makes the configured rate equal to the observed rate. With independent
per-fault draws, records could carry two faults, rates would drift, and the invariant
`count(raw) == count(bronze) + count(dlq)` could only be checked approximately.
**The simplification is what makes the measurement exact.**

**Cost.** Cannot model compound faults — a late record that is *also* malformed. Real
failures do combine. Worth revisiting if the project ever models correlated failure.

### Precipitation accumulates over elapsed time, not per reading

**Decision.** `precip_mm` means "millimetres since this station's previous reading".
The simulator holds a two-state rain process whose transitions are drawn against elapsed
time, and emits `rate × elapsed_hours`.

**Why.** `total_precip_mm` is the only additive metric in gold, which makes it the only
one sensitive to reporting rate. The original version drew a random amount per reading,
so the daily total scaled with how fast the producer ran — roughly 4,300 mm per station
per day at 20 records/sec. Arithmetically correct, physically absurd, and invisible to
every test because no test summed a whole day.

Accumulation-per-interval is rate-independent by construction. Measured across three
reporting intervals, daily totals vary by weather rather than by rate:

```
1 second      3.3   2.5   0.1   0.0  18.3   mm
1 minute      4.4   6.7  12.5  13.9  36.8   mm
15 minutes   15.0   3.6  22.7  21.0   9.4   mm
```

It is also how real accumulation gauges report, and this is why they report that way.

**The general rule**, which is the part worth keeping: **rate-independent metrics survive
a compressed-time simulator; rate-dependent ones do not.** This simulator emits ~216,000
readings per station per day where a real station emits ~96. Min, max and average are
unaffected by that distortion. Sums, counts and rates are not, and each needs checking
individually.

**Cost.** The simulator holds two more pieces of state per station, and tests that jump
backwards in time need the elapsed interval clamped at zero.

**Found by:** noticing that `precip_mm` was absent from `VALID_RANGES` — so it was never
range-checked either. Both were fixed together.

### The producer keeps a ledger of what it corrupted

**Decision.** Fault counts are tallied and printed on exit; the label is never sent to
Kafka.

**Why.** It is independent ground truth. Without it, every downstream assertion is the
pipeline grading its own homework. With it, "the job rejected 29 records" can be checked
against "the producer corrupted 29 records".

This caught a real bug — see §5.

### `acks=all` and `enable.idempotence`

**Decision.** Both on.

**Why.** `acks=all` means the write is acknowledged only once every in-sync replica has
it. Idempotence makes the broker de-duplicate producer *retries*, so a network blip
cannot silently double-write. Without it, the duplicate rate measured downstream would
include accidental duplicates and the chaos rate would be unverifiable.

**Cost.** Slightly higher latency. Irrelevant here, and the correct default in general.

---

## 3. Spark

### Spark 3.5.3, Scala 2.12, Delta 3.2.1 — pinned exactly

**Decision.** Exact pins, not ranges, in `pyproject.toml` and `common/spark.py`.

**Why.** PySpark, the Kafka connector and Delta are three separately released artefacts
that must agree on both Spark version and Scala suffix. A `_2.13` jar on a `_2.12` Spark
fails at *runtime* with a `NoSuchMethodError` naming an internal class. The failure is
late, cryptic, and gives no hint of the real cause.

**Rejected.** Spark 4.x — requires Java 17+, and the dev machine has Java 11.

### Local mode by default, a real cluster on demand

**Decision.** Driver and executors in one JVM unless `SPARK_MASTER` says otherwise.
`make cluster` starts a standalone master and worker; `make cluster-batch` submits the
same job to them.

**Why.** Complexity should arrive when it teaches something, and the lesson here is
precisely what *doesn't* change. Verified by running it both ways:

```
local[*]                     silver 176,903 rows -> gold 8 rows, gate passed
spark://spark-master:7077    silver 176,903 rows -> gold 8 rows, gate passed
```

The Spark master recorded `skylake-batch-2026-12-19`, 2 cores, FINISHED — so it really
was distributed, not a silent fallback.

**What changed:** one environment variable. Not a transformation, not a test, not a line
of batch or streaming code. The only addition was `spark.driver.host` and
`spark.driver.bindAddress` in `build_session` — executors have to dial the driver back,
which in local mode is meaningless because everything is one process. That is session
*deployment* config, and it lives in one function exactly so the jobs never have to know
about it.

**Both from the same image.** The pyspark wheel ships the whole Spark distribution, so
`bin/spark-class` is already present — no second image, and no chance of the workers
running a different Spark version or missing the Delta and Kafka jars baked into
`/root/.ivy2`. A version skew between driver and executor is a miserable debugging
session, and using one image makes it unrepresentable.

**The honest limitation.** The worker mounts the same `./data` host directory as the
driver, so a "distributed" job is reading and writing a local filesystem that every
container happens to share. That works on one host and nowhere else: real workers are on
other machines, and the moment there are two the lake has to be object storage. The code
would not change — `bronze_path()` returning `s3a://…` instead of `./data` is the whole
diff — but it is worth being clear that **this demonstrates the execution model, not
distributed storage.**

**Cost.** Two more containers and a Spark UI on ports 8090/8091. Off by default; `make
batch` still runs local, which is faster for a single day.

### Session timezone forced to UTC

**Decision.** `spark.sql.session.timeZone = UTC`.

**Why.** Without it, timestamp parsing and rendering follow the host's timezone. The same
job then gives different answers on a laptop in Israel and a CI runner in UTC, and daily
aggregates shift by the offset. This is a silent correctness bug, not a cosmetic one.

**Observed.** A test asserting on a `collect()`-ed datetime passed in UTC and failed
locally by three hours. Timestamp assertions now render inside Spark via `date_format`,
which honours the session timezone.

### Delta Lake, not plain Parquet

**Decision.** Bronze, silver and gold are Delta tables — `format("delta")`.

**Why.** Delta is Parquet files plus an ordered transaction log (`_delta_log`) recording
which files currently belong to the table. That one indirection buys four things this
project actually needs:

- **Atomic commits.** A micro-batch killed halfway leaves orphan Parquet files that no
  reader counts, because the commit never landed. With plain Parquet, a reader would
  happily include a half-written file.
- **Snapshot isolation.** `make bronze` can read while the streaming job appends; the
  reader pins a log version instead of seeing a table mid-update.
- **`replaceWhere`.** Overwrite exactly one `dt` partition atomically — the mechanism
  that makes the Step 5 backfill idempotent. The Parquet equivalent is "delete the
  directory and rewrite it", during which the day does not exist for readers.
- **Time travel.** Read the table as of commit N, to answer "what did the report see
  before the backfill?"

The crash-safety point is the load-bearing one for Step 2: Delta commits the data files
and Spark commits the Kafka offsets, and a restart resumes from the last *committed*
batch. That is what lets `make verify-restart` assert zero duplicates after a `kill -9`.
Without a transactional format the honest claim would be at-least-once, not exactly-once.

**Rejected: plain Parquet.** Simpler, one less dependency, and the data files are
byte-identical. Loses all four properties above.

**Rejected: Apache Iceberg.** Not a layer *above* Delta — a competitor to it. Both are
table formats over Parquet solving the same problem with near-identical designs
(`replaceWhere` ↔ `overwritePartitions`, transaction log ↔ manifest files). Running both
would mean two formats managing the same files, which is a conflict rather than a stack.

Iceberg is arguably the better career bet: vendor-neutral, Apache-governed, and read
natively by Snowflake and BigQuery — relevant given the Snowflake work this project sits
alongside. Delta was chosen because the local setup is a pip install and two session
configs, while Iceberg wants a catalog. **The concepts transfer completely**, so
switching later is syntax, not re-learning. At a company already on Snowflake, Iceberg
would be the right call.

**Not locked in either way.** Bronze is ordinary Parquet files plus a metadata directory.
DuckDB, Pandas or an Iceberg migration could be pointed at those files tomorrow.

**Cost.** An extra jar and two session configs (`spark.sql.extensions` and
`spark.sql.catalog.spark_catalog`), which must stay version-matched to Spark. Omitting
them produces `Data source delta does not support streamed writing`, which does not
mention the real cause. The log also accumulates: Step 10 adds `OPTIMIZE` and `VACUUM`.

### Three stores, and which one answers which question

**Decision.** The read API serves live state from **Mongo** and history from **DuckDB**.
Spark serves nothing.

**Why.** The split follows the shape of the question, not convenience:

| Question | Store | Because |
|---|---|---|
| "what is station X doing now?" | Mongo | `_id` is the station, so it is a primary-key lookup |
| "how has it behaved this hour?" | Mongo | small, indexed on (station, window), pre-aggregated |
| "what did last month look like?" | DuckDB over gold | range scan, columnar, arithmetic over many rows |
| "which days failed the gate?" | Mongo | `dq_runs` is a short, append-only log |

Each is wrong for the other's job. Scanning a month of history in a document store is
expensive and the documents are shaped for key lookups. Reading a Delta log to answer
"what is the current temperature" costs tens of milliseconds to produce one row Mongo
has indexed by primary key.

**Spark is absent on purpose.** The Step 8 benchmark measured 13 seconds for a query
DuckDB answers in 0.09 — a read API that started a JVM per request is not a trade-off,
it is a mistake. Spark writes the tables; it does not read them for users.

That three-way split — stream processor, analytical engine, serving store — is the shape
most production data platforms actually have, and the reason this project has three.

**Cost.** Two client libraries in one process, and two ways for a query to be wrong.
Mitigated by `/health` reporting each backend separately rather than one boolean: Mongo
being down means live readings are unavailable while history still works, and collapsing
that into `{"ok": false}` tells an operator nothing about which half to look at.

### The API mounts the lake read-only

**Decision.** `./data:/app/data:ro` on the `api` service.

**Why.** The API has no business writing to the lake, so saying so in the mount means a
bug cannot. Verified rather than assumed:

```
$ docker compose exec api touch /app/data/CANARY
touch: cannot touch '/app/data/CANARY': Read-only file system
```

A `delta_scan` is already read-only, so this guards against future carelessness rather
than present behaviour — which is the point of a constraint that costs three characters.

### DuckDB for questions, Spark for the pipeline

**Decision.** `make query` runs DuckDB in-process over the same Delta tables Spark
writes. Nothing is exported, copied or synchronised.

**Why.** Measured on this project's own gold table, same question, same files:

```
            startup     query     total
duckdb       0.071s    0.006s    0.077s
spark        2.831s    8.834s   11.665s        151x
```

Three decimals so the table divides to its own conclusion. At two, DuckDB's total rounds
to 0.09s and a reader checking the arithmetic gets 147x under a label reading 153x —
which is what the printed table used to say, because the ratio was computed from the
unrounded floats. `scripts/benchmark.py` now rounds first and then divides.

**Expect a different number.** Spark's total is dominated by JVM startup, which is noisy:
three consecutive runs on the same machine and the same data gave 151x, 153x and 180x.
The order of magnitude is the finding; the digits are not.

Almost none of Spark's time is the work. Starting a JVM, replaying the Delta log,
planning, scheduling tasks and collecting one row dominate completely — on twenty-four
rows the machinery *is* the cost. That overhead is amortised to nothing by a job that streams
for hours and paid in full by a question typed into a terminal.

**The point is tool choice, not speed.** Spark earns its cost on streaming, fault
handling, windowing and work that spans machines. It does not earn it on "how many rows
landed yesterday?", and reaching for the distributed engine reflexively is the habit
worth losing.

**`delta_scan`, never a glob.** Reading `dt=*/*.parquet` directly ignores the
transaction log, so it includes every file Delta has logically deleted — all the
superseded versions a `replaceWhere` rewrite leaves behind until `VACUUM`. Measured here
after a few backfills:

```
glob    160 rows   across 118 parquet files
delta    24 rows   the three days that are actually current
```

**Ten times wrong, silently, with no error.** The glob is shorter to type and it is the
reason people distrust lakehouses. It is also a neat demonstration of what the
transaction log is actually *for*: without it, a directory of Parquet is not a table.

**Cost.** One more dependency, and two engines that must agree about the data — the
benchmark asserts they return the same answer, so a divergence fails loudly.

### `spark.sql.shuffle.partitions = 8`

**Decision.** Down from the default 200.

**Why.** 200 shuffle partitions on a 12-core laptop means 200 mostly-empty output files
per shuffle. The small-files problem is real and Step 10 addresses it properly; starting
at 8 keeps it manageable meanwhile.

---

## 4. `parse_observations`

### A pure DataFrame transformation

**Decision.** DataFrame in, DataFrame out. No session, no I/O, no Kafka.

**Why.** It is what makes the function testable with fabricated input, and it is why the
*same function* runs unchanged on a batch DataFrame and a streaming one — verified:
`parse(topic()).isStreaming == False`, `parse(read_kafka_stream(spark)).isStreaming == True`,
same 19 columns either way. **The transformation does not know whether it is batch or
streaming; only the edges do.**

**Cost.** The streaming wrappers around it cannot be unit-tested the same way. That is
the trade accepted: concentrate the logic where it can be tested, keep the untestable
part thin enough to verify by running it.

### `parse_ok` keys off `station_id`, not off the struct

**Decision.** `col("obs.station_id").isNotNull()`.

**Why.** `from_json` defaults to PERMISSIVE mode, which — despite the name — returns a
struct whose every field is null for malformed input, **not** a null struct. So
`col("obs").isNotNull()` is `true` for complete garbage. `station_id` is present in every
well-formed message and never optional, so its absence means nothing parsed.

**Rejected.** Keying off `temp_c`: that would also condemn `schema_violation` and
`unit_drift` records, which parse correctly and are merely incomplete. Those are a
*contract* problem, not a *parser* problem, and Step 3 routes them differently.

**Cost.** A message that genuinely lacked `station_id` would be misclassified as a parse
error. Acceptable: `station_id` is the Kafka key as well, so such a message is malformed
in a deeper sense.

### `dt` derives from `observed_at`, not the Kafka timestamp

**Decision.** `to_date(col("obs.observed_at"))`.

**Why.** `dt` is the bronze partition column, so it decides which files a backfill
rewrites. A reading taken at 23:50 and received at 00:05 belongs to the *earlier* day.
Using arrival time would put it in tomorrow's partition, and a backfill of the earlier
day would silently miss it.

**Caught late.** The test suite could not see this: every fixture had both clocks on the
same day, so right and wrong answers were indistinguishable. A test now observes at 23:50
and arrives at 00:05. *A test only has power if its inputs can distinguish the right
answer from the wrong one.*

### `raw_value` is kept on every row

**Decision.** The original payload is carried into bronze, parsed or not.

**Why.** It makes bronze reprocessable after a parser fix, without going back to Kafka —
which may have aged the records out. It is also what a DLQ record needs to be replayable.
A DLQ you cannot replay from is an expensive logging system.

**Cost.** Storage: roughly doubles the row width. Accepted, because the alternative is
irreversible data loss on a parser bug.

### Nothing is dropped in `parse_observations`

**Decision.** Every input row produces exactly one output row; `parse_ok` is a flag, not a
filter.

**Why.** It is the arithmetic that makes `count(raw) == count(bronze) + count(dlq)` hold.
If the transformation silently dropped rows, the invariant could never be checked.

---

## 5. Timestamps

### Millisecond precision on `observed_at`

**Decision.** `isoformat(timespec="milliseconds")`.

**Why.** `(station_id, observed_at)` is the Step 5 de-duplication key. At second
precision, a station producing faster than once per second emits records with colliding
keys — not duplicates, but indistinguishable from them. De-duplication would have
silently deleted them.

**How it was found.** Not by tests — they stepped the clock in 5-minute increments, so
keys never collided. It surfaced by consuming the real topic and reconciling against the
producer's ledger: 1,157 apparent duplicate pairs in 2,000 records (115%) against a
configured rate of 3%. After the fix: 26 pairs in 992 records, exactly matching the
producer's tally of 52 duplicate records.

**The lesson.** Unit tests and verification catch different things. The suite was green,
lint was clean, CI was green, and 57% of the data would have been destroyed by a
downstream step that did not exist yet.

---

## 6. The streaming job

### `startingOffsets = earliest`

**Decision.** On a fresh checkpoint, read the topic from the beginning.

**Why.** Bronze's job is to be a faithful record of everything that arrived. `latest`
would start it with a hole, and nothing would record that the hole existed.

**Rejected.** `latest` — the right default for a live dashboard that only cares about
now, the wrong one for an archive.

**Note.** This applies *only* when there is no checkpoint. After the first run the
checkpoint always wins, so this is not "re-read everything on every restart".

### `maxOffsetsPerTrigger = 2000`

**Decision.** Cap each micro-batch at 2,000 records.

**Why.** Without a cap, the first batch after downtime takes the entire backlog at once —
which is how a streaming job that ran fine for months OOMs on restart and then
crash-loops. The arithmetic here:

| | |
|---|---|
| Drain rate | 2,000 ÷ 5s trigger = **400 rec/s** |
| Production rate | **20 rec/s** |
| Net catch-up | 380 rec/s → one hour of downtime recovers in ~3 minutes |

**The failure mode on the other side:** too low a cap (say 50 → 10 rec/s drain against 20
rec/s production) means the job *never* catches up. Lag grows forever while the job looks
perfectly healthy — no errors, batches completing on time, just permanently behind.

**Cost.** Nothing in steady state: ~100 records per batch is far below the cap.

### `failOnDataLoss = true`

**Decision.** Crash if Kafka aged out records the job had not reached.

**Why.** Bronze is the source of truth. A silent gap makes every downstream number wrong
with nothing to indicate it. A loud crash is recoverable; silent corruption is not.

**Cost, and it is a real one.** This also fires when a topic is deleted and recreated —
offsets reset to 0 while the checkpoint expects a higher offset. The symptom is a
crash-looping job with a cryptic error. The fix is to delete the checkpoint
(`rm -rf data/_checkpoints/bronze`), **not** to flip the flag. Flipping it to silence an
error is how real data loss gets normalised.

### Two trigger modes, because `availableNow` is the testability hook

**Decision.** `write_bronze` branches on its `trigger` argument:
`availableNow=True` for the literal string `"availableNow"`, otherwise
`processingTime=<the string>`.

**Why.** They are different keyword arguments, not two values of one — passing
`processingTime="availableNow"` fails with
`Error parsing 'availableNow' to interval`. More importantly, the branch exists because
**a `processingTime` query never terminates**, and a test cannot wait for a query that
never ends. The alternative is start-sleep-stop: too short and you assert on an empty
table, too long and the suite drags, and either way it is timing-dependent and flaky.
`availableNow` drains what is currently in the topic and stops, so a test can
`awaitTermination()` and assert on a known final state.

Step 7's end-to-end test and `scripts/verify_restart.sh` both depend on this. Without
it, neither can be written deterministically.

**Cost.** Three lines of branching that look like pointless plumbing to anyone who does
not know what `availableNow` is for — hence this entry, and a one-line pointer in the
code.

### `outputMode("append")`

**Decision.** Append, not `update` or `complete`.

**Why.** Bronze is immutable: rows arrive and are never revised, so there is nothing to
update. `complete` would rewrite the entire table every micro-batch. `update` requires
aggregation state the job does not have. Append is the only mode that matches what
bronze *is*.

### `partitionBy("dt")`

**Decision.** One directory per observation date.

**Why.** It is what makes Step 5's `replaceWhere` backfill possible — rewrite one day,
leave every other day untouched. It also means a query filtered to a date range reads
only those directories (partition pruning) instead of scanning the table.

**Cost.** Partitioning by a high-cardinality column would produce the small-files
problem immediately. A date is low-cardinality and aligns with how the data is queried
and backfilled, which is the test for a good partition column.

### Unparseable rows were dropped — deliberately, until the DLQ existed

**Decision.** `parsed.filter("parse_ok")` before the write.

**Why.** Not because it is right. It is the exact failure mode this project argues
against: silent data loss with no error and no record. It stays wrong for one step so
that Step 3's DLQ has something concrete to fix, and so the invariant
`count(raw) == count(bronze) + count(dlq)` can be shown failing before it is made to
hold.

**Cost.** Had it been abandoned there, the project would have shipped a pipeline losing
~2% of its input silently. The discomfort was the point.

**Superseded.** `write_dlq` in `streaming/bronze_job.py` is wired into `run`; nothing is
dropped now. Kept because the sequencing is the decision — shipping a known-wrong
behaviour deliberately, with the invariant that exposes it written down first.

### The restart check counts in one action, not two

**Decision.** `verify_restart.sh` computes both figures in a single `df.agg(count,
countDistinct)` rather than calling `.count()` twice.

**Why.** A Spark DataFrame is lazy and re-reads its source for every action. With the
streaming job still appending, two separate counts describe two different Delta
versions. The first run of this script reported:

```
ROWS=84308 DISTINCT_OFFSETS=84412
```

More distinct `(partition, offset)` pairs than rows — impossible for any fixed table,
and the signature of having measured two different tables. The verdict was still
correct, but a check that can print an impossible number is not trustworthy enough to be
the evidence for the project's headline claim.

One action means one snapshot, so the comparison is sound.

**Cost.** `countDistinct` across all partitions is a shuffle, so it is slower than two
naive counts. Irrelevant for a verification script run by hand.

**Related.** The same laziness showed up reading Kafka in the REPL (`k.count()` = 1570,
then a `groupBy` totalling 1601) and reading bronze (three actions, three different
totals). Worth stating plainly: **in Spark, two actions over a live source are two
different questions.** Any check that compares numbers must gather them in one action.

### The invariant check rebuilds the image first

**Decision.** `verify_invariant.sh` runs `docker compose build` before anything else.

**Why.** Its first run silently exercised an image built before `classify_rejects`
existed. It reported 975 bronze rows and 0 DLQ records, and FAILED — a plausible,
confident, completely meaningless answer that had nothing to do with the code on disk.
The numbers even looked explicable (975 = 991 − 17 parse errors), which is what made it
convincing.

**A verification script that can test a stale build is worse than no script**, because
it produces wrong answers with the same authority as right ones. Thirty seconds of
rebuild is the price of the result meaning something.

### Waiting on two queries depends on the trigger

**Decision.** `run()` branches: `awaitAnyTermination` for `processingTime`, and
`awaitTermination` on each query for `availableNow`.

**Why.** They are opposite requirements.

A `processingTime` query never ends, so `awaitAnyTermination` is right: if either sink
dies, the call returns and the process exits. A half-dead job that still answers a
health check while only writing half its data is worse than a dead one.

An `availableNow` query *does* end, and `awaitAnyTermination` returns the moment the
**first** one does — the process would exit and kill the other mid-flight. Since the
DLQ handles ~4% of the volume, it finishes last and would be the one truncated, which
breaks the invariant in exactly the direction that looks like data loss.

**Cost.** A branch in what should be a one-line wait. Unavoidable: the two triggers
genuinely need different semantics.

### Deleting the data directory from inside a container

**Decision.** The clean-slate step runs `rm -rf` in a container, not on the host.

**Why.** The app container runs as root, so everything it writes into the `./data` bind
mount is root-owned and a host-side `rm -rf` fails with `Permission denied` across most
of the tree.

**Rejected.** Running the container as the host UID (`user: "${UID}:${GID}"`). Tidier
in principle, but it makes `$HOME` unwritable inside the image and breaks the
root-installed site-packages. Not worth it to save one `docker compose run`.

### Verifying on `(kafka_partition, kafka_offset)`, not the business key

**Decision.** The duplicate check keys on Kafka coordinates.

**Why.** `(station_id, observed_at)` has *legitimate* duplicates — the producer emits 20
records/sec across 8 stations, so some genuinely share a millisecond, and the chaos
injector adds real duplicates on purpose. Measured on the live table: 2,321 duplicate
business keys in ~70k rows. A check on that key could never distinguish "the job
reprocessed a batch" from "the data contains duplicates by design".

`(kafka_partition, kafka_offset)` is unique per message by construction, so any repeat
means the job processed the same message twice — exactly what the restart test is
looking for.

---

## 7. Packaging

### One Docker image for every service

**Decision.** Producer, Spark jobs and the API all run `skylake-app:latest` with
different commands.

**Why.** One Dockerfile, one dependency set, one rebuild. Separate images per script is
the thing that makes these projects miserable to maintain.

**Cost.** The producer image carries PySpark and a JVM it never uses — ~700MB instead of
~265MB. Accepted for the operational simplicity.

### Spark scratch on a capped tmpfs, and restarts capped at 3

**Decision.** Both Spark services mount `/tmp` as a 2 GB tmpfs, cap container logs at
3×10 MB, and use `restart: on-failure:3` rather than unlimited.

**Why.** Left running overnight, this project filled a 413 GB disk. The space was not
where anyone would look:

```
skylake-spark-job       127GB    container writable layer
skylake-spark-serving    32.4GB  container writable layer
./data (bind mount)       567MB
docker volumes            414MB
```

Spark writes shuffle spill and scratch to `/tmp` **inside the container**, which lands
in the writable layer — invisible to `du` on the project directory and to
`docker volume ls`, and unbounded. Both jobs had exited non-zero, and an uncapped
`restart: on-failure` meant they crash-looped, spilling more on every restart.

A tmpfs is RAM-backed, hard-capped and discarded when the container stops. Exceeding
2 GB now fails the job loudly instead of quietly eating the disk, which is the right
way round for a failure nobody is watching for.

**Cost.** 2 GB of RAM per Spark service while running, and a genuinely large shuffle
would now fail rather than spill. Acceptable at this scale — and a job that needs more
than 2 GB of spill on 8 stations has a bug worth knowing about.

Written up as an incident in [INCIDENTS.md](INCIDENTS.md) §1.

**How to check.** `make disk`, or `docker ps -a --size` — the per-container `SIZE`
column is the one that matters. `docker system df` gives the totals but not the culprit.

**Reclaiming.** `make reclaim` removes stopped containers and build cache, keeping
images. Do **not** run `docker system prune -a` on this machine: it would delete a 10 GB
work image that is slow to rebuild.

### Base image pinned to `python:3.10-slim-bookworm`

**Decision.** Pin the Debian release, not just the Python version.

**Why.** Plain `python:3.10-slim` followed its base to trixie, which ships only OpenJDK
21 — and Spark 3.5 supports Java 8/11/17. The build broke without a single line of the
project changing. An unpinned base image silently changing your JVM is a nasty class of
failure.

### Maven jars pre-resolved at image build time

**Decision.** A throwaway SparkSession during `docker build` warms `/root/.ivy2`.

**Why.** `spark.jars.packages` otherwise resolves from Maven on *every* container start —
slow, and a hard failure when the network is unavailable. Session startup went from ~30s
to **3.8s**, and the container no longer needs the internet to start.

**Implementation note.** Only `common/spark.py` is copied before this step, not all of
`src/`, so the layer is invalidated by version changes and not by ordinary edits.

### Kubernetes, MinIO, Great Expectations, Schema Registry, Airflow, Prometheus — all rejected

See the table in [README.md](../README.md). Each is defensible alone; together they would
bury the four tools this project exists to learn. The guiding rule: **if I cannot explain
a component on a whiteboard, it does not go in.**

---

## 8. Testing

### Three layers, separated by cost

| Layer | Needs | Runtime | Run by |
|---|---|---|---|
| `tests/unit` | nothing | 0.4s | `make test`, every push |
| `tests/spark` | a JVM | ~15s | `make test-spark` |
| `tests/e2e` (Step 7) | Kafka + Mongo containers | minutes | `make test-e2e` |

**Why.** Fast tests get run; slow ones get skipped. Keeping the fast layer genuinely fast
is what keeps it in the edit loop.

### Test fixtures are built with the real chaos injector

**Decision.** Spark test inputs come from `apply_chaos`, not hand-typed JSON.

**Why.** What the tests feed the parser is byte-for-byte what the producer puts on the
topic. Hand-typed fixtures drift from reality and stop testing anything.

### The tests were validated against a reference implementation before being frozen

**Decision.** Every test suite here was run against a throwaway implementation written
for the purpose, and only then treated as the specification.

**Why.** It found two bugs in the specification: the PERMISSIVE null-struct behaviour, and
the `collect()` timezone conversion. Both would have cost hours of debugging a test that
was itself wrong. **A specification nobody has executed is a hypothesis.**

---

## 9. The station dimension (SCD2)

### `valid_to` is a sentinel, not null

**Decision.** An open row carries `9999-12-31`, not NULL.

**Why.** The as-of join is then a plain range comparison. With NULL every join site
needs `(valid_to IS NULL OR observed_at < valid_to)` — easy to write, easy to forget,
and forgetting it silently drops every *current* row. The failure is invisible: you get
fewer rows, not an error.

**Rejected.** NULL, which is the more common convention and reads as "unbounded".

**Cost.** A magic value in the data, and a date arithmetic hazard if anything ever
subtracts from it.

### A station's first version opens at FAR_PAST

**Decision.** `FAR_PAST = datetime(1970, 1, 1)`. The first version of any station starts
there. Only a *change* opens a version at `effective_from`.

**Why.** The dimension records when metadata was *true*, and for a first version nobody
knows when that began — only that it is true now. Opening it at "now" means the dimension
has no history before the day it was built, so every earlier observation joins to nothing
and arrives with null metadata. The sentinels are now symmetric and both mean "unbounded
as far as anyone knows": `FAR_FUTURE` for an unknown end, `FAR_PAST` for an unknown
beginning.

This applies to a station appearing later too, not just the initial load. Registries lag
reality — a station registered today may have been reporting yesterday — and the rule is
about a *station's* first version, not about the table being empty.

**Rejected.** `effective_from` for every new row. It shipped, and
[INCIDENTS.md §12](INCIDENTS.md) is what it cost: 33 of 922 silver rows with null station
metadata, a passing quality gate, and a correct row count.

**Rejected.** Making `as_of` fall back to the earliest version when an observation
predates all of them. It would mask a genuinely unregistered station behind the same
behaviour as a known-good one.

**Cost.** A row claims its attributes were true since 1970, which is literally false. The
same objection applies to `FAR_FUTURE` and is accepted for the same reason: a sentinel at
an unbounded end is a statement about knowledge, not about history.

### The four cases collapse into two projections

**Decision.** `apply_scd2` builds two DataFrames — `from_history` and `from_incoming` —
and unions them with the already-closed rows.

**Why.** Three of the four documented cases share a shape: take the attributes from the
history side, keep the original `valid_from`, and differ only in `valid_to` and
`is_current`. A `when` covers that difference. Only `changed` emits two rows from one
joined row, and a projection is strictly one-to-one — which is the irreducible reason
there is a union at all rather than a single select.

**Rejected.** *Five separate projections*, one per case, which maps 1:1 onto the
docstring's table and the test names. Genuinely more readable as a teaching artefact,
and twice the code.

**Rejected.** *A nested `version(prefix, valid_from, valid_to, is_current, where)`
helper.* It was written, and then removed. It earned its place at five call sites; at
two it was advertising a symmetry that does not exist — one side *decides* its validity
with a `when`, the other hardcodes "open from now". The argument that nearly saved it
was keeping `TRACKED` as the single source of truth, until it turned out
`*(F.col(f"h.{field}").alias(field) for field in TRACKED)` works inline in a plain
`select`. A helper is for repetition you have, not repetition you anticipate.

**Cost.** The reader has to see that three cases collapsed, which the docstring now
states explicitly because the code no longer shows it.

### `closing` is spelled out rather than inferred

**Decision.** `closing = changed | ~in_incoming`, even though `changed` alone is already
true for a retired station.

**Why.** It is true for a reason nobody intends: a retired station's whole incoming side
is null, and `~eqNullSafe(null, value)` is true. So `when(changed, ...)` closes retired
rows correctly *by accident*. That is precisely the category this project keeps getting
burned by — [INCIDENTS.md](INCIDENTS.md) records seven failures that raised no error at all, and
code that works for an unintended reason is one refactor away from being one of them.

**Rejected.** Relying on the null semantics, which is shorter and passes every test.

**Cost.** One redundant term in a boolean expression.

### Whole-history rewrite, not `MERGE`

**Decision.** `apply_scd2` returns the complete new history and `refresh` overwrites the
table.

**Why.** It is a pure function of two DataFrames, so it is testable without a Delta table
at all — the 13 tests in `tests/spark/test_dimension.py` need no filesystem. For eight
stations the rewrite is free.

**Rejected.** `DeltaTable.merge`, which is what this would be at a million rows so the
untouched majority is not rewritten.

**Cost.** Does not scale. Stated here rather than discovered later.

## Appendix A: how Delta Lake actually works

Not a decision, but the mechanism several decisions above depend on, and the thing worth
being able to explain on a whiteboard.

### The problem

A directory of Parquet files has no notion of "the table". It is just files. So a job
that dies mid-write leaves partial files that readers include; a reader scanning while a
writer appends sees some new files and not others; overwriting one day means deleting a
directory and rewriting it, during which that day does not exist; and nothing records
the schema or what the table looked like yesterday.

### The idea

**Do not let readers list the directory.** Make them read a log that says which files
currently count. Delta is Parquet files plus `_delta_log/`, an append-only sequence of
numbered JSON commits.

### Anatomy of a commit

Each `_delta_log/0000...N.json` is one atomic commit containing *actions*:

| Action | Meaning |
|---|---|
| `commitInfo` | What happened: operation, row count, files added, engine version. A free audit trail. |
| `metaData` | The schema, stored in the log rather than inferred from files — which is how a Delta table can *reject* a mismatched write. |
| `add` / `remove` | This file is now part of the table / no longer is. `remove` deletes nothing; the file stays on disk, which is what makes time travel possible and why `VACUUM` exists. |
| `txn` | `{appId, version}` — the streaming query id and its micro-batch number. |

### How a read works

`spark.read.format("delta").load(path)` does not list directories. It reads the log from
the latest checkpoint, replays `add`/`remove` to compute the current file set, and reads
only those files. Every property follows from that one indirection:

- a crashed write left files but never committed → no `add` → **invisible**
- a reader pins its log version → **snapshot isolation** while the stream appends
- replay only to version N → **time travel**
- swap `add`s and `remove`s for one `dt` in a single commit → **atomic partition
  overwrite**

### `txn` is the exactly-once mechanism

From this project's own log, commit 3:

```json
{"txn":{"appId":"5b17557b-30e7-45d7-8396-8ae93c245bf2","version":3}}
```

On `kill -9`, Spark may have read offsets for a batch without committing it. On restart
it re-attempts that batch. Delta sees `appId=5b17…, version=3` already in the log and
**ignores the duplicate write**.

That is the whole of "exactly-once": not that the work happens once, but that the
*commit* is idempotent. The work may well happen twice; only one commit survives. This
is what `scripts/verify_restart.sh` demonstrates, and why the claim is defensible rather
than marketing.

### Two unrelated things called "checkpoint"

| | Written by | Contains | Lives in |
|---|---|---|---|
| Spark streaming checkpoint | Spark | committed Kafka offsets, query state | `data/_checkpoints/bronze/` |
| Delta log checkpoint | Delta | the full file list as of version N, every 10 commits | `_delta_log/*.checkpoint.parquet` |

Spark's is how a restarted query knows where it stopped. Delta's is log compaction, so
readers start from the newest snapshot instead of replaying from commit 0 — without it,
a table with a million commits would take minutes just to decide which files to read.

### The one-sentence version

**Delta is Parquet plus an append-only log of which files count.** Atomicity, isolation,
time travel, idempotent writes and partition overwrite are all consequences of that
single indirection.
