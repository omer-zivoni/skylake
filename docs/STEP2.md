# Step 2 — Kafka → bronze Delta

Your task. The plumbing is done; the logic is yours.

| Done for you | Yours to write |
|---|---|
| `common/spark.py` — session builder, version pins | `streaming/bronze_job.py` — four functions |
| `streaming/schema.py` — the Spark-side contract | |
| `docker/Dockerfile` — JRE, PySpark, pre-cached jars | |
| `docker-compose.yml` — the `spark-job` service | |
| `tests/spark/` — 17 tests that are your specification | |
| `scripts/verify_restart.sh` — the kill-and-restart proof | |

---

## Before you write anything

Read these five things. An hour here saves three later.

**1. A streaming DataFrame is a query, not data.** `spark.readStream...` builds a plan.
Nothing reads from Kafka until `.start()`. You cannot call `.count()` or `.show()` on it.

**2. `from_json` returns null, it does not raise.** On malformed JSON you get a null
struct. On valid JSON missing a field you get a struct with a null field. Those are
different outcomes and telling them apart is most of this step.

**3. The checkpoint directory is the exactly-once guarantee.** Spark writes committed
Kafka offsets there, atomically with the data. Delete it and the job reprocesses from
`startingOffsets`. It is not a cache. Losing it means reprocessing or data loss.

**4. Triggers decide when a micro-batch runs.** `processingTime="5 seconds"` runs every
five seconds forever. `availableNow` drains whatever is in the topic and then *stops* —
which is what makes a streaming job testable, because a test cannot wait forever.

**5. `startingOffsets` only applies on a fresh checkpoint.** Set it to `earliest` and
restart an existing job and nothing happens: the checkpoint wins. This confuses everyone
exactly once.

Reference: the Spark *Structured Streaming Programming Guide* and the *Kafka Integration
Guide*. Those two pages cover everything here.

---

## The work

### Setup

```bash
make venv          # reinstall: pyproject now has a [spark] extra
make test-spark    # 17 failures. That is correct — they are the brief.
```

### 1. `parse_observations` — most of the learning

Pure DataFrame in, DataFrame out. No session, no Kafka, no I/O. That is exactly why the
tests can hand it a fabricated DataFrame and assert on precise values, and it is the
discipline every transform in this project follows.

The docstring in `bronze_job.py` lists every input and output column. The tests tell you
when you are right:

```bash
make test-spark
```

Work one failure at a time. The order they appear in the file is roughly the order of
increasing subtlety; `test_a_missing_field_still_counts_as_parsed` is the one that will
make you think.

### 2. `read_kafka_stream`

Three decisions, each with a defensible answer in either direction. Decide on purpose:

- `startingOffsets` — `earliest` or `latest`?
- `maxOffsetsPerTrigger` — what stops the first run against a full topic from trying to
  swallow the whole thing in one batch?
- `failOnDataLoss` — what *should* happen if Kafka aged out records you had not reached?

### 3. `write_bronze`

Delta, partitioned by `dt`, with a checkpoint. For now, write only `parse_ok` rows and
drop the rest — which is the wrong behaviour, deliberately. Step 3 replaces the drop with
a DLQ write. Leaving it wrong for one step gives the fix something to fix.

### 4. `run`

Wire them together. `build_session`, read, parse, write, `awaitTermination()`.

---

## Done when

```bash
make test-spark      # 17 green
make up              # kafka + producer
make stream          # the job, with logs
ls data/bronze/observations/      # dt=2026-12-08/ ... with parquet inside
make bronze          # row count, a sample, the parse_ok breakdown
make verify-restart  # the real test
```

`verify-restart` starts the job, lets it run, `kill -9`s it mid-batch, restarts it, and
asserts that the number of bronze rows equals the number of distinct
`(kafka_partition, kafka_offset)` pairs. If a message were processed twice you would see
more rows than distinct offsets.

**If that passes, you understand checkpointing.** If it fails, debugging it will teach
you more than anything I could have written for you.

---

## When it goes wrong

Spark stack traces are ~200 lines of Java with the real cause buried in the middle.
`Caused by:` is usually the line that matters — read from the bottom up.

| Symptom | Cause |
|---|---|
| `NoSuchMethodError` naming a Scala class | Scala suffix mismatch. Spark 3.5 is `_2.12`. |
| `ClassNotFoundException: ...KafkaSourceProvider` | Session built without `spark.jars.packages`, or jars never resolved. |
| `UnsupportedOperationException: Data source delta does not support streamed writing` | Delta extensions not configured on the session. |
| `Queries with streaming sources must be executed with writeStream.start()` | You called `.count()`/`.show()` on a streaming DataFrame. |
| Job starts, reads nothing, no error | `startingOffsets=latest` on a fresh checkpoint, with no new messages arriving. |
| Every restart reprocesses everything | The checkpoint path is not stable — probably inside the container rather than on the bind mount. |
| `java.io.IOException: Permission denied` under `/app/data` | Host `./data` ownership. `sudo chown -R $USER:$USER data`. |

Paste the trace at me when you are stuck. Reading Spark errors is a learnable skill and
I can shortcut it for you — but try the `Caused by:` line first.
