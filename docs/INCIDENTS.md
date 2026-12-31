# Incidents

Things that went wrong while building this, written up as they were found. Each entry
is **symptom → diagnosis → root cause → fix → lesson**.

Separate from [DECISIONS.md](DECISIONS.md) on purpose. That file answers *"why is the
code like this?"*. This one answers *"what did you not see coming?"* — which is the more
interesting question, and the one that gets asked in interviews.

A pattern runs through most of these: **seven of the twelve raised no error at all.** They produced confident, plausible, wrong answers. A crash tells you where to
look; a wrong number does not tell you it is wrong.

---

## 1. The pipeline filled a 413 GB disk

**Date:** 2026-12-20 · **Severity:** stopped all other work on the machine

### Symptom

The laptop ran out of disk. Not the project — the whole machine. This project was the
only new thing on it.

### Diagnosis

The obvious suspects were all innocent:

```
./data (the Delta tables, bind-mounted)     567 MB
docker volumes (Kafka + Mongo)              414 MB
docker build cache                            0 B
```

567 MB of data cannot fill 413 GB. `docker system df` showed the totals but not the
culprit — it reports `Containers 159.7GB` without saying which. The answer came from
`docker ps -a --size`, which breaks it down per container:

```
skylake-spark-job       127GB  (virtual 128GB)   Exited (1)
skylake-spark-serving    32.4GB (virtual 33.3GB) Exited (1)
skylake-producer          4.1kB                  Exited (0)
skylake-mongo             8.19kB                 Exited (0)
```

### Root cause

Two compounding mistakes.

**Spark writes shuffle spill and scratch to `/tmp` inside the container.** That is the
container's *writable layer* — not a volume, not the bind mount. It is invisible to
`du` on the project directory and to `docker volume ls`, which is exactly why the first
twenty minutes of looking found nothing.

**`restart: on-failure` had no retry cap.** Both services had exited with status 1.
Docker restarted them, they failed again, and each attempt spilled more scratch. An
overnight crash loop turned a leak into 159 GB.

### Fix

Three guards, in `docker-compose.yml`:

```yaml
tmpfs:
  - /tmp:size=2g        # RAM-backed, hard-capped, discarded when the container stops
logging:
  driver: json-file
  options: {max-size: "10m", max-file: "3"}
restart: on-failure:3   # was: unlimited
```

The tmpfs is the important one. A runaway job now fails with *"No space left on device"*
inside its own container at 2 GB. **The host disk is no longer reachable from there.**

Plus two Makefile targets so the question is cheap to ask:

```bash
make disk      # df + per-container sizes + docker system df + ./data, one view
make reclaim   # prune stopped containers and build cache, keep images
```

`make reclaim` recovered 159.7 GB and took the disk from 92% to 54%.

### Lessons

- **`du` and `docker volume ls` do not see container writable layers.**
  `docker ps -a --size` does. That column is the first place to look, not the last.
- **An uncapped restart policy turns a bug into an outage.** The job failing was a
  nuisance; the job failing *repeatedly, unattended, all night* was the incident.
- **Bound what you cannot watch.** A tmpfs with a size limit converts a silent,
  unbounded, invisible failure into a loud, immediate, local one. That trade is almost
  always worth making.
- The cost was not a design error — it was leaving a dev stack running after walking
  away. `make down` at the end of a session would have prevented all of it.

---

## 2. De-duplication would have destroyed 57% of the data

**Severity:** would have been silent and unrecoverable

### Symptom

None. Every test was green, lint was clean, CI was green.

The problem surfaced only when the real topic was consumed and the counts reconciled
against the producer's own ledger:

```
duplicate pairs measured:  1157 in 2000 records  (115%)
duplicate rate configured:                         3%
```

A 38× discrepancy, and a figure over 100% that should have been impossible.

### Root cause

`observed_at` was rendered at **second** precision. The producer emits 20 records/sec
across 8 stations, so each station produced ~2.5 observations inside the same second —
all with an identical timestamp.

`(station_id, observed_at)` is the de-duplication key. It was not unique. Step 5 would
have collapsed ~57% of legitimate observations into single rows, and the daily
aggregates would have been quietly wrong forever.

### Fix

One word: `timespec="milliseconds"`. Plus two regression tests.

After: 26 duplicate pairs in 992 records, exactly matching the producer's tally of 52
duplicate records.

### Lessons

- **The test suite had a blind spot shaped exactly like the bug.** Tests stepped the
  clock in 5-minute increments, so keys never collided. A test only has power if its
  inputs can distinguish the right answer from the wrong one.
- **Testing and verification catch different things.** Unit tests check "does this
  function do what I think?". Reconciling against independent ground truth checks "does
  the system do what I think, on real data?". This project needs both, and this bug is
  why.
- The producer's fault ledger — a tally it keeps and never sends downstream — is what
  made the discrepancy visible at all. **Build the oracle before you need it.**

---

## 3. A verification script reported an impossible number

**Severity:** undermined the project's headline claim

### Symptom

`verify_restart.sh` printed:

```
ROWS=84308 DISTINCT_OFFSETS=84412
```

More distinct `(partition, offset)` pairs than rows. Arithmetically impossible for any
fixed table.

### Root cause

The script called `.count()` and then a separate `countDistinct`. A Spark DataFrame is
lazy and re-reads its source for every action, and the streaming job was still
appending. The two numbers described two different Delta versions — two different
tables.

### Fix

One action, one snapshot:

```python
df.agg(count("*"), countDistinct("kafka_partition", "kafka_offset"))
```

### Lesson

**In Spark, two actions over a live source are two different questions.** Any check
that compares numbers must gather them in a single action. The verdict happened to be
correct, but a check that can print an impossible number is not trustworthy enough to be
the evidence for anything.

---

## 4. A verification script tested code that did not exist

**Severity:** an hour debugging the wrong thing

### Symptom

`verify_invariant.sh` FAILED with `bronze=975, dlq=0` against 992 produced — immediately
after `classify_rejects` and `write_dlq` were written and their tests passed.

The numbers were *explicable*, which is what made it convincing: 975 = 992 − 17 parse
errors, exactly what the old Step 2 code would produce.

### Root cause

`docker compose run spark-job` used `skylake-app:latest`, an image built before the new
code existed. The container ran the previous version. The code on disk was never
executed.

### Fix

The script now runs `docker compose build` before anything else.

### It happened again (Step 6)

`make batch` had no rebuild, so the first run after the quality gate was written printed
**no gate output at all** — the container executed a `build_gold` from an image that
predated the `quality` package. Less costly this time only because the absence of output
was obviously wrong, rather than plausibly wrong.

`make batch`, `make bronze` and `make gold` now all rebuild first. Every target that
runs application code in a container needs it; the lesson did not generalise the first
time because it was applied to one script instead of to the category.

### Lesson

**A verification script that can test a stale build is worse than no script**, because
it produces wrong answers with the same authority as right ones. Thirty seconds of
rebuild is the price of the result meaning something.

And the second-order lesson, learned by repeating it: **fix the class, not the
instance.** The first fix patched one script. The hole was "any target that runs the app
image without rebuilding", and there were four of them.

---

## 5. A race that would always have truncated the DLQ

**Severity:** caught before it ran

### Symptom

None — spotted while reading the code after fixing incident 4.

### Root cause

`run()` used `spark.streams.awaitAnyTermination()` for both trigger modes. With
`processingTime` that is right: the queries never end, so the call returning means
something died.

With `availableNow` both queries *do* end, and `awaitAnyTermination` returns when the
**first** one does. The process would then exit and kill the other mid-flight.

The DLQ carries ~4% of the volume, so it always finishes last — meaning the truncated
query would **always** be the DLQ, breaking `raw == bronze + dlq` in precisely the
direction that looks like data loss.

### Fix

Branch on the trigger: `awaitTermination()` on each query for `availableNow`,
`awaitAnyTermination()` otherwise.

### Lesson

A concurrency bug with a *consistent* bias is more dangerous than a flaky one. This
would not have looked like a race — it would have looked like a reproducible data-loss
bug in the DLQ writer, and the search would have started in the wrong file.

---

## 6. A verification script asserted something it could not disprove

**Severity:** none — but it invalidated the claim it existed to prove

### Symptom

`verify_backfill.sh` passed, reporting all three of its claims as verified:

```
PASS: the day is byte-identical to its original state.
      Idempotent, self-healing, and other days were untouched throughout.
```

### Root cause

The third claim was vacuous. The script checked `OTHER_ROWS` — rows in gold outside the
day being rebuilt — and gold held exactly one day, so `OTHER_ROWS` was 0 before and 0
after. The assertion would have passed whether `replaceWhere` was surgical or whether
the job truncated the entire table on every run.

**That is the one claim the check existed for.** Idempotency and self-healing are
properties of any correct rebuild; *isolation* is what `replaceWhere` buys over
`mode("overwrite")`, and it was the only one not being tested.

### Fix

The script now backfills a second day first, so there is something to protect. It also
reports explicitly when no other day is available, rather than quietly claiming a pass:

```
8 rows in other partitions survived every rewrite, so
replaceWhere is surgical rather than a whole-table overwrite.
```

A second bug surfaced while fixing it: the shell extraction used `sed` on a multi-line
string without grepping the relevant line first, so `other_rows` came out as three lines
and the numeric comparison failed with a syntax error. The same extraction elsewhere in
the project greps first — the careful version and the careless version were twenty lines
apart.

### Lesson

**A check that cannot fail is not a check.** This is the same flaw as §2's blind spot,
one level up: there the test inputs could not distinguish right from wrong, here the
*environment* could not. Both passed, both proved nothing, and both looked like
evidence.

Worth asking of any new assertion: *what would have to be true for this to fail?* If the
answer is "nothing reachable from here", the assertion is decoration.

## 7. A function that stopped a Spark session it did not create

**Severity:** invisible until the pipeline ran twice in one process

### Symptom

Every end-to-end test errored with:

```
java.lang.IllegalStateException: No active or default Spark session found
```

The bronze job and the serving job had both run successfully. Only the batch job, and
everything after it, failed.

### Root cause

`batch.jobs.run()` ended with `spark.stop()`. Combined with `build_session`, which uses
`getOrCreate()`, that means the function **adopted the caller's session and then
destroyed it**. In the test, the session belonged to a module-scoped fixture; every
assertion that came after the batch job was reading from a dead session.

Invisible from the CLI, because `skylake batch --date ...` runs one job and then the
interpreter exits, taking the JVM with it. The bug only exists when something runs two
jobs in one process — which is exactly what an end-to-end test does, and what any
future orchestrator would do.

### Fix

Delete the `stop()`. Whoever created the session closes it; from the CLI that is the
interpreter exiting.

### Lesson

**`getOrCreate` means you may not own what you were handed.** Acquiring a shared
resource and releasing it unconditionally is the same error as a library closing a file
handle it was passed. Free what you allocated — nothing else.

The reason this surfaced in Step 7 and not Step 5 is that it is a *composition* bug: the
function was correct alone and wrong in sequence. Unit tests exercise functions alone
almost by definition, which is the gap integration tests exist to cover.

---

## 8. A test fixture made two fault categories overlap

**Severity:** none — but it looked like a de-duplication bug

### Symptom

End to end, `bronze − silver` came to 13 where the fixture had injected 11 duplicate
pairs. Two rows too many had been removed, which reads as de-duplication eating real
data — the exact failure mode of INCIDENTS §2.

### Root cause

Not the pipeline. The fixture emitted one reading per station per **minute**, and the
`late_event` fault shifts `observed_at` back by exactly **45 minutes**. On a one-minute
grid a late record from minute 50 lands precisely on the genuine reading from minute 5:
same station, same event time, therefore the same de-duplication key.

De-duplication merged them, correctly. Under a `(station_id, observed_at)` key those two
records *are* the same observation.

### Fix

The fixture now spaces readings 70 seconds apart. 2700 is not divisible by 70, so a
shifted record can never coincide with another reading and each fault stays
independently measurable.

### Lesson

Worth separating two things here. The fixture was fixed so the arithmetic stays legible
— but the underlying coupling is **real, and it does not go away in production**. Real
stations report on a fixed grid, so a replayed or late-arriving record genuinely is a
duplicate under an event-time key, and no amount of care in the pipeline distinguishes
them. "Late" and "duplicate" are not independent categories; the fixture simply stopped
pretending otherwise.

The near-miss is the interesting part: the evidence pointed at the most expensive bug
this project has already had, and the cause was two lines of test setup.

## 9. The reconciliation found an 8.8% gap on its first run

**Severity:** none — the architecture already handles it. But nothing else would have
found it.

### Symptom

The first real run of `make reconcile` reported the batch layer ahead of the speed layer
by **+8.4% to +8.9% on every one of eight stations**, net +15,435 readings.

The expected gap is near zero: late events (3% of input) put the batch layer ahead,
duplicates (3%, half of them extra copies) put the speed layer ahead, and they roughly
cancel. Consistency across all eight stations ruled out noise.

### Diagnosis

Mongo held only **30 distinct 5-minute windows** for that day, spanning 15:55 to 19:00.
Silver spanned 15:56:31 to 19:18:55 — the speed layer was missing the last ~14 minutes,
about 1,900 readings per station, which is the gap.

### Root cause

**`availableNow` does not flush open windows on termination.**

In append mode a window is emitted only once the watermark has passed its end, and the
watermark derives from the greatest event time seen. `availableNow` drains the topic and
stops — leaving every window within the 10-minute watermark delay of the final record
still open, and never emitted.

Not a bug. The watermark promising "I will wait 10 minutes past a window's end" means
exactly this when the stream stops inside those 10 minutes. In a continuously-running
job it self-resolves: the next batch advances the watermark and the windows publish.

### Why nothing else caught it

**Every test in the project uses `availableNow`** — it is what makes a streaming job
terminate, and therefore testable. So every test shares the blind spot precisely. The
end-to-end suite asserts the speed layer saw *fewer* readings than the batch layer, and
that assertion passes for this reason as readily as for the intended one.

The reconciliation runs against production state rather than a fixture, and compares two
independently-computed numbers. That is the only configuration in which this is visible.

### Resolution

Nothing to fix. The batch layer reads bronze, where every record landed regardless of
window state, so gold is unaffected — which is the argument for having a batch layer,
demonstrated rather than asserted.

### Lesson

**A tool that only ever reports zero is not evidence that the system is correct; it is
evidence that the tool is not looking.** This one printed a number nobody predicted,
first time out, and the explanation turned out to be a real property of the framework.

Also worth stating: *the test suite cannot be the only oracle.* Here the entire suite
shared one systematic blind spot, because the thing that makes streaming testable is the
same thing that hides this behaviour.

## 10. Two engines, two different averages

**Severity:** none in the data — but the test asserting they agreed was wrong

### Symptom

Step 11 builds the gold table a second time, in SQL, and a dbt test compares the two row
for row. First run: **10 of 16 rows differed.**

### Diagnosis

Every count matched. Every `min`, every `max`, every `completeness_pct` matched. Only
`avg_temp_c`, and only in the last digit:

```
dbt   -5.118613138686134        spark   -5.1186131386861335
dbt    3.284712553593656        spark    3.2847125535936588
dbt   13.68582210492198         spark   13.68582210492196
```

### Root cause

**IEEE 754 addition is not associative.** `(a + b) + c` and `a + (b + c)` differ in the
last bits, and the two engines sum ~22,000 doubles in different orders — Spark
partition-by-partition, DuckDB in its own vectorised order.

Which aggregates are affected follows directly: `min` and `max` are order-independent
and matched exactly; `completeness_pct` is rounded to one decimal and matched;
`avg` and `sum` are order-dependent and did not.

### Fix

The test, not the models. Floating-point columns compare with a `1e-9` tolerance and a
null-safe guard; integers and counts still compare exactly.

The threshold is chosen from both sides: far tighter than any difference a real logic
error could produce — a wrong filter moves an average by whole degrees — and far looser
than accumulated rounding over tens of thousands of rows.

### Lesson

**Two engines will essentially never agree bit-for-bit on a floating-point aggregate.**
An equivalence test that demands it fails for a reason having nothing to do with the
logic it claims to check, and the most likely response to a test like that is to stop
believing it.

Worth noticing what *did* match: every integer, exactly, across 16 rows and two
implementations. That is the part that would have caught a real disagreement, and it is
why counts belong in an equivalence test even when the floats need slack.

## 11. Two specification bugs, found before they cost anyone time

**Severity:** none — caught by process

Each step's tests were written first, then solved privately against a throwaway
reference implementation before being handed over as an exercise. That caught:

- **`from_json` in PERMISSIVE mode returns a struct of all-nulls on malformed input,
  not a null struct.** So `col("obs").isNotNull()` is true for complete garbage, and the
  obvious implementation of `parse_ok` is true for everything. The spec had asserted the
  wrong thing.
- **`collect()` converts timestamps to the driver's local timezone.** A test asserting a
  UTC datetime passed in CI and failed locally by three hours. Timestamp assertions now
  render inside Spark via `date_format`, which honours the session timezone. *(This one
  recurred in Step 4 and is now a named helper, `as_collected`.)*

### Lesson

**A specification nobody has executed is a hypothesis.** Writing the tests first is only
half of test-first; running them against a known-good implementation is the half that
finds the tests' own bugs.

---

## 12. The dimension had no history before the day it was built

**Date:** 2026-12-30 · **Severity:** shipped to a public repo

### Symptom

None. Twelve dimension tests green, lint clean, the quality gate passing all five checks,
and the silver row count exactly right: **922 rows, matching bronze-distinct**. The batch
job printed nothing unusual.

The problem appeared only when the table was actually queried, which happened *after* the
merge had been pushed:

```
silver rows for 2026-12-30 : 922
with NULL station_name     :  33
```

### Diagnosis

The 33 rows were not random. They were exactly the rows observed before the dimension's
`valid_from`:

```
dimension valid_from : 2026-12-30 23:06:37
observations         : 22:22:22  ->  23:07:42

rows observed BEFORE valid_from : 33
rows with NULL station_name     : 33      <- the same 33
null rows span                  : 43.9 to 44.2 minutes earlier
```

Forty-four minutes. Those are the `late_event` records — the chaos injector's
45-minute-backdated ones.

### Root cause

`apply_scd2` opened a station's first version at `effective_from`, meaning *now*. The
as-of join requires `observed_at >= valid_from`, so **every observation older than the
moment `make dimension` was first run matched no version at all.** The dimension had no
history before the day it was created, which defeats the one thing SCD2 exists for.

The join is a LEFT join, so nothing was dropped. The rows survived with the correct count
and hollow metadata.

### Why nothing caught it

Three independent safety nets, all silent:

- **12 dimension tests.** `test_an_empty_history_opens_a_row_for_every_station` asserted
  `valid_from == T1` — it *encoded the bug as the specification*. No test used an
  observation older than the dimension, so the case did not exist.
- **The quality gate**, all five checks passing. `completeness_pct` measures `is_valid`,
  which is about range checks on *measurements*. Nothing looked at the joined metadata.
- **Row-count reconciliation.** 922 silver = 922 bronze-distinct. The invariant this
  project leans on hardest was satisfied, because a left join preserves cardinality
  whether or not it matches anything.

The tell was already in the repo. `jobs.py`'s fallback path — written earlier, by the same
hand — uses `datetime(1970, 1, 1)` for `valid_from`, because the first version obviously
has to reach backwards. The same rule was not applied inside `apply_scd2`.

### Fix

`FAR_PAST = datetime(1970, 1, 1)`. A **station's first version** opens there; only a
*change* opens at `effective_from`:

```python
F.when(in_history, F.lit(effective_from)).otherwise(F.lit(FAR_PAST)).alias("valid_from")
```

The sentinels are now symmetric, and both mean *"unbounded as far as anyone knows"*:
`FAR_FUTURE` says we do not know when this version ends, `FAR_PAST` says we do not know
when the first one began. Only a change has a knowable moment.

Two tests changed to match, and both had asserted the wrong thing. A third was added for
the case none of them covered: an observation older than the dimension must still resolve.

And a check, because tests were not what was missing —
`check_station_metadata_present` runs on **silver**, not gold, since gold aggregates the
metadata away and by then the evidence is gone. It blocks the batch rather than warning.

### The second-order problem

Fixing the code does not fix the table. Re-running `make dimension` left `valid_from` at
`21:06:37`, because to SCD2 nothing had changed — and not rewriting history is the whole
point of type 2. **The dimension had to be dropped and rebuilt**, which is only safe
because it is derived from the registry and held no closed versions yet. Had it already
accumulated real history, this would have been a migration rather than a `rm -rf`.

### Lessons

- **A left join preserves your row count whether or not it matched.** Cardinality
  invariants cannot see a hollow row. That is exactly why they felt so reassuring here.
- **A test can encode the bug.** Twelve green tests described behaviour nobody had
  checked against reality, and the one assertion at the centre of it was simply wrong.
  Tests verify code against your understanding; they are silent when the understanding is
  what is broken.
- **Sentinels should be symmetric.** The unbounded end was handled carefully and the
  unbounded *beginning* was not considered at all — and asymmetry in a design is where
  the unexamined case hides.
- **A fix to a historical table is not a code change.** Type 2 refuses to rewrite the
  past, so correcting a dimension means a deliberate rebuild or migration.
- The bug was found by **running it against real data and looking at the output** — the
  one verification step still outstanding when the merge was pushed.

---

## What these have in common

| Incident | Did it raise an error? | How was it found? |
|---|---|---|
| 1. Disk | eventually, everywhere | the machine stopped working |
| 2. Dedup key | no | reconciliation against ground truth |
| 3. Impossible count | no | the number was absurd on its face |
| 4. Stale image | yes — but a *plausible* failure | the numbers looked explicable |
| 5. DLQ race | no | reading the code |
| 6. Vacuous assertion | no — it *passed* | noticing OTHER_ROWS was 0 |
| 7. Stopped a shared session | yes, loudly | running two jobs in one process |
| 8. Fixture fault overlap | no — looked like a real bug | counts off by exactly two |
| 9. Unflushed trailing windows | no | the reconciliation, on its first run |
| 10. Float summation order | the test failed, loudly | building the same table twice |
| 11. Spec bugs | yes, once executed | running the spec |
| 12. Dimension had no past | no — *everything* was green | querying the table it produced |

**Seven of the twelve raised no error at all** — count the column above. Of the five that
did, #1 surfaced only once the disk was full and #4 reported a *plausible* wrong answer, so
three gave a signal anyone would act on immediately.

(That sentence has been wrong twice. It said "eight of eleven", then "nine of twelve", both
arrived at by incrementing rather than by counting the table four lines above it — in the
document whose argument is that confident unverified numbers are the expensive failure mode.
It is now derived from the table, and so is every other copy of it.)

The one defence that worked repeatedly was **comparing the system against something that knows the answer
independently** — the producer's fault ledger, an arithmetic invariant, a second
implementation. Tests verify a function against your understanding of it. Only an
independent oracle catches the cases where your understanding was wrong.
