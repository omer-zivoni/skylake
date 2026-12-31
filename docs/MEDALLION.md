# The medallion contract

[DATA_MODEL.md](DATA_MODEL.md) says what each table *contains*. This says what each layer
is **allowed to do** — and, where possible, which test fails if it doesn't.

A layered architecture is a set of rules about what may read what and who may change
what. Written only in a document, those rules survive until the first deadline. The ones
below that can be mechanically checked, are.

## The layers

| | May read | May not | Retention | Enforced by |
|---|---|---|---|---|
| **bronze** | Kafka only | judge, de-duplicate, repair | 90 days | `test_only_bronze_facts_have_no_upstream` |
| **silver** | bronze | delete a row; read Kafka | 730 days | `test_no_table_skips_a_layer`; flag-never-delete by `test_batch_transforms.py` |
| **gold** | silver | read bronze; publish unvalidated | forever | `test_no_table_skips_a_layer`; the gate by `test_quality_gate.py` |

### bronze — the archive

**Everything that could be represented, exactly as it arrived.** Append-only, never
edited, no judgement: 999 °C is stored, duplicates are stored twice, a 45-minute-late
record is stored as though it were on time.

The only records missing are those in the DLQ, and they are missing because there was no
row to write — not because anyone decided they were bad.

*Why:* every other layer is derived and rebuildable. Bronze is the only thing that is
not, so it is the only layer where "we didn't keep it" is unrecoverable.

### silver — the model

One row per real observation. De-duplicated on `(station_id, observed_at)`, station
metadata joined, measurements range-checked.

**Flagged, never deleted.** A reading of 999 °C stays, carrying `is_valid = false`.
Removing it would make a broken sensor indistinguishable from a quiet one — the station
would simply appear to report less, and nothing would say why.

### gold — the numbers

One row per station per day. Invalid readings are **excluded from the aggregates and
counted in `completeness_pct`**, so the exclusion is visible rather than silent.

Nothing reaches gold without passing the quality gate. A failing ERROR check means the
partition is not written at all, and the previous version keeps serving.

## The rules with teeth

Nine properties are asserted in `tests/unit/test_catalog.py`, which needs no Spark, no
Docker and no data — they are claims about the shape of the project, and they run in
milliseconds. The five worth explaining:

1. **No table skips a layer.** Gold reading bronze directly is the most common way a
   medallion architecture rots: it works, it is quicker to write, and it quietly
   reimplements silver's de-duplication somewhere else. Six months later the two
   disagree and nobody knows which is right.
2. **Only bronze has no upstream.** A silver or gold table with no declared source is
   either reading from outside the lake — which should go through bronze — or has an
   undeclared dependency, which makes the catalog a lie.
3. **The dependency graph is acyclic.**
4. **No module builds a table path by hand.** `catalog.path()` is a single source of
   truth only if nothing bypasses it. The failure it prevents is undramatic: someone
   moves a table, nine call sites are updated, and the tenth is in a script nobody ran
   this month.
5. **Retention increases down the layers.** Bronze is the largest and the most
   reproducible; gold is the smallest and the only one anyone reports from. Keeping raw
   data longer than the business numbers derived from it would be the wrong way round.

The other four are mechanical: every declared upstream exists, facts are partitioned by
date, dimensions are not, and `catalog.path()` rejects a table nobody declared.

## Maintenance

```bash
make maintain    # OPTIMIZE: compact small files. Safe, reversible.
make vacuum      # OPTIMIZE + VACUUM: delete superseded files. Irreversible.
```

**OPTIMIZE** rewrites many small files into few large ones as a single commit. Measured
on this project's gold table on 2026-12-25, when it held 16 rows: **a reader went from
opening ~126 files to opening 2**. One commit per micro-batch and one rewrite per
backfill, with nothing ever tidying up.

The surprise, and the reason the job reports two numbers: **files on disk go up after an
OPTIMIZE.** Compaction writes the new files and marks the old ones removed *in the log*;
the bytes stay until VACUUM. What falls is the count a reader actually opens — which is
the one that turns into query time.

**VACUUM** deletes the tombstoned files. It is the irreversible one: it destroys time
travel past the retention window, and a reader that started before it can fail mid-query.
Delta refuses intervals under 7 days unless a safety flag is disabled, and **this project
does not disable it**. Consequently `make vacuum` usually deletes nothing here — every
file is minutes old against a 730-day retention. That is the safety working, not the job
failing.

Gold is never vacuumed at all: `retention_days = None`. Its history is small and it is
the only layer anyone reports from, so being able to answer *"what did this say last
month?"* is worth more than the disk.

## The station dimension (SCD2)

`silver.station_dim` keeps one row per *(station, period of validity)*. When a station is
re-sited or its elevation corrected, the existing row is **closed** — `valid_to` set to
the moment of change — and a new one opened. Nothing is updated in place.

```bash
make dimension    # fold the current registry into the history
```

The silver job then joins **as of the observation**, not as of today:

```sql
observed_at >= valid_from AND observed_at < valid_to
```

So rebuilding last March uses March's elevation. Without it the backfill was idempotent,
reproducible, and produced an answer that had never been true — the worst combination,
because every property you would check held.

Two implementation notes worth keeping:

**`valid_to` is a sentinel, not null.** An open row carries `9999-12-31`. Nulls would
make every join need `(valid_to IS NULL OR observed_at < valid_to)` — easy to write,
easy to forget, and forgetting it silently drops every *current* row.

**The periods abut exactly**, so `valid_to` of one version equals `valid_from` of the
next. A gap loses observations; an overlap duplicates them. The `>=` / `<` pair gives the
boundary to the newer period.

**It returns the whole history rather than issuing a `MERGE`.** For eight stations that
is simpler, pure and testable without a Delta table. At a million rows you would want
`DeltaTable.merge` so the untouched majority is not rewritten — the trade is stated in
the docstring rather than discovered later.

### Facts and dimensions obey different rules

Adding the dimension broke two catalog tests, correctly: it has no upstream *in the lake*
(it comes from a reference registry) and it is not partitioned by date (eight rows). Both
rules had been written assuming every table was a fact.

`Table.kind` now distinguishes them, and the rules are scoped. **The rules were too
crude, not the dimension** — a layer contract that cannot express "this is a dimension"
gets worked around rather than obeyed.

## Still to do

- **`kafka_offset` through to silver**, so a silver row can be traced to its message
  without going via bronze. Costs one column; currently requires a join.
