# The medallion contract

[DATA_MODEL.md](DATA_MODEL.md) says what each table *contains*. This says what each layer
is **allowed to do** — and, where possible, which test fails if it doesn't.

A layered architecture is a set of rules about what may read what and who may change
what. Written only in a document, those rules survive until the first deadline. The ones
below that can be mechanically checked, are.

## The layers

| | May read | May not | Retention | Enforced by |
|---|---|---|---|---|
| **bronze** | Kafka only | judge, de-duplicate, repair | 90 days | `test_only_bronze_has_no_upstream` |
| **silver** | bronze | delete a row; read Kafka | 730 days | `test_no_table_skips_a_layer` |
| **gold** | silver | read bronze; publish unvalidated | forever | `test_no_table_skips_a_layer` |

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

Five properties are asserted in `tests/unit/test_catalog.py`, which needs no Spark, no
Docker and no data — they are claims about the shape of the project, and they run in
milliseconds:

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

## Maintenance

```bash
make maintain    # OPTIMIZE: compact small files. Safe, reversible.
make vacuum      # OPTIMIZE + VACUUM: delete superseded files. Irreversible.
```

**OPTIMIZE** rewrites many small files into few large ones as a single commit. Measured
on this project's gold table: **a reader went from opening ~126 files to opening 2**, for
16 rows. One commit per micro-batch and one rewrite per backfill, with nothing ever
tidying up.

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

## Still to do

- **SCD2 on the station dimension.** Station metadata — name, elevation, sensor model —
  changes over time, and gold currently joins today's values onto historical rows. A
  rebuild of last March would silently use this March's elevation. Fixing it means
  `valid_from` / `valid_to` on the dimension and a join on the observation date, plus a
  test that a historical rebuild reproduces the *old* values.

  **In progress on the `scd2-station-dimension` branch**, where the dimension table, the
  as-of join and 12 tests covering the four cases are written and `apply_scd2` itself is
  not yet. On a branch rather than here because `main` should not carry a
  `NotImplementedError` — and because the bug this fixes is the nastiest kind the
  project has produced: the backfill is idempotent, reproducible, and wrong. Every
  property anyone would think to check holds.
- **`kafka_offset` through to silver**, so a silver row can be traced to its message
  without going via bronze. Costs one column; currently requires a join.
