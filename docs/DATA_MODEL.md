# Data model

Every table and collection in the project, what it is for, and what each
layer is allowed to do. Column lists are the authoritative ones — if the code and this
file disagree, the code is right and this file is a bug.

```
Kafka                Delta (./data)                    MongoDB
─────                ──────────────                    ───────
weather.obs.raw ──▶  bronze.observations ──┐
                                           ├──▶ obs_latest      (live, per station)
weather.obs.dlq ◀──  (rejects)             └──▶ metrics_5min    (live, per window)
                            │
                            ▼
                     silver.observations ◀── silver.station_dim (SCD2)
                            │
                            ▼
                     gold.daily_station_metrics ──────▶ metrics_daily
```

---

## Kafka topics

### `weather.obs.raw`

6 partitions, 7-day retention, keyed by `station_id`. JSON payload, one observation per
message. Written by the producer, read by both streaming jobs.

```json
{"station_id": "IL-TLV-01", "observed_at": "2026-12-19T19:16:27.513Z",
 "ingested_at": "...", "temp_c": 14.8, "humidity_pct": 71.0, "wind_speed_ms": 3.2,
 "wind_dir_deg": 240, "pressure_hpa": 1013.2, "precip_mm": 0.0,
 "source": "simulator", "schema_version": 1}
```

### `weather.obs.dlq`

3 partitions, **30-day** retention — rejects outlive good data, because they are
investigated days later. Keyed by the original `station_id` so a replay lands on the
same partition it came from.

```json
{"reason": "parse_error", "failed_at": "...", "source_topic": "weather.obs.raw",
 "source_partition": 3, "source_offset": 41827, "raw_key": "IL-TLV-01",
 "raw_value": "{\"station_id\":\"IL-TLV-01\",...,\"humidi"}
```

`raw_value` is the undecoded original. It is what makes this a *recovery* system rather
than a logging system.

---

## Delta tables

### `bronze.observations` — `data/bronze/observations`

**Immutable archive.** Partitioned by `dt`, append-only, never edited. 19 columns:
the observation, plus the Kafka coordinates, plus the raw payload.

| Column | Type | |
|---|---|---|
| `station_id` | string | from the payload |
| `observed_at` | timestamp | event time, **millisecond** precision |
| `ingested_at` | timestamp | when the producer built the record |
| `temp_c` `humidity_pct` `wind_speed_ms` `pressure_hpa` `precip_mm` | double | measurements |
| `wind_dir_deg` `schema_version` | int | |
| `source` | string | `simulator` or `open-meteo` |
| `raw_key` | string | Kafka key, survives an unparseable payload |
| `raw_value` | string | the original JSON, verbatim |
| `parse_ok` | boolean | did `from_json` produce anything |
| `kafka_topic` `kafka_partition` `kafka_offset` `kafka_timestamp` | | the coordinates |
| `dt` | date | **partition column**, from `observed_at` |

**What bronze may not do:** judge. 999 °C is stored. Duplicates are stored twice. A
45-minute-late record is stored as if it were on time. The only rows missing are the
ones that went to the DLQ, and they are missing because there was no row to write.

### `silver.observations` — `data/silver/observations`

**One row per real observation**, conformed, enriched and flagged. Partitioned by `dt`.
14 columns.

| Column | Type | |
|---|---|---|
| `station_id` | string | |
| `station_name` `lat` `lon` `elevation_m` | | joined from the station dimension |
| `observed_at` | timestamp | |
| `temp_c` `humidity_pct` `wind_speed_ms` `pressure_hpa` `precip_mm` | double | |
| `is_valid` | boolean | every measurement inside `VALID_RANGES` |
| `quality_flag` | string | `temp_c_out_of_range`, or null |
| `dt` | date | partition column |

**What changed from bronze:** duplicates collapsed on `(station_id, observed_at)`,
station metadata joined **as of `observed_at`** (see `silver.station_dim` below),
quality flagged. **Nothing was deleted** — a 999 °C reading is
still here, carrying `is_valid = false`. Deleting it would make a broken sensor
indistinguishable from a quiet one.

**What was dropped:** the Kafka coordinates, `raw_value`, `parse_ok`, `source`,
`schema_version`, `wind_dir_deg`. Silver is a modelling layer, not an audit trail;
bronze keeps the provenance. *(Arguable — keeping `kafka_offset` would let a silver row
be traced back to its message. Still open — see MEDALLION.md "Still to do".)*

### `silver.station_dim` — `data/silver/station_dim`

**The station registry, with history.** Slowly-changing dimension, type 2: one row per
*(station, period of validity)*. Not partitioned — eight stations, a handful of versions.

| Column | Type | |
|---|---|---|
| `station_id` | string | the key. Not a tracked attribute: a change to it is a different station |
| `station_name` `lat` `lon` `elevation_m` | | the tracked attributes. A change to any one opens a new version |
| `valid_from` | timestamp | when this version became true. A station's **first** version starts at `1970-01-01`, not at the moment the dimension was built — see INCIDENTS §12 |
| `valid_to` | timestamp | when it stopped. `9999-12-31` while open — **a sentinel, not null** |
| `is_current` | boolean | `valid_to == 9999-12-31`, materialised so filters do not have to know the sentinel |

Refreshed by `make dimension`, which folds the current registry into the history. The
silver job joins **as of the observation** — `observed_at >= valid_from AND < valid_to` —
so rebuilding last March uses March's elevation rather than today's.

The periods abut exactly: `valid_to` of one version equals `valid_from` of the next. A
gap would lose observations; an overlap would duplicate them.

**What it may not do:** be overwritten in place. Closing a row is how a change is
recorded; editing one is how history is lost. A retired station keeps its closed row,
because its observations are still in the lake and still need something to join to.

### `gold.daily_station_metrics` — `data/gold/daily_station_metrics`

**Business numbers.** One row per (station, day). Partitioned by `dt`. 10 columns.

| Column | Type | |
|---|---|---|
| `station_id` | string | |
| `dt` | date | partition column |
| `min_temp_c` `max_temp_c` `avg_temp_c` | double | **valid readings only** |
| `max_wind_ms` `total_precip_mm` | double | valid readings only |
| `reading_count` | bigint | **every** row in silver |
| `valid_count` | bigint | how many were usable |
| `completeness_pct` | double | `100 * valid / reading`, 1 d.p. |

The asymmetry between the aggregates and `reading_count` is deliberate: exclude the bad
readings from the numbers, but keep them in the denominator, so the exclusion shows up
as a completeness figure rather than disappearing.

**On `total_precip_mm`, and rate-independence.** It is the only *additive* metric here —
min/max/avg describe a state, precipitation accumulates — and that makes it the only one
sensitive to how often a station reports. `precip_mm` therefore means *accumulation since
the station's previous reading*, so each row carries its own slice of elapsed time and a
day's total is the same whether readings arrive every 400 ms or every 15 minutes:

| reading interval | daily total across 5 seeds (mm) |
|---|---|
| 1 second | 3.3 · 2.5 · 0.1 · 0.0 · 18.3 |
| 1 minute | 4.4 · 6.7 · 12.5 · 13.9 · 36.8 |
| 15 minutes | 15.0 · 3.6 · 22.7 · 21.0 · 9.4 |

**History keeps the old meaning.** The change was to what `precip_mm` *means*, and bronze
is immutable — rows written before 2026-12-20 carry the old per-reading semantics, so a
backfill of those days faithfully reproduces totals around 1,000 mm. That is the backfill
working correctly, not failing. Redefining a field splits your history in two; adding a
column does not. This is what `schema_version` is for, and why a semantic change costs
more than a schema change.

Varying by weather, not by rate. An earlier version drew a random amount per *reading*,
which at this project's ~216,000 readings per station per day produced roughly 4,300 mm —
a once-in-a-century flood, daily, on every station. It passed every test, because no test
looked at a whole day. The general rule it taught: **rate-independent metrics survive a
compressed-time simulator; rate-dependent ones do not.**

A station with nothing but broken readings appears here with `valid_count = 0`,
`completeness_pct = 0.0` and null aggregates — present and visibly dead, rather than
absent.

---

## MongoDB collections

Mongo is the **serving** store: point lookups by key, millisecond latency, small, and
entirely rebuildable from the lake. Losing it is an inconvenience, not an incident.

### `obs_latest` — "what is this station doing now?"

One document per station. `_id = station_id`, so a lookup is a primary-key hit with no
secondary index.

```json
{"_id": "IL-TLV-01", "station_id": "IL-TLV-01",
 "observed_at": ISODate("2026-12-19T19:16:27.513Z"),
 "temp_c": 14.8, "humidity_pct": 71.0, "wind_speed_ms": 3.2, "pressure_hpa": 1013.2}
```

Written by the speed layer with an `observed_at: {$lt: ...}` guard, so a replayed or
late record cannot move the reading backwards in time.

### `metrics_5min` — "how has it behaved recently?"

One document per (station, 5-minute window). Unique compound index on
`(station_id, window_start)`; TTL index drops documents after 30 days.

```json
{"station_id": "IL-TLV-01", "window_start": ISODate("...19:00:00Z"),
 "window_end": ISODate("...19:05:00Z"), "avg_temp_c": 41.1, "min_temp_c": 12.4,
 "max_temp_c": 999.0, "max_wind_ms": 8.2, "reading_count": 702}
```

**These numbers include invalid readings**, which is why `avg_temp_c` can read 41 °C for
a station currently at 14.8 °C. The speed layer is best-effort by design: bronze keeps
the 999s, so the live view averages them. Written in `append` mode, so a window appears
only once the watermark has passed its end — results lag by ~10 minutes.

### `metrics_daily` — the gold table, served

One document per (station, day), mirrored from gold on every backfill. Keyed on
`(station_id, dt)` and upserted, so re-running a day updates rather than duplicates.

**This is the collection to trust.** Same raw data as `metrics_5min`, with the invalid
readings excluded and counted.

---

## The same day, three ways

The clearest illustration of why the project has the shape it does:

| | `metrics_5min` (speed) | `metrics_daily` (batch) |
|---|---|---|
| Tel Aviv average | ~41 °C | ~14 °C |
| Includes 999 °C readings | yes | no |
| Includes 45-minute-late records | no — dropped by the watermark | yes — bronze kept them |
| Latency | seconds | after the day closes |
| Completeness reported | no | yes |

Neither is wrong. The stream is fast and approximate, the batch is slow and correct, and
**the batch wins**. That is the lambda architecture in one table.
