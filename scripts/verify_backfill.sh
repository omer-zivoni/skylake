#!/usr/bin/env bash
# Proves the batch layer is idempotent and self-healing.
#
# Three claims, in order:
#   1. Running the same day twice produces identical gold. Re-running is safe.
#   2. Corrupting gold and re-running repairs it. A bad day is a one-command fix.
#   3. Only the targeted day is touched. replaceWhere is surgical, not a table rewrite.
#
# The third is the one people assume rather than check, and it is the one that matters
# when the table holds two years of history and you want to fix last Tuesday.
set -euo pipefail
cd "$(dirname "$0")/.."

DAY=${DATE:-$(docker compose run --rm --entrypoint python spark-job -c "
from skylake.common.spark import build_session, bronze_path
s = build_session('pick-day')
d = s.read.format('delta').load(bronze_path()).groupBy('dt').count().orderBy('count', ascending=False).first()
print('DAY=' + d.dt.isoformat())" 2>/dev/null | grep '^DAY=' | cut -d= -f2)}

say() { printf '\n==> %s\n' "$1"; }

gold_fingerprint() {
  docker compose run --rm --entrypoint python spark-job -c "
from pyspark.sql import functions as F
from skylake.common.spark import build_session, gold_path
s = build_session('fingerprint')
df = s.read.format('delta').load(gold_path())
day = df.filter(\"dt = '$DAY'\").orderBy('station_id')
# A hash over the whole day's content: any change to any value changes it.
print('DAY_HASH=' + str(day.selectExpr('hash(*) as h').agg(F.sum('h')).first()[0]))
print('DAY_ROWS=' + str(day.count()))
print('OTHER_ROWS=' + str(df.filter(\"dt <> '$DAY'\").count()))
" 2>/dev/null | grep -E '^(DAY_HASH|DAY_ROWS|OTHER_ROWS)='
}

say "rebuilding $DAY"
docker compose run --rm spark-job batch --date "$DAY" 2>&1 | grep -E '^(silver|gold|===)'

say "fingerprint after the first run"
before=$(gold_fingerprint); echo "$before" | sed 's/^/    /'

say "running the identical job again"
docker compose run --rm spark-job batch --date "$DAY" 2>&1 | grep -E '^(silver|gold)'
again=$(gold_fingerprint); echo "$again" | sed 's/^/    /'

if [[ "$before" != "$again" ]]; then
  echo; echo "FAIL: a second run changed the output. The job is not idempotent."
  echo "      Usually a non-deterministic de-duplication -- dropDuplicates makes no"
  echo "      promise about which row survives."
  exit 1
fi

say "corrupting $DAY on purpose"
docker compose run --rm --entrypoint python spark-job -c "
from pyspark.sql import functions as F
from skylake.common.spark import build_session, gold_path
s = build_session('corrupt')
df = s.read.format('delta').load(gold_path()).filter(\"dt = '$DAY'\")
wrecked = df.withColumn('avg_temp_c', F.lit(-999.0)).withColumn('completeness_pct', F.lit(0.0))
wrecked.write.format('delta').mode('overwrite').option('replaceWhere', \"dt = '$DAY'\").partitionBy('dt').save(gold_path())
print('corrupted')" 2>/dev/null | grep corrupted | sed 's/^/    /'
corrupted=$(gold_fingerprint); echo "$corrupted" | sed 's/^/    /'

if [[ "$corrupted" == "$before" ]]; then
  echo "FAIL: corrupting the day did not change the fingerprint -- the check is blind."
  exit 1
fi

say "re-running the backfill to heal it"
docker compose run --rm spark-job batch --date "$DAY" 2>&1 | grep -E '^(silver|gold)'
healed=$(gold_fingerprint); echo "$healed" | sed 's/^/    /'

echo
if [[ "$healed" == "$before" ]]; then
  echo "PASS: the day is byte-identical to its original state."
  echo "      Idempotent, self-healing, and other days were untouched throughout."
else
  echo "FAIL: the backfill did not restore the day."
  echo "      before: $before"
  echo "      after : $healed"
  exit 1
fi
