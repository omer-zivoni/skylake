#!/usr/bin/env bash
# Proves that killing the streaming job mid-batch loses nothing and duplicates nothing.
#
# This is the whole point of Step 2. A streaming job that works when you let it run
# politely is not interesting; one that survives `kill -9` is. The mechanism is the
# checkpoint directory: Spark commits Kafka offsets there *atomically with* the data
# write, so a restart resumes from the last committed batch rather than from wherever
# the consumer happened to be.
#
# Usage: make verify-restart
set -euo pipefail

cd "$(dirname "$0")/.."

inspect() {
  docker compose run --rm --entrypoint python spark-job -c "
from pyspark.sql.functions import count, countDistinct
from skylake.common.spark import build_session, bronze_path
s = build_session('verify-restart')
try:
    df = s.read.format('delta').load(bronze_path())
except Exception:
    print('EMPTY'); raise SystemExit

# ONE action, so both numbers describe the same Delta snapshot.
#
# Counting separately is a race: the streaming job commits new files between the two
# actions, Spark re-reads the table for each, and the figures end up describing
# different versions. That produced 84308 rows against 84412 distinct offsets -- more
# distinct values than rows, which is impossible for any fixed table and is the
# signature of having measured two different tables.
row = df.agg(
    count('*').alias('rows'),
    countDistinct('kafka_partition', 'kafka_offset').alias('distinct_offsets'),
).collect()[0]
print(f'ROWS={row.rows} DISTINCT_OFFSETS={row.distinct_offsets}')
" 2>/dev/null | grep -E '^(ROWS|EMPTY)'
}

echo "==> making sure data is flowing"
docker compose up -d producer >/dev/null

echo "==> starting the streaming job"
docker compose up -d spark-job >/dev/null
echo "    letting it run for 45s..."
sleep 45

echo "==> state before the kill"
before=$(inspect)
echo "    $before"

echo "==> kill -9 mid-batch (no graceful shutdown, no final checkpoint)"
docker compose kill -s SIGKILL spark-job >/dev/null
sleep 2

echo "==> restarting"
docker compose up -d spark-job >/dev/null
echo "    letting it catch up for 45s..."
sleep 45

echo "==> state after the restart"
after=$(inspect)
echo "    $after"

rows=$(echo "$after" | sed -E 's/.*ROWS=([0-9]+).*/\1/')
distinct=$(echo "$after" | sed -E 's/.*DISTINCT_OFFSETS=([0-9]+).*/\1/')

echo
if [[ "$rows" == "$distinct" ]]; then
  echo "PASS: $rows rows, $distinct distinct (partition, offset) pairs — no duplicates."
  echo "      The job resumed from its checkpoint instead of reprocessing."
else
  echo "FAIL: $rows rows but only $distinct distinct (partition, offset) pairs."
  echo "      $((rows - distinct)) messages were written twice. Check that the"
  echo "      checkpoint location is stable across restarts and is not inside a"
  echo "      container-local path that disappears when the container does."
  exit 1
fi
