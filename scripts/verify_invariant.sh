#!/usr/bin/env bash
# Proves the project's central claim:
#
#     count(raw) == count(bronze) + count(dlq)
#
# Every message that entered the pipeline either became a bronze row or was quarantined
# with a reason. Nothing vanished.
#
# This runs against a CLEAN SLATE on purpose -- topics recreated, data/ wiped, a fixed
# number of records produced, then one draining pass of the streaming job. The invariant
# is an equality, and an equality cannot be checked against a moving target: with the
# producer running, "how many messages are in the topic?" has a different answer every
# time you ask. Determinism here is not tidiness, it is what makes the check mean
# anything.
#
# Usage: make invariant
set -euo pipefail

cd "$(dirname "$0")/.."

RECORDS_PER_SEC=50
DURATION_SEC=20

say() { printf '\n==> %s\n' "$1"; }

kafka_exec() { docker compose exec -T kafka "$@"; }

recreate_topic() {
  local name=$1 partitions=$2
  kafka_exec /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 \
    --delete --topic "$name" >/dev/null 2>&1 || true
  sleep 2
  kafka_exec /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 \
    --create --topic "$name" --partitions "$partitions" --replication-factor 1 >/dev/null
}

say "rebuilding the image"
# Non-negotiable, and the reason is a real failure this script already had: the first
# run of it silently exercised an image built before classify_rejects existed. It
# reported 975 bronze rows and 0 DLQ records -- a plausible-looking FAIL that had
# nothing to do with the code on disk. A verification script that can test a stale
# build is worse than no script, because it produces confident wrong answers.
docker compose build spark-job >/dev/null
echo "    skylake-app rebuilt from the current source"

say "clean slate"
docker compose stop producer spark-job >/dev/null 2>&1 || true
docker compose up -d kafka >/dev/null
# Deleted from INSIDE a container, not from the host.
#
# The app container runs as root, so every file it writes into the ./data bind mount is
# owned by root. A plain `rm -rf data/...` on the host fails with Permission denied on
# most of the tree. Doing it in a container means the deleting user is the same one that
# created the files. (The alternative -- running the container as the host UID -- is
# tidier but pulls in HOME and site-packages ownership problems.)
#
# The streaming checkpoints must go too: they record which offsets were already
# consumed, and the topics below are about to be recreated with offsets back at zero.
docker compose run --rm --entrypoint sh spark-job \
  -c 'rm -rf /app/data/bronze /app/data/_checkpoints' >/dev/null
recreate_topic weather.obs.raw 6
recreate_topic weather.obs.dlq 3
echo "    topics recreated, data/ and checkpoints removed"

say "producing a fixed, known quantity"
docker compose run --rm producer \
  produce --rate "$RECORDS_PER_SEC" --duration "$DURATION_SEC" --chaos \
  | tee /tmp/skylake-produce.log | grep -E 'records produced|delivered|fault|clean'

say "draining the topic once (trigger=availableNow, so the job stops on its own)"
docker compose run --rm spark-job stream-bronze --trigger availableNow >/dev/null 2>&1
echo "    done"

say "counting"
docker compose run --rm --entrypoint python spark-job -c "
from pyspark.sql.functions import col, count, from_json, get_json_object
from skylake.common.config import KafkaConfig
from skylake.common.spark import build_session, bronze_path

k = KafkaConfig.from_env()
s = build_session('verify-invariant')

def topic(name):
    return (s.read.format('kafka')
            .option('kafka.bootstrap.servers', k.bootstrap_servers)
            .option('subscribe', name)
            .option('startingOffsets', 'earliest')
            .option('endingOffsets', 'latest')   # pin the upper bound: no moving target
            .load())

raw = topic(k.topic_raw).count()
dlq_df = topic(k.topic_dlq).select(
    get_json_object(col('value').cast('string'), '\$.reason').alias('reason')
)
dlq = dlq_df.count()
bronze = s.read.format('delta').load(bronze_path()).count()

print(f'RAW={raw} BRONZE={bronze} DLQ={dlq}')
for r in dlq_df.groupBy('reason').agg(count('*').alias('n')).orderBy('reason').collect():
    print(f'REASON {r.reason}={r.n}')
" 2>/dev/null | grep -E '^(RAW|REASON)' | tee /tmp/skylake-counts.txt

counts=$(grep '^RAW' /tmp/skylake-counts.txt)
raw=$(echo "$counts"    | sed -E 's/.*RAW=([0-9]+).*/\1/')
bronze=$(echo "$counts" | sed -E 's/.*BRONZE=([0-9]+).*/\1/')
dlq=$(echo "$counts"    | sed -E 's/.*DLQ=([0-9]+).*/\1/')

echo
echo "    raw     = $raw"
echo "    bronze  = $bronze"
echo "    dlq     = $dlq"
echo "    ------------------"
echo "    b + d   = $((bronze + dlq))"
echo

if [[ "$raw" -eq $((bronze + dlq)) ]]; then
  echo "PASS: every one of the $raw messages is accounted for."
  echo "      $bronze stored, $dlq quarantined with a reason, 0 lost."
else
  echo "FAIL: $raw in, $((bronze + dlq)) out -- $((raw - bronze - dlq)) messages unaccounted for."
  echo "      A positive gap means rows are being dropped; a negative one means"
  echo "      something is written twice. Check that classify_rejects filters nothing"
  echo "      and that the two sinks partition on 'reject_reason is null'."
  exit 1
fi
