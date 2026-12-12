#!/bin/sh
set -eu

fail() {
  printf '%s\n' "$1" >&2
  exit 2
}

topic=
savepoint=
replay_db=
checkpoint=--checkpoint
kafka_output=

while [ "$#" -gt 0 ]; do
  case "$1" in
    --topic|--savepoint|--replay-db)
      case "${2:-}" in ''|-*) fail "$1 requires a value" ;; esac
      case "$1" in
        --topic) topic=$2 ;;
        --savepoint) savepoint=$2 ;;
        --replay-db) replay_db=$2 ;;
      esac
      shift 2
      ;;
    --no-checkpoint) checkpoint=--no-checkpoint; shift ;;
    --kafka-output) kafka_output=--kafka-output; shift ;;
    -h|--help)
      printf '%s\n' 'Usage: ./scripts/submit.sh --topic NAME [--no-checkpoint] [--savepoint PATH | --replay-db DATABASE] [--kafka-output]'
      exit 0
      ;;
    *) fail "Unknown option: $1 (see --help)" ;;
  esac
done

case "$topic" in
  ''|.|..|*[!a-zA-Z0-9._-]*) fail '--topic must be a valid non-empty Kafka topic name' ;;
esac
[ "${#topic}" -le 249 ] || fail '--topic exceeds Kafka’s 249-character limit'
[ -z "$replay_db" ] || [ -z "$savepoint" ] || fail 'A replay cannot restore a savepoint'
if [ -n "$kafka_output" ]; then
  [ -z "$replay_db" ] && [ "$checkpoint" = --checkpoint ] ||
    fail '--kafka-output requires a checkpointed streaming job'
  case "$topic" in
    wiki-output-events|wiki-output-minutes) fail 'Use a separate input topic for --kafka-output' ;;
  esac
fi

cd "$(dirname "$0")/.."
exec </dev/null
for service in kafka jobmanager taskmanager clickhouse; do
  container=$(docker compose ps --status running -q "$service")
  [ -n "$container" ] || fail "Stack is not ready ($service). Run make up first."
done
exec 9>"${TMPDIR:-/tmp}/wiki-flink-submit-$container.lock"
flock -n 9 || fail 'Another Flink submission is in progress for this stack'

jobs=$(docker compose exec -T jobmanager curl -fsS http://127.0.0.1:8081/jobs/overview)
active=$(printf '%s' "$jobs" | python3 -c '
import json
import sys

terminal = {"FINISHED", "FAILED", "CANCELED", "SUSPENDED"}
print(sum(job["state"] not in terminal for job in json.load(sys.stdin)["jobs"]))
')
[ "$active" = 0 ] || fail 'Stop the active Flink job with a savepoint before submitting another'

kafka_topics() {
  docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 "$@"
}

clickhouse_query() {
  docker compose exec -T clickhouse clickhouse-client --query "$1"
}

job_dir=/opt/flink/local-job
python_files="$job_dir/schema.py,$job_dir/operators.py,$job_dir/sink.py,$job_dir/http_insert.py"
if [ -n "$replay_db" ]; then
  kafka_topics --describe --topic "$topic"
  python3 clickhouse/replay.py prepare "$replay_db" --topic "$topic"
  exec docker compose exec -T jobmanager flink run -d -py "$job_dir/wiki_edits.py" \
    -pyfs "$python_files" --topic "$topic" --replay-database "$replay_db"
fi

database=wiki
if [ -n "$kafka_output" ]; then database=wiki_kafka; fi
if [ -z "$savepoint" ]; then
  for table in wiki_events wiki_metrics_1m; do
    exists=$(clickhouse_query "EXISTS TABLE $database.$table")
    if [ "$exists" = 1 ]; then
      first_row=$(clickhouse_query "SELECT 1 FROM $database.$table LIMIT 1")
      [ -z "$first_row" ] ||
        fail "Live destination $database already has data. Restore a savepoint or submit an isolated replay."
    fi
  done
fi
if [ -n "$kafka_output" ]; then
  for target in wiki-output-events wiki-output-minutes; do
    kafka_topics --create --if-not-exists --topic "$target" --partitions 1 --replication-factor 1
  done
  docker compose exec -T clickhouse sh -ec '
    test -r /opt/wiki/kafka-output.sql || { echo "Refresh the stack with make up first." >&2; exit 2; }
    clickhouse-client --multiquery < /opt/wiki/kafka-output.sql
  '
else
  clickhouse_query 'GRANT SELECT(wiki, window_start) ON wiki.wiki_metrics_1m TO flink_writer'
fi
kafka_topics --create --if-not-exists --topic "$topic" --partitions 1 --replication-factor 1

set --
if [ -n "$kafka_output" ]; then set -- "$kafka_output"; fi
if [ -n "$savepoint" ]; then
  finalized_through=$(clickhouse_query \
    "SELECT toUnixTimestamp64Milli(max(window_start)) + 59999 FROM $database.wiki_metrics_1m HAVING count() > 0")
  if [ -n "$finalized_through" ]; then set -- "$@" --finalized-through "$finalized_through"; fi
fi
set -- -py "$job_dir/wiki_edits.py" -pyfs "$python_files" --topic "$topic" "$checkpoint" "$@"
if [ -n "$savepoint" ]; then set -- -s "$savepoint" "$@"; fi
exec docker compose exec -T jobmanager flink run -d "$@"
