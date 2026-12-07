#!/bin/sh
set -eu

password=${FLINK_WRITER_PASSWORD:?FLINK_WRITER_PASSWORD must be set}
case "$password" in
  *[!0-9a-f]*|'')
    echo "FLINK_WRITER_PASSWORD must contain exactly 64 lowercase hexadecimal characters" >&2
    exit 1
    ;;
esac
if [ "${#password}" -ne 64 ]; then
  echo "FLINK_WRITER_PASSWORD must contain exactly 64 lowercase hexadecimal characters" >&2
  exit 1
fi

password_hash=$(printf '%s' "$password" | sha256sum | cut -d ' ' -f 1)
if ! clickhouse-client --multiquery --query="$(cat <<SQL
CREATE TABLE IF NOT EXISTS smoke.flink_events
(
    event_id String,
    event_time DateTime64(3, 'UTC')
)
ENGINE = ReplacingMergeTree
ORDER BY event_id;
CREATE USER IF NOT EXISTS smoke_admin HOST LOCAL;
GRANT ALL ON smoke.* TO smoke_admin;
GRANT SYSTEM MERGES ON *.* TO smoke_admin;
CREATE USER IF NOT EXISTS flink_writer IDENTIFIED WITH sha256_hash BY '$password_hash';
GRANT INSERT ON smoke.flink_events TO flink_writer;
SQL
)" >/dev/null 2>&1; then
  echo "ClickHouse init failed; client error output suppressed" >&2
  exit 1
fi
