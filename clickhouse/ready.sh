#!/bin/sh
set -eu

for table in wiki_events wiki_metrics_1m; do
    clickhouse-client --user smoke_admin --query "SELECT * FROM smoke.${table} LIMIT 0" >/dev/null
done

# The temporary init server listens on loopback only.
CLICKHOUSE_PASSWORD="$FLINK_WRITER_PASSWORD" clickhouse-client \
    --host clickhouse --user flink_writer --multiquery --query "
    INSERT INTO smoke.wiki_events (event_id, event_time, wiki, namespace, type)
        SELECT '', toDateTime64(0, 3, 'UTC'), '', toInt32(0), '' WHERE 0;
    INSERT INTO smoke.wiki_metrics_1m (wiki, window_start, edit_count)
        SELECT '', toDateTime64(0, 3, 'UTC'), toUInt64(0) WHERE 0;"
