#!/bin/sh
set -eu

for table in wiki_events wiki_metrics_1m; do
    clickhouse-client --user wiki_admin --query "SELECT * FROM wiki.${table} LIMIT 0" >/dev/null
done

CLICKHOUSE_PASSWORD="$FLINK_WRITER_PASSWORD" clickhouse-client \
    --host clickhouse --user flink_writer --multiquery --query "
    INSERT INTO wiki.wiki_events (event_id, event_time, wiki, namespace, type)
        SELECT '', toDateTime64(0, 3, 'UTC'), '', toInt32(0), '' WHERE 0;
    INSERT INTO wiki.wiki_metrics_1m (wiki, window_start, edit_count)
        SELECT '', toDateTime64(0, 3, 'UTC'), toUInt64(0) WHERE 0;"
