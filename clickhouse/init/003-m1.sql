CREATE TABLE IF NOT EXISTS smoke.wiki_events
(
    event_id String,
    event_time DateTime64(3, 'UTC'),
    wiki LowCardinality(String),
    namespace Int32,
    type LowCardinality(String)
)
ENGINE = ReplacingMergeTree
ORDER BY (wiki, event_time, event_id);

CREATE TABLE IF NOT EXISTS smoke.wiki_metrics_1m
(
    wiki LowCardinality(String),
    window_start DateTime64(3, 'UTC'),
    edit_count UInt64
)
ENGINE = ReplacingMergeTree
ORDER BY (wiki, window_start);

GRANT INSERT ON smoke.wiki_events TO flink_writer;
GRANT INSERT ON smoke.wiki_metrics_1m TO flink_writer;
