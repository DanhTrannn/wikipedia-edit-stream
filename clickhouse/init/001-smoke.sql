CREATE DATABASE IF NOT EXISTS smoke;

CREATE TABLE IF NOT EXISTS smoke.events
(
    event_id String,
    event_time DateTime64(3, 'UTC')
)
ENGINE = MergeTree
ORDER BY (event_time, event_id);
