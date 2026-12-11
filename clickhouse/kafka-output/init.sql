CREATE DATABASE IF NOT EXISTS wiki_kafka;

CREATE TABLE IF NOT EXISTS wiki_kafka.wiki_events AS smoke.wiki_events;
CREATE TABLE IF NOT EXISTS wiki_kafka.wiki_metrics_1m AS smoke.wiki_metrics_1m;

CREATE TABLE IF NOT EXISTS wiki_kafka.kafka_events AS wiki_kafka.wiki_events
ENGINE = Kafka
SETTINGS
    kafka_broker_list = 'kafka:9092',
    kafka_topic_list = 'wiki-output-events',
    kafka_group_name = 'wiki-clickhouse-events',
    kafka_format = 'JSONEachRow',
    kafka_flush_interval_ms = 1000;

CREATE TABLE IF NOT EXISTS wiki_kafka.kafka_minutes AS wiki_kafka.wiki_metrics_1m
ENGINE = Kafka
SETTINGS
    kafka_broker_list = 'kafka:9092',
    kafka_topic_list = 'wiki-output-minutes',
    kafka_group_name = 'wiki-clickhouse-minutes',
    kafka_format = 'JSONEachRow',
    kafka_flush_interval_ms = 1000;

CREATE MATERIALIZED VIEW IF NOT EXISTS wiki_kafka.consume_events TO wiki_kafka.wiki_events AS
SELECT event_id, event_time, wiki, namespace, type FROM wiki_kafka.kafka_events;

CREATE MATERIALIZED VIEW IF NOT EXISTS wiki_kafka.consume_minutes TO wiki_kafka.wiki_metrics_1m AS
SELECT wiki, window_start, edit_count FROM wiki_kafka.kafka_minutes;

GRANT SELECT ON wiki_kafka.wiki_events TO smoke_admin;
GRANT SELECT ON wiki_kafka.wiki_metrics_1m TO smoke_admin;
