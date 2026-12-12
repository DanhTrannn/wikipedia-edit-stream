#!/usr/bin/env python3
import argparse
import os
import re

from pyflink.common import Configuration, Types
from pyflink.common.serialization import SimpleStringSchema
from pyflink.common.time import Duration, Time
from pyflink.common.watermark_strategy import WatermarkStrategy
from pyflink.datastream import StreamExecutionEnvironment
from pyflink.datastream.checkpointing_mode import CheckpointingMode
from pyflink.datastream.connectors.kafka import KafkaOffsetsInitializer, KafkaSource
from pyflink.datastream.window import TumblingEventTimeWindows

from operators import (
    LATE,
    MIN_WATERMARK,
    AttachWindow,
    CountEdits,
    CountLate,
    Deduplicate,
    EventTimestampAssigner,
    ParseEvents,
    ProtectFinalizedMinutes,
    ScopeFilter,
)
from sink import OUTPUT_TOPICS, WriteRows, add_discarding_sink, add_kafka_output

WATERMARK_DELAY_SECONDS = 30


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--topic", required=True)
    parser.add_argument("--checkpoint", action=argparse.BooleanOptionalAction, default=True)
    parser.add_argument(
        "--future-skew-seconds", type=int, default=os.environ.get("FUTURE_EVENT_SKEW_SECONDS", "15")
    )
    parser.add_argument("--replay-database")
    parser.add_argument("--kafka-output", action="store_true")
    parser.add_argument("--finalized-through", type=int, default=MIN_WATERMARK)
    args = parser.parse_args()
    if not 0 <= args.future_skew_seconds <= WATERMARK_DELAY_SECONDS:
        parser.error(f"--future-skew-seconds must be between 0 and {WATERMARK_DELAY_SECONDS}")
    topic = args.topic
    replay = args.replay_database
    if args.kafka_output and (replay is not None or not args.checkpoint):
        parser.error("--kafka-output requires a checkpointed streaming job")
    if args.kafka_output and topic in OUTPUT_TOPICS.values():
        parser.error("--kafka-output requires a separate input topic")
    if replay is not None and not re.fullmatch(r"replay_[a-z0-9_]{1,48}", replay):
        parser.error(
            "replay database must be named replay_<lowercase letters, digits, or underscores>"
        )
    database = replay or "wiki"
    job_name = f"wikipedia-edit-stream-{topic}"
    group_id = f"wikipedia-edit-stream-m1-{topic}"
    if replay is not None:
        job_name = group_id = f"wikipedia-edit-replay:{database}:{topic}"
    bootstrap = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
    source = (
        KafkaSource.builder()
        .set_bootstrap_servers(bootstrap)
        .set_topics(topic)
        .set_group_id(group_id)
        .set_starting_offsets(KafkaOffsetsInitializer.earliest())
        .set_value_only_deserializer(SimpleStringSchema())
    )
    if replay is not None:
        source.set_bounded(KafkaOffsetsInitializer.latest())
    env = StreamExecutionEnvironment.get_execution_environment()
    if args.checkpoint and replay is None:
        config = Configuration()
        config.set_string("restart-strategy.type", "exponential-delay")
        config.set_string("restart-strategy.exponential-delay.initial-backoff", "5 s")
        config.set_string("restart-strategy.exponential-delay.max-backoff", "1 min")
        config.set_string("restart-strategy.exponential-delay.reset-backoff-threshold", "10 min")
        config.set_integer("restart-strategy.exponential-delay.attempts-before-reset-backoff", 8)
        env.configure(config)
        env.enable_checkpointing(5000)
        checkpoint_config = env.get_checkpoint_config()
        checkpoint_config.set_checkpointing_mode(CheckpointingMode.EXACTLY_ONCE)
        checkpoint_config.set_checkpoint_storage_dir("file:///opt/flink/checkpoints")
    source_uid = f"kafka-events:{topic}" if replay is None else f"kafka-events:{database}:{topic}"
    raw = env.from_source(source.build(), WatermarkStrategy.no_watermarks(), "kafka-events").uid(
        source_uid
    )
    parsed = raw.process(ParseEvents()).name("parse-events").uid("parse-events")
    matching = (
        parsed.process(ScopeFilter(args.future_skew_seconds))
        .name("scope-filter")
        .uid("scope-filter")
    )
    unique = (
        matching.key_by(lambda event: event["event_id"], Types.STRING())
        .process(Deduplicate())
        .name("deduplicate-events")
        .uid("deduplicate-events")
    )
    timed = unique.assign_timestamps_and_watermarks(
        WatermarkStrategy.for_bounded_out_of_orderness(Duration.of_seconds(WATERMARK_DELAY_SECONDS))
        .with_idleness(Duration.of_minutes(1))
        .with_timestamp_assigner(EventTimestampAssigner())
    ).uid("assign-event-time")

    on_time = timed
    if replay is None:
        on_time = (
            timed.key_by(lambda event: event["wiki"], Types.STRING())
            .process(ProtectFinalizedMinutes(args.finalized_through))
            .name("protect-finalized-minutes")
            .uid("protect-finalized-minutes")
        )
    windows = (
        on_time.key_by(lambda event: event["wiki"], Types.STRING())
        .window(TumblingEventTimeWindows.of(Time.minutes(1)))
        .allowed_lateness(0)
        .side_output_late_data(LATE)
    )
    metrics = (
        windows.aggregate(CountEdits(), AttachWindow())
        .name("finalized-minute-kpi")
        .uid("finalized-minute-kpi")
    )
    if args.kafka_output:
        add_kafka_output(timed, "wiki_events", bootstrap, topic)
        add_kafka_output(metrics, "wiki_metrics_1m", bootstrap, topic)
    else:
        detail_rows = timed.map(WriteRows("wiki_events", database), Types.PICKLED_BYTE_ARRAY())
        detail_rows.name("write-wiki-events").uid("write-wiki-events")
        add_discarding_sink(detail_rows, "clickhouse-wiki-events").set_parallelism(1)
        metric_rows = metrics.map(
            WriteRows("wiki_metrics_1m", database), Types.PICKLED_BYTE_ARRAY()
        )
        metric_rows.name("write-wiki-metrics").uid("write-wiki-metrics")
        add_discarding_sink(metric_rows, "clickhouse-wiki-metrics").set_parallelism(1)

    late_events = (
        metrics.get_side_output(LATE)
        .process(CountLate())
        .name("late-event-counter")
        .uid("late-event-counter")
    )
    add_discarding_sink(late_events, "discard-counted-late-events")
    env.execute(job_name)


if __name__ == "__main__":
    main()
