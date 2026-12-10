#!/usr/bin/env python3
"""PyFlink M1 pipeline for finalized Vietnamese Wikipedia edit minutes."""

import argparse
import base64
from datetime import datetime, timedelta, timezone
from http.client import IncompleteRead
import json
import os
import re
import time
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import Request, urlopen

from pyflink.common import Types
from pyflink.common.restart_strategy import RestartStrategies
from pyflink.common.time import Duration, Time
from pyflink.common.serialization import SimpleStringSchema
from pyflink.common.watermark_strategy import TimestampAssigner, WatermarkStrategy
from pyflink.datastream import StreamExecutionEnvironment
from pyflink.datastream.checkpointing_mode import CheckpointingMode
from pyflink.datastream.connectors.kafka import KafkaSource, KafkaOffsetsInitializer
from pyflink.datastream.data_stream import DataStreamSink
from pyflink.datastream.functions import (
    AggregateFunction,
    KeyedProcessFunction,
    MapFunction,
    ProcessFunction,
    ProcessWindowFunction,
)
from pyflink.datastream.output_tag import OutputTag
from pyflink.datastream.state import StateTtlConfig, ValueStateDescriptor
from pyflink.datastream.window import TumblingEventTimeWindows
from pyflink.java_gateway import get_gateway


FIELDS = {"event_id", "event_time", "wiki", "namespace", "type"}
TABLES = {"wiki_events", "wiki_metrics_1m"}
EVENT_ID = re.compile(r"[A-Za-z0-9_-]{1,128}\Z")
EVENT_TIME = re.compile(
    r"(\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2})(?:\.(\d+))?(Z|[+-](?:[01]\d|2[0-3]):[0-5]\d)",
    re.ASCII,
)
# Allow small clock differences within the 30-second watermark delay.
MAX_FUTURE_SKEW_MS = 5_000
INSERT_RETRY_DELAYS = (1, 2, 4, 4, 4, 4, 4)
RETRYABLE_HTTP_STATUS = {408, 429, 502, 503, 504}
LATE = OutputTag("late-events", Types.PICKLED_BYTE_ARRAY())


def reject_json_constant(value):
    raise ValueError("invalid JSON number")


def unique_object(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("duplicate JSON key")
        result[key] = value
    return result


def parse_event(raw):
    try:
        event = json.loads(raw, object_pairs_hook=unique_object, parse_constant=reject_json_constant)
        if not isinstance(event, dict) or set(event) != FIELDS:
            raise ValueError("unexpected event shape")
        event_id, event_time = event["event_id"], event["event_time"]
        wiki, namespace, event_type = event["wiki"], event["namespace"], event["type"]
        if not isinstance(event_id, str) or not EVENT_ID.fullmatch(event_id):
            raise ValueError("invalid event ID")
        if not isinstance(event_time, str):
            raise ValueError("invalid event time")
        timestamp = EVENT_TIME.fullmatch(event_time)
        if not timestamp:
            raise ValueError("invalid event time")
        seconds, fraction, offset = timestamp.groups()
        # Python 3.10 needs exactly three or six fractional digits.
        milliseconds = (fraction or "")[:3].ljust(3, "0")
        offset = "+00:00" if offset == "Z" else offset
        utc_time = datetime.fromisoformat(f"{seconds}.{milliseconds}{offset}").astimezone(timezone.utc)
        if not isinstance(wiki, str) or not wiki.strip():
            raise ValueError("invalid wiki")
        if isinstance(namespace, bool) or not isinstance(namespace, int):
            raise ValueError("invalid namespace")
        if not -(2**31) <= namespace < 2**31:
            raise ValueError("namespace is out of range")
        if not isinstance(event_type, str) or not event_type.strip():
            raise ValueError("invalid event type")
        event_ms = (utc_time - datetime(1970, 1, 1, tzinfo=timezone.utc)) // timedelta(milliseconds=1)
        return {
            "event_id": event_id,
            "event_time": utc_time.strftime("%Y-%m-%d %H:%M:%S.%f")[:-3],
            "event_time_ms": event_ms,
            "wiki": wiki,
            "namespace": namespace,
            "type": event_type,
        }
    except (TypeError, ValueError, OverflowError, RecursionError):
        return None


class ParseEvents(ProcessFunction):
    def open(self, runtime_context):
        self.invalid = runtime_context.get_metrics_group().counter("invalid_events")

    def process_element(self, raw, _context):
        event = parse_event(raw)
        if event is None:
            self.invalid.inc()
        else:
            yield event


class ScopeFilter(ProcessFunction):
    def open(self, runtime_context):
        metrics = runtime_context.get_metrics_group()
        self.filtered = metrics.counter("filtered_events")
        self.future = metrics.counter("future_events")

    def process_element(self, event, _context):
        if event["wiki"] != "viwiki" or event["namespace"] != 0 or event["type"] != "edit":
            self.filtered.inc()
        elif event["event_time_ms"] > time.time_ns() // 1_000_000 + MAX_FUTURE_SKEW_MS:
            self.future.inc()
        else:
            yield event


class Deduplicate(KeyedProcessFunction):
    def open(self, runtime_context):
        ttl = (
            StateTtlConfig.new_builder(Time.hours(24))
            .set_update_type(StateTtlConfig.UpdateType.OnCreateAndWrite)
            .set_state_visibility(StateTtlConfig.StateVisibility.NeverReturnExpired)
            .build()
        )
        descriptor = ValueStateDescriptor("seen-event-id", Types.BOOLEAN())
        descriptor.enable_time_to_live(ttl)
        self.seen = runtime_context.get_state(descriptor)
        self.duplicates = runtime_context.get_metrics_group().counter("duplicate_events")

    def process_element(self, event, _context):
        if self.seen.value():
            self.duplicates.inc()
        else:
            self.seen.update(True)
            yield event


class EventTimestampAssigner(TimestampAssigner):
    def extract_timestamp(self, event, _record_timestamp):
        return event["event_time_ms"]


class CountEdits(AggregateFunction):
    def create_accumulator(self):
        return 0

    def add(self, _event, count):
        return count + 1

    def get_result(self, count):
        return count

    def merge(self, left, right):
        return left + right


class AttachWindow(ProcessWindowFunction):
    def process(self, wiki, context, counts):
        yield {
            "wiki": wiki,
            "window_start": datetime.fromtimestamp(
                context.window().start // 1000, timezone.utc
            ).strftime("%Y-%m-%d %H:%M:%S.%f")[:-3],
            "edit_count": next(iter(counts)),
        }


class CountLate(ProcessFunction):
    def open(self, runtime_context):
        self.late = runtime_context.get_metrics_group().counter("late_events")

    def process_element(self, event, _context):
        self.late.inc()
        yield event


class WriteRows(MapFunction):
    def __init__(self, table, database="smoke"):
        if table not in TABLES:
            raise ValueError("unknown ClickHouse table")
        self.table = table
        self.database = database

    def open(self, runtime_context):
        base_url = os.environ["CLICKHOUSE_URL"].rstrip("/")
        user = os.environ["CLICKHOUSE_USER"]
        with open("/run/secrets/pyflink_clickhouse_password", encoding="utf-8") as password_file:
            password = password_file.read().strip()
        credentials = base64.b64encode(f"{user}:{password}".encode()).decode("ascii")
        self.headers = {"Authorization": f"Basic {credentials}", "Content-Type": "application/json"}
        self.url = f"{base_url}/?" + urlencode({
            "query": f"INSERT INTO {self.database}.{self.table} FORMAT JSONEachRow",
            "wait_end_of_query": 1,
        })
        self.retries = runtime_context.get_metrics_group().counter("clickhouse_retries")

    def map(self, value):
        row = {key: value[key] for key in FIELDS} if self.table == "wiki_events" else value
        payload = (json.dumps(row, separators=(",", ":"), ensure_ascii=False) + "\n").encode()
        request = Request(self.url, data=payload, headers=self.headers, method="POST")
        for delay in (*INSERT_RETRY_DELAYS, None):
            try:
                with urlopen(request, timeout=5) as response:
                    response.read()
                return value
            except HTTPError as error:
                code = error.headers.get("X-ClickHouse-Exception-Code", "")
                diagnostic = f"HTTP {error.code}"
                if code.isascii() and code.isdecimal():
                    diagnostic += f", ClickHouse code {code}"
                error.close()
                if error.code not in RETRYABLE_HTTP_STATUS:
                    raise RuntimeError(f"ClickHouse {self.table} insert rejected ({diagnostic})") from None
            except (URLError, ConnectionError, TimeoutError, IncompleteRead) as error:
                diagnostic = type(error).__name__
            if delay is None:
                raise RuntimeError(f"ClickHouse {self.table} insert retries exhausted ({diagnostic})")
            self.retries.inc()
            time.sleep(delay)


def add_discarding_sink(stream, name):
    jvm = get_gateway().jvm
    sink = jvm.org.apache.flink.streaming.api.functions.sink.DiscardingSink()
    return DataStreamSink(stream._j_data_stream.addSink(sink)).name(name).uid(name)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--topic", required=True)
    parser.add_argument("--checkpoint", action=argparse.BooleanOptionalAction, default=True)
    parser.add_argument("--replay-database")
    args = parser.parse_args()
    topic = args.topic
    replay = args.replay_database
    if replay is not None and not re.fullmatch(r"replay_[a-z0-9_]{1,48}", replay):
        parser.error("replay database must be named replay_<lowercase letters, digits, or underscores>")
    database = replay or "smoke"
    job_name = f"wikipedia-edit-stream-m1-{topic}" if replay is None else f"wikipedia-edit-replay:{database}:{topic}"
    source = (
        KafkaSource.builder()
        .set_bootstrap_servers(os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092"))
        .set_topics(topic)
        .set_group_id(job_name)
        .set_starting_offsets(KafkaOffsetsInitializer.earliest())
        .set_value_only_deserializer(SimpleStringSchema())
    )
    if replay is not None:
        source.set_bounded(KafkaOffsetsInitializer.latest())
    env = StreamExecutionEnvironment.get_execution_environment()
    if args.checkpoint and replay is None:
        env.enable_checkpointing(5000)
        checkpoint_config = env.get_checkpoint_config()
        checkpoint_config.set_checkpointing_mode(CheckpointingMode.EXACTLY_ONCE)
        checkpoint_config.set_checkpoint_storage_dir("file:///opt/flink/checkpoints")
        env.set_restart_strategy(RestartStrategies.fixed_delay_restart(3, 5000))
    source_uid = f"kafka-events:{topic}" if replay is None else f"kafka-events:{database}:{topic}"
    raw = env.from_source(source.build(), WatermarkStrategy.no_watermarks(), "kafka-events").uid(source_uid)
    parsed = raw.process(ParseEvents()).name("parse-events").uid("parse-events")
    matching = parsed.process(ScopeFilter()).name("scope-filter").uid("scope-filter")
    unique = matching.key_by(lambda event: event["event_id"], Types.STRING()).process(
        Deduplicate()
    ).name("deduplicate-events").uid("deduplicate-events")
    timed = unique.assign_timestamps_and_watermarks(
        WatermarkStrategy.for_bounded_out_of_orderness(Duration.of_seconds(30)).with_timestamp_assigner(
            EventTimestampAssigner()
        )
    ).uid("assign-event-time")

    detail_rows = timed.map(WriteRows("wiki_events", database), Types.PICKLED_BYTE_ARRAY())
    detail_rows.name("write-wiki-events").uid("write-wiki-events")
    add_discarding_sink(detail_rows, "clickhouse-wiki-events").set_parallelism(1)

    windows = (
        timed.key_by(lambda event: event["wiki"], Types.STRING())
        .window(TumblingEventTimeWindows.of(Time.minutes(1)))
        .allowed_lateness(0)
        .side_output_late_data(LATE)
    )
    metrics = windows.aggregate(CountEdits(), AttachWindow()).name("finalized-minute-kpi").uid("finalized-minute-kpi")
    metric_rows = metrics.map(WriteRows("wiki_metrics_1m", database), Types.PICKLED_BYTE_ARRAY())
    metric_rows.name("write-wiki-metrics").uid("write-wiki-metrics")
    add_discarding_sink(metric_rows, "clickhouse-wiki-metrics").set_parallelism(1)

    late_events = metrics.get_side_output(LATE).process(CountLate()).name("late-event-counter").uid("late-event-counter")
    add_discarding_sink(late_events, "discard-counted-late-events")
    env.execute(job_name)


if __name__ == "__main__":
    main()
