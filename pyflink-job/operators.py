from datetime import datetime, timezone

from pyflink.common import Types
from pyflink.common.time import Time
from pyflink.common.watermark_strategy import TimestampAssigner
from pyflink.datastream.functions import (
    AggregateFunction,
    KeyedProcessFunction,
    ProcessFunction,
    ProcessWindowFunction,
)
from pyflink.datastream.output_tag import OutputTag
from pyflink.datastream.state import StateTtlConfig, ValueStateDescriptor

from schema import is_future_event, parse_event

LATE = OutputTag("late-events", Types.PICKLED_BYTE_ARRAY())
MINUTE_MS = 60_000
MIN_WATERMARK = -(2**63)


class ParseEvents(ProcessFunction):
    def open(self, runtime_context):
        self.invalid = runtime_context.get_metrics_group().counter("invalid_events")

    def process_element(self, raw, context):
        event = parse_event(raw)
        kafka_timestamp_ms = context.timestamp()
        if event is None or kafka_timestamp_ms is None or kafka_timestamp_ms < 0:
            self.invalid.inc()
        else:
            event["kafka_timestamp_ms"] = kafka_timestamp_ms
            yield event


class ScopeFilter(ProcessFunction):
    def __init__(self, future_skew_seconds):
        self.future_skew_ms = future_skew_seconds * 1000

    def open(self, runtime_context):
        metrics = runtime_context.get_metrics_group()
        self.filtered = metrics.counter("filtered_events")
        self.future = metrics.counter("future_events")

    def process_element(self, event, _context):
        if event["wiki"] != "viwiki" or event["namespace"] != 0 or event["type"] != "edit":
            self.filtered.inc()
        elif is_future_event(
            event["event_time_ms"], event["kafka_timestamp_ms"], self.future_skew_ms
        ):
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


class ProtectFinalizedMinutes(KeyedProcessFunction):
    def __init__(self, finalized_through):
        self.finalized_through = finalized_through

    def open(self, runtime_context):
        self.closed = runtime_context.get_state(
            ValueStateDescriptor("finalized-through", Types.LONG())
        )
        self.late = runtime_context.get_metrics_group().counter("late_events")

    def closed_through(self, timers):
        saved = self.closed.value()
        return max(
            self.finalized_through,
            MIN_WATERMARK if saved is None else saved,
            timers.current_watermark(),
        )

    def process_element(self, event, context):
        end = (event["event_time_ms"] // MINUTE_MS + 1) * MINUTE_MS - 1
        timers = context.timer_service()
        if end <= self.closed_through(timers):
            self.late.inc()
        else:
            timers.register_event_time_timer(end)
            yield event

    def on_timer(self, timestamp, context):
        self.closed.update(max(timestamp, self.closed_through(context.timer_service())))
        return ()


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
