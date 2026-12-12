from datetime import datetime, timedelta, timezone
import json
import re

FIELDS = {"event_id", "event_time", "wiki", "namespace", "type"}
CLICKHOUSE_DATETIME64_YEARS = range(1900, 2300)
EVENT_ID = re.compile(r"[A-Za-z0-9_-]{1,128}\Z")
EVENT_TIME = re.compile(
    r"(\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2})(?:\.(\d+))?(Z|[+-](?:[01]\d|2[0-3]):[0-5]\d)",
    re.ASCII,
)


def is_future_event(event_time_ms: int, kafka_timestamp_ms: int, allowed_skew_ms: int) -> bool:
    return event_time_ms > kafka_timestamp_ms + allowed_skew_ms


def reject_json_constant(_value: str) -> None:
    raise ValueError("invalid JSON number")


def unique_object(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("duplicate JSON key")
        result[key] = value
    return result


def parse_event(raw: str | bytes) -> dict[str, str | int] | None:
    try:
        event = json.loads(
            raw, object_pairs_hook=unique_object, parse_constant=reject_json_constant
        )
        if not isinstance(event, dict) or set(event) != FIELDS:
            return None
        event_id, event_time = event["event_id"], event["event_time"]
        wiki, namespace, event_type = event["wiki"], event["namespace"], event["type"]
        if not isinstance(event_id, str) or not EVENT_ID.fullmatch(event_id):
            return None
        if not isinstance(wiki, str) or not wiki.strip():
            return None
        if type(namespace) is not int or not -(2**31) <= namespace < 2**31:
            return None
        if not isinstance(event_type, str) or not event_type.strip():
            return None
        if not isinstance(event_time, str):
            return None
        timestamp = EVENT_TIME.fullmatch(event_time)
        if not timestamp:
            return None
        seconds, fraction, offset = timestamp.groups()
        milliseconds = (fraction or "")[:3].ljust(3, "0")
        offset = "+00:00" if offset == "Z" else offset
        utc_time = datetime.fromisoformat(f"{seconds}.{milliseconds}{offset}").astimezone(
            timezone.utc
        )
        if utc_time.year not in CLICKHOUSE_DATETIME64_YEARS:
            return None
        event_ms = (utc_time - datetime(1970, 1, 1, tzinfo=timezone.utc)) // timedelta(
            milliseconds=1
        )
        return {
            **event,
            "event_time": utc_time.strftime("%Y-%m-%d %H:%M:%S.%f")[:-3],
            "event_time_ms": event_ms,
        }
    except (TypeError, ValueError, OverflowError, RecursionError):
        return None
