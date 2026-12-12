import json

import pytest
from schema import is_future_event, parse_event


def raw(**fields):
    event = {
        "event_id": "A",
        "event_time": "2020-01-02T10:00:05Z",
        "wiki": "viwiki",
        "namespace": 0,
        "type": "edit",
    }
    return json.dumps(event | fields)


@pytest.mark.parametrize(
    ("timestamp", "milliseconds"),
    [
        ("2020-01-02T10:00:05.5Z", 500),
        ("2020-01-02T17:00:05+07:00", 0),
        ("2020-01-02T17:00:05.05+07:00", 50),
        ("2020-01-02T10:00:05.123456789Z", 123),
    ],
)
def test_normalizes_utc_at_millisecond_precision(timestamp, milliseconds):
    event = parse_event(raw(event_time=timestamp))
    assert event["event_time"] == f"2020-01-02 10:00:05.{milliseconds:03}"
    assert event["event_time_ms"] == 1577959205000 + milliseconds


@pytest.mark.parametrize(
    ("timestamp", "utc_time"),
    [
        ("1899-12-31T17:00:00-07:00", "1900-01-01 00:00:00.000"),
        ("2300-01-01T06:59:59.999+07:00", "2299-12-31 23:59:59.999"),
    ],
)
def test_accepts_clickhouse_range_boundaries_after_utc_conversion(timestamp, utc_time):
    assert parse_event(raw(event_time=timestamp))["event_time"] == utc_time


@pytest.mark.parametrize(
    "payload",
    [
        "[",
        "[]",
        raw(event_time="2020-02-30T10:00:05Z"),
        raw(event_time="2020-01-02T10:00:05.5"),
        raw(event_time="2020-01-02T10:00:05+07:60"),
        raw(event_time="1800-01-01T00:00:00Z"),
        raw(event_time="1900-01-01T00:59:59.999+01:00"),
        raw(event_time="2299-12-31T23:00:00-01:00"),
        raw(namespace=True),
        raw(namespace=2**31),
        raw(event_id=""),
        raw(event_id="invalid id"),
        raw(wiki=" "),
        raw(extra="disallowed"),
        raw().replace('"event_id": "A", ', ""),
        raw().replace('"event_id": "A"', '"event_id": "A", "event_id": "B"'),
        raw().replace('"namespace": 0', '"namespace": NaN'),
    ],
)
def test_rejects_outside_data_contract(payload):
    assert parse_event(payload) is None


@pytest.mark.parametrize("allowed_skew_ms", [0, 5_000, 15_000, 30_000])
def test_future_skew_uses_the_kafka_timestamp_and_includes_the_boundary(allowed_skew_ms):
    kafka_timestamp_ms = 1577959205000
    assert not is_future_event(kafka_timestamp_ms - 1, kafka_timestamp_ms, allowed_skew_ms)
    boundary = kafka_timestamp_ms + allowed_skew_ms
    assert not is_future_event(boundary, kafka_timestamp_ms, allowed_skew_ms)
    assert is_future_event(boundary + 1, kafka_timestamp_ms, allowed_skew_ms)
