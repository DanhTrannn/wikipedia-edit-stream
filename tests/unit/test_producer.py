import argparse
from contextlib import nullcontext
from http.client import IncompleteRead
import json
import logging
import sys
import threading
from types import SimpleNamespace
from urllib.error import HTTPError

import pytest

from producer import producer
from schema import parse_event


def edit(**overrides):
    return {
        "wiki": "viwiki",
        "namespace": 0,
        "type": "edit",
        "meta": {"id": "A"},
        "timestamp": 1577959205,
    } | overrides


def test_normalize_event_only_keeps_approved_fields():
    assert producer.normalize_event(edit(user="example", comment="example")) == {
        "event_id": "A",
        "wiki": "viwiki",
        "namespace": 0,
        "type": "edit",
        "event_time": "2020-01-02T10:00:05Z",
    }


@pytest.mark.parametrize(
    "raw",
    [
        [],
        edit(wiki="enwiki"),
        edit(namespace=False),
        edit(namespace=1),
        edit(type="new"),
        edit(meta={"id": "has space"}),
        edit(meta={"id": "canary", "domain": "canary"}),
        edit(meta={}),
        edit(timestamp=True),
        edit(timestamp=-1),
        edit(timestamp=10_413_792_000),
        edit(timestamp=10**25),
    ],
)
def test_normalize_skips_out_of_scope_or_invalid_records(raw):
    assert producer.normalize_event(raw) is None


@pytest.mark.parametrize("timestamp", [0, 1_577_959_205, 10_413_791_999])
def test_normalized_producer_edit_satisfies_flink_schema(timestamp):
    record = producer.normalize_event(edit(timestamp=timestamp))
    assert record is not None and parse_event(json.dumps(record)) is not None


def test_duplicate_json_key_is_rejected_before_sending(monkeypatch):
    def fail(*_args):
        pytest.fail("Producer sent an edit with an ambiguous identity")

    monkeypatch.setattr(producer, "publish_with_ack", fail)
    args = argparse.Namespace(topic="topic", ack_timeout=1)
    payload = json.dumps(edit()).replace('"id": "A"', '"id": "A", "id": "B"')
    assert producer.handle_frame(object(), args, None, "cursor", payload, lambda x: x) == (
        0,
        "invalid_json",
    )


def test_sse_frames_join_data_and_keep_cursor_separate():
    frame = [b": ping\r\n", b"id: cursor-1\r\n", b'data: {"part":\r\n', b"data: 1}\r\n", b"\r\n"]
    assert list(producer.iter_sse_frames(frame)) == [("cursor-1", '{"part":\n1}')]


def test_sse_frames_discard_unterminated_frame():
    assert list(producer.iter_sse_frames(["id: cursor\n", "data: partial"])) == []


def test_cursor_coalesces_saves_and_flushes_at_shutdown(tmp_path, monkeypatch):
    now = 100
    monkeypatch.setattr(producer.time, "monotonic", lambda: now)
    path = tmp_path / "cursor.json"
    cursor = producer.Cursor(path, "stream", "topic")
    for index in range(20):
        cursor.latest = f"cursor-{index}"
        cursor.flush()
    assert not path.exists()
    now += 5
    cursor.flush()
    assert producer.load_cursor(path, "stream", "topic") == "cursor-19"
    cursor.latest = "end"
    cursor.flush(force=True)
    assert producer.load_cursor(path, "stream", "topic") == "end"


@pytest.mark.parametrize("frame_cursor", ["A", None, "\x00"])
def test_uncertain_ack_keeps_latest_cursor(tmp_path, monkeypatch, frame_cursor):
    cursor = producer.Cursor(tmp_path / "cursor.json", "stream", "topic")
    cursor.latest = "previous"

    def fail(*_args):
        raise TimeoutError

    monkeypatch.setattr(producer, "publish_with_ack", fail)
    args = argparse.Namespace(topic="topic", ack_timeout=1)
    with pytest.raises(producer.KafkaPublishError):
        producer.handle_frame(object(), args, cursor, frame_cursor, json.dumps(edit()), lambda x: x)
    assert cursor.latest == "previous"


@pytest.mark.parametrize("frame_cursor", [None, "\x00"])
def test_valid_edit_is_acknowledged_with_an_unusable_cursor(tmp_path, monkeypatch, frame_cursor):
    cursor = producer.Cursor(tmp_path / "cursor.json", "stream", "topic")
    cursor.latest = "previous"
    sent = []

    def ack(_producer, _topic, record, _timeout):
        sent.append(record["event_id"])

    monkeypatch.setattr(producer, "publish_with_ack", ack)
    args = argparse.Namespace(topic="topic", ack_timeout=1)
    result = producer.handle_frame(
        object(), args, cursor, frame_cursor, json.dumps(edit()), lambda x: x
    )

    assert result == (1, "invalid_cursor")
    assert sent == ["A"]
    assert cursor.latest == "previous"


def test_dead_letter_write_failure_keeps_latest_cursor(tmp_path):
    path = tmp_path / "cursor.json"
    cursor = producer.Cursor(path, "stream", "topic")
    cursor.latest = "previous"
    path.with_suffix(".dead-letter.jsonl").mkdir()
    with pytest.raises(RuntimeError, match="Could not persist SSE dead letter"):
        cursor.reject("invalid_json", "poison")
    assert cursor.latest == "previous"


def test_poison_frame_is_logged_and_incomplete_read_reconnects(tmp_path, monkeypatch, caplog):
    path = tmp_path / "cursor.json"
    stop = threading.Event()
    sent = []
    last_event_ids = []

    def interrupted():
        yield "id: poison\n"
        yield "data: {private-text\n"
        yield "\n"
        yield "id: unconfirmed\n"
        yield "data: partial\n"
        raise IncompleteRead(b"private-partial")

    def connect(request, timeout):
        last_event_ids.append(request.get_header("Last-event-id"))
        if len(last_event_ids) == 1:
            return nullcontext(interrupted())
        return nullcontext(["id: finish\n", f"data: {json.dumps(edit())}\n", "\n"])

    def ack(_producer, _topic, record, _timeout):
        sent.append(record["event_id"])
        stop.set()

    monkeypatch.setenv("WIKIMEDIA_CONTACT", "ops@example.invalid")
    monkeypatch.setitem(
        sys.modules, "confluent_kafka", SimpleNamespace(Producer=lambda _opts: object())
    )
    monkeypatch.setattr(producer.urllib.request, "urlopen", connect)
    monkeypatch.setattr(producer, "publish_with_ack", ack)
    monkeypatch.setattr(stop, "wait", lambda _timeout: False)

    args = argparse.Namespace(
        bootstrap_servers="broker",
        topic="topic",
        stream_url="https://example.invalid/sse",
        cursor_file=path,
        duration=0,
        max_events=0,
        ack_timeout=1,
    )
    with caplog.at_level(logging.INFO):
        assert producer.run(args, stop) == 1
    assert last_event_ids == [None, b"poison"]
    assert sent == ["A"]
    assert producer.load_cursor(path, args.stream_url, args.topic) == "finish"
    entry = json.loads(path.with_suffix(".dead-letter.jsonl").read_text())
    assert set(entry) == {"error_code", "observed_at"}
    assert entry["error_code"] == "invalid_json"
    assert "rejected_frames=1" in caplog.text
    assert "IncompleteRead" in caplog.text
    assert "private-" not in caplog.text


@pytest.mark.parametrize(
    ("saved", "warning", "rejection"),
    [
        (None, "without an SSE cursor", "SSE connection rejected"),
        ("saved", "from the last usable cursor", "SSE resume request rejected"),
    ],
)
def test_uncertain_first_publish_and_rejected_reconnect(
    tmp_path, monkeypatch, caplog, saved, warning, rejection
):
    args = argparse.Namespace(
        bootstrap_servers="broker",
        topic="topic",
        stream_url="https://example.invalid/sse",
        cursor_file=tmp_path / "cursor.json",
        duration=0,
        max_events=0,
        ack_timeout=1,
    )
    if saved:
        producer.save_cursor(args.cursor_file, args.stream_url, args.topic, saved)
    stop = threading.Event()
    headers = []

    def connect(request, timeout):
        headers.append(request.get_header("Last-event-id"))
        if len(headers) == 1:
            return nullcontext(["id: unacked\n", f"data: {json.dumps(edit())}\n", "\n"])
        raise HTTPError(request.full_url, 410, "Gone", {}, None)

    def fail(*_args):
        raise TimeoutError

    monkeypatch.setenv("WIKIMEDIA_CONTACT", "ops@example.invalid")
    monkeypatch.setitem(
        sys.modules, "confluent_kafka", SimpleNamespace(Producer=lambda _opts: object())
    )
    monkeypatch.setattr(producer.urllib.request, "urlopen", connect)
    monkeypatch.setattr(producer, "publish_with_ack", fail)
    monkeypatch.setattr(stop, "wait", lambda _timeout: False)
    with pytest.raises(RuntimeError, match=rejection):
        producer.run(args, stop)
    assert headers == [saved.encode() if saved else None] * 2
    assert producer.load_cursor(args.cursor_file, args.stream_url, args.topic) == saved
    assert warning in caplog.text and "unacked" not in caplog.text
