import argparse
import json
import math
import os
import signal
import sys
import threading
import time
import urllib.error
import urllib.request
from datetime import datetime, timezone

STREAM_URL = "https://stream.wikimedia.org/v2/stream/recentchange"
FIELDS = ("event_id", "event_time", "wiki", "namespace", "type")


class KafkaPublishError(Exception):
    pass


def iter_sse_data(lines, should_stop=lambda: False):
    data = []
    for line in lines:
        if should_stop():
            return
        if isinstance(line, bytes):
            line = line.decode("utf-8", errors="replace")
        line = line.rstrip("\r\n")
        if not line:
            if data:
                yield "\n".join(data)
                data.clear()
        elif line.startswith("data:"):
            value = line[5:]
            data.append(value[1:] if value.startswith(" ") else value)


def normalize_event(event):
    if not isinstance(event, dict):
        return None
    meta = event.get("meta")
    if not isinstance(meta, dict) or meta.get("domain") == "canary":
        return None
    event_id = meta.get("id")
    timestamp = event.get("timestamp")
    wiki, namespace, event_type = event.get("wiki"), event.get("namespace"), event.get("type")
    if not isinstance(event_id, str) or not 1 <= len(event_id) <= 128:
        return None
    if any(c not in "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789_-" for c in event_id):
        return None
    if type(timestamp) is not int or timestamp < 0:
        return None
    try:
        event_time = datetime.fromtimestamp(timestamp, timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z")
    except (OverflowError, OSError, ValueError):
        return None
    if wiki != "viwiki" or type(namespace) is not int or namespace != 0 or event_type != "edit":
        return None
    return dict(zip(FIELDS, (event_id, event_time, wiki, namespace, event_type)))


def publish_with_ack(producer, topic, record, timeout):
    result = {"done": False, "error": None}

    def delivered(error, _message):
        result["error"] = error
        result["done"] = True

    producer.produce(topic, json.dumps(record, separators=(",", ":")).encode(), on_delivery=delivered)
    deadline = time.monotonic() + timeout
    while not result["done"]:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise KafkaPublishError("Kafka ACK timed out; delivery outcome may be ambiguous")
        producer.poll(min(remaining, 0.2))
    if result["error"]:
        raise KafkaPublishError("Kafka delivery failed before ACK")


def run(args, stop):
    from confluent_kafka import Producer

    contact = os.environ.get("WIKIMEDIA_CONTACT", "").strip()
    if not contact or "\n" in contact or "\r" in contact:
        raise ValueError("Set WIKIMEDIA_CONTACT to an operator-configured contact for the User-Agent")
    user_agent = f"wikipedia-edit-stream/1.0 (+https://github.com/DanhTrannn/wikipedia-edit-stream; {contact})"
    producer = Producer({"bootstrap.servers": args.bootstrap_servers, "enable.idempotence": False,
                         "acks": "all", "message.timeout.ms": 15000})
    deadline = time.monotonic() + args.duration if args.duration else None
    published = 0
    backoff = 1.0
    while not stop.is_set() and (deadline is None or time.monotonic() < deadline):
        remaining = max(0.1, deadline - time.monotonic()) if deadline else 15.0
        request = urllib.request.Request(STREAM_URL, headers={
            "Accept": "text/event-stream", "User-Agent": user_agent,
        })
        try:
            with urllib.request.urlopen(request, timeout=min(15.0, remaining)) as response:
                for payload in iter_sse_data(response, lambda: stop.is_set() or (deadline is not None and time.monotonic() >= deadline)):
                    backoff = 1.0
                    if stop.is_set() or (deadline and time.monotonic() >= deadline):
                        break
                    if payload == "[DONE]":
                        continue
                    try:
                        record = normalize_event(json.loads(payload))
                    except (ValueError, TypeError):
                        continue
                    if record is None:
                        continue
                    try:
                        publish_with_ack(producer, args.topic, record, min(args.ack_timeout, max(0.1, deadline - time.monotonic()) if deadline else args.ack_timeout))
                    except Exception as error:
                        raise KafkaPublishError("Kafka publish failed; delivery outcome may be ambiguous") from error
                    published += 1
                    print(f"Kafka ACK: event_id={record['event_id']} event_time={record['event_time']}", flush=True)
                    if args.max_events and published >= args.max_events:
                        return published
        except KafkaPublishError:
            raise
        except (urllib.error.URLError, TimeoutError, OSError) as error:
            if not stop.is_set():
                print(f"SSE connection ended ({type(error).__name__}); reconnecting in {backoff:g}s", file=sys.stderr, flush=True)
        if deadline and time.monotonic() >= deadline:
            break
        if stop.wait(min(backoff, max(0, deadline - time.monotonic())) if deadline else backoff):
            break
        backoff = min(backoff * 2, 30.0)
    return published


def main():
    parser = argparse.ArgumentParser(description="Forward normalized Vietnamese Wikipedia edits to Kafka")
    parser.add_argument("--bootstrap-servers", default=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092"))
    parser.add_argument("--topic", default=os.getenv("KAFKA_TOPIC", "wiki-events"))
    parser.add_argument("--duration", type=float, default=0, help="Stop after this many seconds")
    parser.add_argument("--max-events", type=int, default=0, help="Stop after this many acknowledged matching edits")
    parser.add_argument("--ack-timeout", type=float, default=10)
    parser.add_argument("--require-ack", action="store_true", help="Fail if no matching edits receive Kafka ACKs")
    args = parser.parse_args()
    if not math.isfinite(args.duration) or not math.isfinite(args.ack_timeout) or args.duration < 0 or args.max_events < 0 or args.ack_timeout <= 0:
        parser.error("duration and max-events must be nonnegative; ack-timeout must be positive")
    if not args.duration and not args.max_events:
        parser.error("provide --duration or --max-events to bound this run")
    stop = threading.Event()
    signal.signal(signal.SIGTERM, lambda _signum, _frame: stop.set())
    signal.signal(signal.SIGINT, lambda _signum, _frame: stop.set())
    try:
        count = run(args, stop)
    except Exception as error:
        print(f"Producer failed: {error}", file=sys.stderr)
        return 1
    print(f"Stopped cleanly; acknowledged matching edits={count}", flush=True)
    if args.require_ack and count == 0:
        print("No matching edits were acknowledged; retryable: the feed may simply have been idle during this window", file=sys.stderr, flush=True)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
