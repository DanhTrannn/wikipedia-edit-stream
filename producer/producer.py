from __future__ import annotations

import argparse
from collections.abc import Callable, Iterable, Iterator
from datetime import datetime, timezone
from fcntl import LOCK_EX, LOCK_NB, flock
from http.client import IncompleteRead
import json
import logging
import math
import os
from pathlib import Path
import re
import signal
import sys
import tempfile
import threading
import time
from typing import TYPE_CHECKING, TypeGuard
import urllib.error
import urllib.request

if TYPE_CHECKING:
    from confluent_kafka import Producer

STREAM_URL = "https://stream.wikimedia.org/v2/stream/recentchange"
EVENT_ID = re.compile(r"[A-Za-z0-9_-]{1,128}")
CURSOR_FLUSH_SECONDS = 5
LOGGER = logging.getLogger(__name__)


class KafkaPublishError(Exception):
    pass


def iter_sse_frames(
    lines: Iterable[str | bytes],
    should_stop: Callable[[], bool] = lambda: False,
) -> Iterator[tuple[str | None, str]]:
    data = []
    cursor = None
    for line in lines:
        if should_stop():
            return
        if isinstance(line, bytes):
            line = line.decode("utf-8", errors="replace")
        line = line.rstrip("\r\n")
        if not line:
            if data:
                yield cursor, "\n".join(data)
                data.clear()
            cursor = None
        elif line.startswith("data:"):
            data.append(line[5:].removeprefix(" "))
        elif line.startswith("id:"):
            cursor = line[3:].removeprefix(" ")


def valid_cursor(cursor: object) -> TypeGuard[str]:
    return (
        isinstance(cursor, str)
        and bool(cursor)
        and cursor.isprintable()
        and not cursor[0].isspace()
        and "\ufffd" not in cursor
    )


def load_cursor(path: Path, stream: str, topic: str) -> str | None:
    try:
        state = json.loads(path.read_text(encoding="utf-8"))
    except FileNotFoundError:
        return None
    except ValueError:
        raise ValueError("SSE cursor file is corrupt") from None
    if not isinstance(state, dict) or not valid_cursor(state.get("id")):
        raise ValueError("SSE cursor file is corrupt")
    if state.get("stream") != stream or state.get("topic") != topic:
        raise ValueError("SSE cursor belongs to a different stream or Kafka topic")
    return state["id"]


def save_cursor(path: Path, stream: str, topic: str, cursor: str) -> None:
    temporary = None
    try:
        with tempfile.NamedTemporaryFile(
            mode="w", encoding="utf-8", dir=path.parent, prefix=path.name + ".", delete=False
        ) as output:
            temporary = Path(output.name)
            json.dump({"stream": stream, "topic": topic, "id": cursor}, output)
            output.flush()
            os.fsync(output.fileno())
        os.replace(temporary, path)
        directory = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY)
        try:
            os.fsync(directory)
        finally:
            os.close(directory)
    finally:
        if temporary is not None:
            temporary.unlink(missing_ok=True)


class Cursor:
    def __init__(self, path: Path, stream: str, topic: str):
        self.path = path
        self.stream = stream
        self.topic = topic
        self.saved = self.latest = load_cursor(path, stream, topic)
        self.flush_at = time.monotonic() + CURSOR_FLUSH_SECONDS

    def flush(self, *, force: bool = False) -> None:
        if self.latest is None or self.latest == self.saved:
            return
        if not force and time.monotonic() < self.flush_at:
            return
        try:
            save_cursor(self.path, self.stream, self.topic, self.latest)
        except OSError:
            raise RuntimeError("Could not persist SSE cursor") from None
        self.saved = self.latest
        self.flush_at = time.monotonic() + CURSOR_FLUSH_SECONDS

    def reject(self, reason: str, frame_cursor: str | None) -> None:
        entry = {"error_code": reason, "observed_at": datetime.now(timezone.utc).isoformat()}
        try:
            with self.path.with_suffix(".dead-letter.jsonl").open("a", encoding="utf-8") as output:
                output.write(json.dumps(entry) + "\n")
                output.flush()
                os.fsync(output.fileno())
        except OSError:
            raise RuntimeError("Could not persist SSE dead letter") from None
        if valid_cursor(frame_cursor):
            self.latest = frame_cursor


def normalize_event(event: object) -> dict[str, str | int] | None:
    if not isinstance(event, dict):
        return None
    wiki, namespace, event_type = event.get("wiki"), event.get("namespace"), event.get("type")
    if wiki != "viwiki" or type(namespace) is not int or namespace != 0 or event_type != "edit":
        return None
    meta = event.get("meta")
    if not isinstance(meta, dict) or meta.get("domain") == "canary":
        return None
    event_id = meta.get("id")
    timestamp = event.get("timestamp")
    if not isinstance(event_id, str) or not EVENT_ID.fullmatch(event_id):
        return None
    if type(timestamp) is not int or timestamp < 0:
        return None
    try:
        utc_time = datetime.fromtimestamp(timestamp, timezone.utc)
    except (OverflowError, OSError, ValueError):
        return None
    if not 1900 <= utc_time.year <= 2299:
        return None
    return dict(
        event_id=event_id,
        event_time=utc_time.isoformat(timespec="seconds").replace("+00:00", "Z"),
        wiki=wiki,
        namespace=namespace,
        type=event_type,
    )


def publish_with_ack(
    producer: Producer, topic: str, record: dict[str, str | int], timeout: float
) -> None:
    result = {"done": False, "error": None}

    def delivered(error, _message):
        result["error"] = error
        result["done"] = True

    producer.produce(
        topic, json.dumps(record, separators=(",", ":")).encode(), on_delivery=delivered
    )
    deadline = time.monotonic() + timeout
    while not result["done"]:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise KafkaPublishError("Kafka ACK timed out; delivery outcome may be ambiguous")
        producer.poll(min(remaining, 0.2))
    if result["error"]:
        raise KafkaPublishError("Kafka delivery failed before ACK")


def unique_object(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("duplicate JSON key")
        result[key] = value
    return result


def handle_frame(
    producer: Producer,
    args: argparse.Namespace,
    cursor: Cursor | None,
    frame_cursor: str | None,
    payload: str,
    timeout: Callable[[float], float],
) -> tuple[int, str | None]:
    if payload == "[DONE]":
        return 0, None
    try:
        record = normalize_event(json.loads(payload, object_pairs_hook=unique_object))
    except (ValueError, RecursionError):
        return 0, "invalid_json"
    if record is not None:
        try:
            publish_with_ack(producer, args.topic, record, timeout(args.ack_timeout))
        except Exception as error:
            raise KafkaPublishError(
                "Kafka publish failed; delivery outcome may be ambiguous"
            ) from error
        LOGGER.info(
            "Kafka ACK: event_id=%s event_time=%s", record["event_id"], record["event_time"]
        )
    published = int(record is not None)
    if cursor:
        if valid_cursor(frame_cursor):
            cursor.latest = frame_cursor
        elif frame_cursor is not None or published:
            return published, "invalid_cursor"
    return published, None


def run(args: argparse.Namespace, stop: threading.Event) -> int:
    from confluent_kafka import Producer

    contact = os.environ.get("WIKIMEDIA_CONTACT", "").strip()
    if not contact or "\n" in contact or "\r" in contact:
        raise ValueError(
            "Set WIKIMEDIA_CONTACT to an operator-configured contact for the User-Agent"
        )
    user_agent = (
        "wikipedia-edit-stream/1.0 "
        f"(+https://github.com/DanhTrannn/wikipedia-edit-stream; {contact})"
    )
    stream_url = args.stream_url
    cursor = Cursor(args.cursor_file, stream_url, args.topic) if args.cursor_file else None
    producer = Producer(
        {
            "bootstrap.servers": args.bootstrap_servers,
            "enable.idempotence": False,
            "acks": "all",
            "message.timeout.ms": 15000,
        }
    )
    deadline = time.monotonic() + args.duration if args.duration else math.inf

    def should_stop() -> bool:
        if cursor:
            cursor.flush()
        return stop.is_set() or time.monotonic() >= deadline

    def timeout(limit: float) -> float:
        return min(limit, max(0.1, deadline - time.monotonic()))

    published = 0
    rejected = 0
    backoff = 1.0
    try:
        while not should_stop():
            headers = {"Accept": "text/event-stream", "User-Agent": user_agent}
            resume_from = cursor.latest if cursor else None
            if resume_from is not None:
                headers["Last-Event-ID"] = resume_from.encode("utf-8")
            request = urllib.request.Request(stream_url, headers=headers)
            try:
                with urllib.request.urlopen(request, timeout=timeout(15.0)) as response:
                    for frame_cursor, payload in iter_sse_frames(response, should_stop):
                        count, error_code = handle_frame(
                            producer,
                            args,
                            cursor,
                            frame_cursor,
                            payload,
                            timeout,
                        )
                        if error_code:
                            if cursor:
                                cursor.reject(error_code, frame_cursor)
                            rejected += int(not count)
                            LOGGER.warning(
                                "SSE frame issue: code=%s published=%s rejected_frames=%d",
                                error_code,
                                bool(count),
                                rejected,
                            )
                        published += count
                        backoff = 1.0
                        if args.max_events and published >= args.max_events:
                            return published
            except KafkaPublishError:
                if not cursor:
                    raise
                LOGGER.warning(
                    "Kafka delivery uncertain; reconnecting %s in %gs",
                    "from the last usable cursor"
                    if cursor.latest is not None
                    else "without an SSE cursor; an edit may be missing",
                    backoff,
                )
            except urllib.error.HTTPError as error:
                error.close()
                if 400 <= error.code < 500 and error.code not in {408, 429}:
                    request_type = "resume request" if resume_from is not None else "connection"
                    raise RuntimeError(f"SSE {request_type} rejected (HTTP {error.code})") from None
                if not stop.is_set():
                    LOGGER.warning("SSE HTTP %d; reconnecting in %gs", error.code, backoff)
            except (OSError, IncompleteRead) as error:
                if not stop.is_set():
                    LOGGER.warning(
                        "SSE connection ended (%s); reconnecting in %gs",
                        type(error).__name__,
                        backoff,
                    )
            if not should_stop():
                stop.wait(min(backoff, max(0, deadline - time.monotonic())))
            backoff = min(backoff * 2, 30.0)
        return published
    finally:
        if cursor:
            cursor.flush(force=True)


def main() -> int:
    stdout = logging.StreamHandler(sys.stdout)
    stdout.addFilter(lambda record: record.levelno == logging.INFO)
    stderr = logging.StreamHandler()
    stderr.setLevel(logging.WARNING)
    logging.basicConfig(level=logging.INFO, format="%(message)s", handlers=[stdout, stderr])
    parser = argparse.ArgumentParser(
        description="Forward normalized Vietnamese Wikipedia edits to Kafka"
    )
    parser.add_argument(
        "--bootstrap-servers", default=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
    )
    parser.add_argument("--topic", default=os.getenv("KAFKA_TOPIC", "wiki-events"))
    parser.add_argument("--stream-url", default=STREAM_URL)
    parser.add_argument(
        "--cursor-file", type=Path, help="Run continuously with a durable SSE cursor"
    )
    parser.add_argument("--duration", type=float, default=0, help="Stop after this many seconds")
    parser.add_argument(
        "--max-events", type=int, default=0, help="Stop after this many acknowledged matching edits"
    )
    parser.add_argument("--ack-timeout", type=float, default=10)
    parser.add_argument(
        "--require-ack", action="store_true", help="Fail if no matching edits receive Kafka ACKs"
    )
    args = parser.parse_args()
    if (
        not math.isfinite(args.duration)
        or not math.isfinite(args.ack_timeout)
        or args.duration < 0
        or args.max_events < 0
        or args.ack_timeout <= 0
    ):
        parser.error("duration and max-events must be nonnegative; ack-timeout must be positive")
    if args.cursor_file and (args.duration or args.max_events or args.require_ack):
        parser.error("--cursor-file is for the continuous service")
    if not args.cursor_file and not args.duration and not args.max_events:
        parser.error(
            "provide --duration or --max-events, or use --cursor-file for the continuous service"
        )
    stop = threading.Event()
    signal.signal(signal.SIGTERM, lambda _signum, _frame: stop.set())
    signal.signal(signal.SIGINT, lambda _signum, _frame: stop.set())
    try:
        if args.cursor_file:
            with args.cursor_file.with_name(args.cursor_file.name + ".lock").open("a") as lock:
                flock(lock, LOCK_EX | LOCK_NB)
                count = run(args, stop)
        else:
            count = run(args, stop)
    except Exception as error:
        LOGGER.error("Producer failed: %s", error)
        return 1
    LOGGER.info("Stopped cleanly; acknowledged matching edits=%d", count)
    if args.require_ack and count == 0:
        LOGGER.error("No matching edits were acknowledged; retryable: the feed may have been idle")
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
