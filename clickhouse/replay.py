"""Operate isolated Kafka replays and publish selected finalized KPI keys."""

import argparse
from contextlib import contextmanager
from datetime import datetime
from fcntl import LOCK_EX, LOCK_NB, flock
import json
from pathlib import Path
import re
import subprocess
import sys
import tempfile
from uuid import uuid4


ROOT = Path(__file__).resolve().parents[1]
MAIN = "wiki.wiki_metrics_1m"


def compose(*args):
    return subprocess.run(
        ["docker", "compose", *args], cwd=ROOT, check=True, stdout=subprocess.PIPE, text=True
    ).stdout.strip()


def sql(query):
    return compose(
        "exec",
        "-T",
        "clickhouse",
        "clickhouse-client",
        "--user",
        "default",
        "--multiquery",
        "--query",
        query,
    )


def utc_minute(value):
    try:
        parsed = datetime.strptime(value, "%Y-%m-%dT%H:%MZ")
    except ValueError:
        raise argparse.ArgumentTypeError("use a UTC minute like 2020-01-02T10:00Z") from None
    return parsed.isoformat(sep=" ", timespec="seconds")


def kafka(tool, *args):
    return compose(
        "exec",
        "-T",
        "kafka",
        f"/opt/kafka/bin/{tool}.sh",
        "--bootstrap-server",
        "kafka:9092",
        *args,
    )


def replay_input(topic):
    description = kafka("kafka-topics", "--describe", "--topic", re.escape(topic))
    topic_id = re.search(r"(?m)^Topic:\s+" + re.escape(topic) + r"\s+TopicId:\s+(\S+)", description)
    if not topic_id:
        raise ValueError("Could not identify the replay source topic")
    configs = kafka(
        "kafka-configs", "--describe", "--all", "--entity-type", "topics", "--entity-name", topic
    )
    cleanup = re.search(r"(?m)^\s*cleanup.policy=(\S+)", configs)
    offsets = {}
    for kind, setting in (("earliest", "-2"), ("latest", "-1")):
        rows = kafka("kafka-get-offsets", "--topic", re.escape(topic), "--time", setting)
        offsets[kind] = {}
        for line in rows.splitlines():
            name, partition, offset = line.rsplit(":", 2)
            if name == topic:
                offsets[kind][partition] = int(offset)
    if not offsets["earliest"] or offsets["earliest"].keys() != offsets["latest"].keys():
        raise ValueError("Could not determine the replay offsets for every partition")
    return {
        "topic": topic,
        "topic_id": topic_id.group(1),
        "cleanup": cleanup.group(1) if cleanup else None,
        **offsets,
    }


def require_complete_input(original, current):
    if original["topic_id"] != current["topic_id"] or original["earliest"] != current["earliest"]:
        raise ValueError("Replay source topic or retained offsets changed. Compare only.")
    if original["cleanup"] != "delete" or current["cleanup"] != "delete":
        raise ValueError("Replay needs a Kafka topic with delete-only retention. Compare only.")
    if any(original["earliest"].values()):
        raise ValueError("Replay source is missing initial Kafka offsets. Compare only.")
    if any(current["latest"][partition] < end for partition, end in original["latest"].items()):
        raise ValueError("Replay source end offset moved backwards. Compare only.")


def require_no_writer():
    if compose("ps", "--status", "running", "-q", "taskmanager"):
        raise ValueError(
            "Stop the active job with a savepoint, "
            "then stop this project's TaskManager before changing the live KPI table"
        )


@contextmanager
def lock_kpi_table():
    project = compose("ps", "-q", "clickhouse")
    if not project:
        raise ValueError("Start this project's ClickHouse before changing the live KPI table")
    lock_path = Path(tempfile.gettempdir()) / f"wiki-kpi-publish-{project}.lock"
    with lock_path.open("a") as lock:
        flock(lock, LOCK_EX | LOCK_NB)
        require_no_writer()
        yield


def publish(database, job_id, finalized_minutes):
    with lock_kpi_table():
        job = json.loads(
            compose(
                "exec", "-T", "jobmanager", "curl", "-fsS", f"http://127.0.0.1:8081/jobs/{job_id}"
            )
        )
        if sql(f"EXISTS TABLE {database}.replay_input") != "1":
            raise ValueError("Replay has no recorded source offsets. Compare only.")
        original = json.loads(sql(f"SELECT manifest FROM {database}.replay_input FORMAT TSVRaw"))
        if job["state"] != "FINISHED" or (
            job["name"] != f"wikipedia-edit-replay:{database}:{original['topic']}"
        ):
            raise ValueError("Supply the FINISHED Flink job ID for this replay database")
        require_complete_input(original, replay_input(original["topic"]))
        if sql(f"SELECT count() FROM ({finalized_minutes})") == "0":
            raise ValueError(
                "The interval contains no replay windows closed before the input ended"
            )
        backup = f"wiki.wiki_metrics_before_{uuid4().hex}"
        sql(f"""
            CREATE TABLE {backup} AS {MAIN};
            INSERT INTO {backup}
            WITH replacement AS ({finalized_minutes})
            SELECT wiki, window_start, edit_count FROM {MAIN} FINAL
            WHERE (wiki, window_start) NOT IN (SELECT wiki, window_start FROM replacement)
            UNION ALL SELECT wiki, window_start, edit_count FROM replacement;
        """)
        require_no_writer()
        sql(f"EXCHANGE TABLES {MAIN} AND {backup}")
        print(f"Published to {MAIN}. Previous table: {backup}")


def rollback(backup):
    with lock_kpi_table():
        if sql(f"EXISTS TABLE {backup}") != "1":
            raise ValueError(f"KPI backup does not exist: {backup}")
        require_no_writer()
        sql(f"EXCHANGE TABLES {MAIN} AND {backup}")
        print(f"Restored {MAIN}. Displaced table: {backup}")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("prepare", "compare", "publish", "rollback"))
    parser.add_argument("target", help="Replay database or the exact backup table for rollback")
    parser.add_argument("--topic", help="Kafka input topic, required for prepare")
    parser.add_argument("--start", type=utc_minute, help="Inclusive UTC minute")
    parser.add_argument("--end", type=utc_minute, help="Exclusive UTC minute")
    parser.add_argument("--job-id", help="FINISHED replay job ID, required for publish")
    args = parser.parse_args()
    if args.action == "rollback":
        if not re.fullmatch(r"wiki\.wiki_metrics_before_[0-9a-f]{32}", args.target):
            parser.error("supply the exact backup table printed by publish")
        rollback(args.target)
        return
    database = args.target
    if not re.fullmatch(r"replay_[a-z0-9_]{1,48}", database):
        parser.error("database must be named replay_<lowercase letters, digits, or underscores>")
    if args.action == "prepare":
        if not args.topic or not re.fullmatch(r"[A-Za-z0-9._-]{1,249}", args.topic):
            parser.error("prepare requires --topic with a valid Kafka topic name")
        manifest = json.dumps({"manifest": json.dumps(replay_input(args.topic))})
        sql(f"""
            CREATE DATABASE {database};
            CREATE TABLE {database}.wiki_events AS wiki.wiki_events;
            CREATE TABLE {database}.wiki_metrics_1m AS {MAIN};
            GRANT INSERT ON {database}.wiki_events TO flink_writer;
            GRANT INSERT ON {database}.wiki_metrics_1m TO flink_writer;
            CREATE TABLE {database}.replay_input (manifest String) ENGINE = TinyLog;
        """)
        sql(f"INSERT INTO {database}.replay_input FORMAT JSONEachRow\n{manifest}\n")
        return
    if not args.start or not args.end or args.start >= args.end:
        parser.error("supply an increasing --start and --end UTC interval")
    interval = f"window_start >= '{args.start}' AND window_start < '{args.end}'"
    finalized_minutes = f"""
        SELECT wiki, window_start, edit_count FROM {database}.wiki_metrics_1m FINAL
        WHERE {interval}
        AND window_start + INTERVAL 1 MINUTE <= (
            SELECT max(event_time) - INTERVAL 30 SECOND FROM {database}.wiki_events FINAL
        )
    """
    if args.action == "compare":
        print(
            sql(f"""
            WITH main AS (SELECT wiki, window_start, edit_count FROM {MAIN} FINAL WHERE {interval}),
                 replay AS ({finalized_minutes})
            SELECT coalesce(main.wiki, replay.wiki) AS wiki,
                   coalesce(main.window_start, replay.window_start) AS window_start,
                   main.edit_count AS main_count, replay.edit_count AS replay_count
            FROM main FULL OUTER JOIN replay
              ON main.wiki = replay.wiki AND main.window_start = replay.window_start
            ORDER BY wiki, window_start SETTINGS join_use_nulls = 1 FORMAT TSVWithNames
        """)
        )
        return
    if not args.job_id or not re.fullmatch(r"[0-9a-f]{32}", args.job_id):
        parser.error("publish requires the FINISHED replay --job-id")
    publish(database, args.job_id, finalized_minutes)


if __name__ == "__main__":
    try:
        main()
    except (ValueError, OSError, subprocess.CalledProcessError) as error:
        print(f"Replay failed: {error}", file=sys.stderr)
        sys.exit(1)
