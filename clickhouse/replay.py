"""Operate isolated Kafka replays and publish selected finalized KPI keys."""

import argparse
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
MAIN = "smoke.wiki_metrics_1m"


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


def require_no_writer():
    if compose("ps", "--status", "running", "-q", "taskmanager"):
        raise ValueError(
            "Stop the active job with a savepoint, "
            "then stop this project's TaskManager before publishing"
        )


def publish(database, job_id, finalized_minutes):
    project = compose("ps", "-q", "clickhouse")
    if not project:
        raise ValueError("Start this project's ClickHouse before publishing")
    lock_path = Path(tempfile.gettempdir()) / f"wiki-kpi-publish-{project}.lock"
    with lock_path.open("a") as lock:
        flock(lock, LOCK_EX | LOCK_NB)
        require_no_writer()
        job = json.loads(
            compose(
                "exec", "-T", "jobmanager", "curl", "-fsS", f"http://127.0.0.1:8081/jobs/{job_id}"
            )
        )
        if job["state"] != "FINISHED" or not job["name"].startswith(
            f"wikipedia-edit-replay:{database}:"
        ):
            raise ValueError("Supply the FINISHED Flink job ID for this replay database")
        if sql(f"SELECT count() FROM ({finalized_minutes})") == "0":
            raise ValueError(
                "The interval contains no replay windows closed before the input ended"
            )
        backup = f"smoke.wiki_metrics_before_{uuid4().hex}"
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


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("prepare", "compare", "publish"))
    parser.add_argument("database", help="Fresh database named replay_<name>")
    parser.add_argument("--start", type=utc_minute, help="Inclusive UTC minute")
    parser.add_argument("--end", type=utc_minute, help="Exclusive UTC minute")
    parser.add_argument("--job-id", help="FINISHED replay job ID, required for publish")
    args = parser.parse_args()
    database = args.database
    if not re.fullmatch(r"replay_[a-z0-9_]{1,48}", database):
        parser.error("database must be named replay_<lowercase letters, digits, or underscores>")
    if args.action == "prepare":
        sql(f"""
            CREATE DATABASE {database};
            CREATE TABLE {database}.wiki_events AS smoke.wiki_events;
            CREATE TABLE {database}.wiki_metrics_1m AS {MAIN};
            GRANT INSERT ON {database}.wiki_events TO flink_writer;
            GRANT INSERT ON {database}.wiki_metrics_1m TO flink_writer;
        """)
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
