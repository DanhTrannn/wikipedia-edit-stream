#!/usr/bin/env python3
"""Run an isolated fixture through Kafka, Flink, ClickHouse and Grafana."""

import argparse
import base64
import json
import os
from pathlib import Path
import re
import secrets
import shlex
import subprocess
import sys
import tempfile
import time
from urllib.error import HTTPError
from urllib.request import Request, urlopen

from flink_status import STOPPED, metrics, snapshot


ROOT = Path(__file__).resolve().parents[1]
TOPIC = "wiki-demo"
WINDOW = "2020-01-02 10:00:00"
WINDOW_MS = 1577959200000
RANGE = (WINDOW_MS - 60_000, WINDOW_MS + 120_000)
MINUTE_DISPLAY = "10:00 UTC · 2020-01-02"


class DemoError(RuntimeError):
    pass


def progress(message):
    print(message, flush=True)


def wait(component, description, check, timeout=90):
    deadline = time.monotonic() + timeout
    last = None
    while time.monotonic() < deadline:
        try:
            result = check()
            if result:
                return result
        except HTTPError as error:
            if error.code in (401, 403):
                raise DemoError(f"{component}: HTTP {error.code} while checking {description}") from None
            last = f"HTTP {error.code}"
        except OSError as error:
            last = str(error)
        time.sleep(1)
    raise DemoError(f"{component}: timed out waiting for {description}" + (f" ({last})" if last else ""))


def record(event_id, clock, wiki="viwiki"):
    return {"event_id": event_id, "event_time": f"2020-01-02T{clock}Z",
            "wiki": wiki, "namespace": 0, "type": "edit"}


class Stack:
    def __init__(self, label="demo"):
        self.project = f"wiki-{label}-{secrets.token_hex(4)}"
        self.env = {**os.environ, "COMPOSE_PROJECT_NAME": self.project, "COMPOSE_PROFILES": "",
                    "FLINK_UI_PORT": "0", "GRAFANA_UI_PORT": "0", "COMPOSE_DISABLE_ENV_FILE": "1"}
        self.secrets = {key: secrets.token_hex(32) for key in
                        ("CLICKHOUSE_PASSWORD", "GRAFANA_CLICKHOUSE_PASSWORD", "GRAFANA_ADMIN_PASSWORD")}
        self.env.update(self.secrets)
        folder = Path(tempfile.mkdtemp(prefix=self.project + "-"))
        self.credentials = folder / "credentials"
        with open(self.credentials, "x", opener=lambda path, flags: os.open(path, flags, 0o600)) as output:
            output.writelines(f"{key}={value}\n" for key, value in self.secrets.items())
        self.compose_args = ["docker", "compose", "--env-file", str(self.credentials),
                             "-f", str(ROOT / "compose.yaml"), "-p", self.project]
        self.flink_url = None
        self.grafana_url = None
        self.job_id = None

    def run(self, component, args, *, input_text=None, timeout=60):
        try:
            result = subprocess.run(args, cwd=ROOT, env=self.env, text=True, input=input_text,
                                    capture_output=True, timeout=timeout, check=False)
        except (OSError, subprocess.TimeoutExpired) as error:
            raise DemoError(f"{component}: {error}") from None
        if result.returncode:
            detail = (result.stderr or result.stdout).strip()
            for secret in self.secrets.values():
                detail = detail.replace(secret, "[redacted]")
            raise DemoError(f"{component}: command exited {result.returncode}\n{detail[-2000:]}")
        return result.stdout.strip()

    def compose(self, component, *args, **kwargs):
        return self.run(component, [*self.compose_args, *args], **kwargs)

    def endpoint(self, component, service, port):
        address = self.compose(component, "port", service, str(port))
        return f"http://{address}"

    def start(self, *, grafana=True):
        progress(f"Starting isolated Compose project {self.project}")
        self.compose("Flink build", "build", "jobmanager", "taskmanager", timeout=1200)
        for service, component in (("kafka", "Kafka"), ("clickhouse", "ClickHouse")):
            self.compose(component, "up", "-d", "--wait", "--wait-timeout", "150", service, timeout=180)
        self.compose("Flink", "up", "-d", "jobmanager", "taskmanager")
        self.flink_url = self.endpoint("Flink", "jobmanager", 8081)
        wait("Flink", "a registered TaskManager with a free slot",
             lambda: self.flink("/overview")["slots-available"] >= 1)
        if grafana:
            self.compose("Grafana reader on ClickHouse", "exec", "-T", "-e", "GRAFANA_CLICKHOUSE_PASSWORD",
                         "clickhouse", "sh", "/docker-entrypoint-initdb.d/004-m2-grafana.sh")
            self.compose("Grafana", "--profile", "grafana", "up", "-d", "--no-deps", "--build",
                         "--wait", "--wait-timeout", "150", "grafana", timeout=1200)
            self.grafana_url = self.endpoint("Grafana", "grafana", 3000)

    def submit(self):
        self.compose("Kafka", "exec", "-T", "kafka", "/opt/kafka/bin/kafka-topics.sh",
                     "--bootstrap-server", "kafka:9092", "--create", "--topic", TOPIC,
                     "--partitions", "1", "--replication-factor", "1")
        output = self.compose("Flink submit", "exec", "-T", "jobmanager", "flink", "run", "-d", "-py",
                              "/opt/flink/local-job/wiki_edits.py", "--topic", TOPIC, "--checkpoint")
        match = re.search(r"JobID\s+([0-9a-f]{32})\b", output)
        if not match:
            raise DemoError("Flink: submit did not return a Job ID")
        self.job_id = match[1]
        wait("Flink", "the submitted job and tasks to be running", self.running_job)
        progress(f"Flink job {self.job_id} is running")

    def publish(self, *records):
        self.compose("Kafka publish", "exec", "-T", "kafka", "/opt/kafka/bin/kafka-console-producer.sh",
                     "--bootstrap-server", "kafka:9092", "--topic", TOPIC, "--sync",
                     "--producer-property", "acks=all",
                     input_text="".join((item if isinstance(item, str) else json.dumps(item)) + "\n"
                                        for item in records))

    def sql(self, query):
        return self.compose("ClickHouse query", "exec", "-T", "clickhouse", "clickhouse-client",
                            "--user", "smoke_admin", "--query", query)

    def flink(self, path):
        with urlopen(self.flink_url + path, timeout=5) as response:
            return json.load(response)

    def grafana(self, path, payload=None):
        auth = base64.b64encode(f"admin:{self.secrets['GRAFANA_ADMIN_PASSWORD']}".encode()).decode()
        request = Request(self.grafana_url + path, headers={"Authorization": f"Basic {auth}",
                          "Content-Type": "application/json"},
                          data=json.dumps(payload).encode() if payload is not None else None)
        with urlopen(request, timeout=15) as response:
            return json.load(response)

    def running_job(self):
        job = self.flink(f"/jobs/{self.job_id}")
        if job["state"] in STOPPED:
            url = f"{self.flink_url}/#/job/completed/{self.job_id}/exceptions"
            raise DemoError(f"Flink: job {self.job_id} entered {job['state']}. See {url}")
        if job["state"] == "RUNNING" and all(vertex["status"] == "RUNNING" for vertex in job["vertices"]):
            return job
        return None

    def details(self):
        return self.sql(f"""SELECT event_id FROM smoke.wiki_events FINAL
            WHERE wiki='viwiki' AND event_time >= '{WINDOW}'
            AND event_time < toDateTime64('{WINDOW}', 3, 'UTC') + INTERVAL 1 MINUTE ORDER BY event_id""").splitlines()

    def kpi(self):
        output = self.sql(f"""SELECT toUnixTimestamp64Milli(window_start), edit_count
            FROM smoke.wiki_metrics_1m FINAL WHERE wiki='viwiki' AND window_start = '{WINDOW}'""")
        return [tuple(map(int, row.split("\t"))) for row in output.splitlines()]

    def panel_rows(self, panels):
        queries = [dict(panel["targets"][0], refId=str(panel["id"]), intervalMs=60000, maxDataPoints=20)
                   for panel in panels]
        response = self.grafana("/api/ds/query", {"from": str(RANGE[0]), "to": str(RANGE[1]), "queries": queries})
        output = {}
        for query in queries:
            ref = query["refId"]
            result = response["results"][ref]
            if result.get("error"):
                raise DemoError(f"Grafana: panel {ref} returned a query error")
            output[int(ref)] = [row for frame in result.get("frames", [])
                                for row in zip(*frame["data"]["values"], strict=True)]
        return output

    def taskmanager_started(self):
        container = self.compose("Flink TaskManager", "ps", "-q", "taskmanager")
        return self.run("Flink TaskManager", ["docker", "inspect", "--format", "{{.State.StartedAt}}", container])

    def recover(self, observed_ms):
        path = f"/jobs/{self.job_id}"
        source = next(vertex["id"] for vertex in self.running_job()["vertices"] if "kafka-events" in vertex["name"])
        task = path + f"/vertices/{source}/subtasks/0"

        def checkpoint_after_a():
            self.running_job()
            completed = self.flink(path + "/checkpoints")["latest"].get("completed")
            return completed if completed and completed["trigger_timestamp"] >= observed_ms else None

        completed = wait("Flink checkpoint", "a completed checkpoint triggered after A", checkpoint_after_a)
        old_attempt = self.flink(task)["attempt"]
        before = self.taskmanager_started()
        self.compose("Flink TaskManager stop", "stop", "taskmanager")
        self.compose("Flink TaskManager start", "start", "taskmanager")
        after = self.taskmanager_started()
        if before == after:
            raise DemoError("Flink recovery: TaskManager StartedAt did not change")
        consecutive = 0

        def restored():
            nonlocal consecutive
            if not self.running_job():
                consecutive = 0
                return None
            latest = self.flink(path + "/checkpoints")["latest"].get("restored")
            attempt = self.flink(task)["attempt"]
            output = metrics(self.flink, task + "/metrics", ("numRecordsOut",),
                             exact=("numRecordsOut",))["numRecordsOut"]
            if latest and latest["id"] >= completed["id"] and attempt > old_attempt and output == [0]:
                consecutive += 1
                if consecutive >= 3:
                    return latest["id"], attempt
            else:
                consecutive = 0
            return None

        restored_id, new_attempt = wait("Flink recovery", "restored checkpoint and a new source attempt with zero output",
                                        restored, timeout=180)
        progress(f"TaskManager restarted ({before} → {after})")
        progress(f"Flink restored checkpoint {restored_id} on job {self.job_id}; source attempt {old_attempt} → {new_attempt}")

    def instructions(self):
        if self.grafana_url:
            print(f"Grafana (admin): {self.grafana_url}/d/wiki-edits?from={RANGE[0]}&to={RANGE[1]}")
            print(f"Local credentials (mode 0600): {self.credentials}")
        if self.flink_url:
            print(f"Flink: {self.flink_url}")
        print(f"Stop this demo: {shlex.join([*self.compose_args, '--profile', 'grafana', 'down'])}", flush=True)


def run_demo(stack, recovery):
    stack.start()
    panels = wait("Grafana", "the provisioned dashboard",
                  lambda: stack.grafana("/api/dashboards/uid/wiki-edits")["dashboard"]["panels"])
    empty = {number: [] for number in (1, 2, 3, 4)}
    if stack.panel_rows(panels) != empty:
        raise DemoError("Grafana: an empty finalized range must produce no rows in every panel")
    stack.submit()
    a = record("A", "10:00:05")
    stack.publish(a)
    wait("ClickHouse", "A in the detail table", lambda: stack.details() == ["A"] and stack.running_job())
    if stack.kpi():
        raise DemoError("ClickHouse: the minute closed before W")
    if recovery:
        stack.recover(time.time_ns() // 1_000_000)
    stack.publish(record("B", "10:00:20"), record("C", "10:00:10"), a,
                  record("B", "10:00:20", "enwiki"), "{invalid-json",
                  {**record("B", "10:00:20"), "event_time": "2099-01-02T10:00:20Z"})
    wait("ClickHouse", "detail A/B/C with the minute still open", lambda: stack.details() == list("ABC")
         and stack.running_job())
    if stack.kpi():
        raise DemoError("ClickHouse: A/B/C closed the minute before W")
    stack.publish(record("W", "10:01:40"))
    expected_kpi = [(WINDOW_MS, 3)]
    expected_grafana = {1: expected_kpi, 2: [(3,)], 3: [(MINUTE_DISPLAY, 3)], 4: [(MINUTE_DISPLAY,)]}
    wait("ClickHouse KPI", "one finalized minute with count 3", lambda: stack.kpi() == expected_kpi and stack.running_job())
    wait("Grafana", "all four panels matching the finalized SQL result", lambda: stack.panel_rows(panels) == expected_grafana)
    if stack.details() != list("ABC"):
        raise DemoError("ClickHouse: expected exactly A/B/C before sending D")
    progress("W closed 10:00 UTC. ClickHouse and Grafana display 3.")
    stack.publish(record("D", "10:00:50"))
    wait("ClickHouse", "late D in detail", lambda: stack.details() == list("ABCD") and stack.running_job())

    def observed():
        current = snapshot(stack.flink, stack.job_id)
        for key in ("duplicate_events", "late_events", "invalid_events", "filtered_events", "future_events"):
            if not any(row["metrics"].get(key) == 1 for row in current["subtasks"]):
                return None
        if not any((row["metrics"].get("currentInputWatermark") or 0) >= WINDOW_MS + 60_000
                   for row in current["subtasks"]):
            return None
        return current

    wait("Flink", "drop counters and watermark past the target minute", observed)
    if stack.kpi() != expected_kpi or stack.panel_rows(panels) != expected_grafana:
        raise DemoError("ClickHouse/Grafana: late D changed the finalized KPI")
    progress("Demo passed. Detail A/B/C/D; ClickHouse and Grafana still show 3.")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--recovery", action="store_true", help="Restart TaskManager and verify checkpoint restoration")
    args = parser.parse_args()
    stack = Stack("recovery" if args.recovery else "demo")
    try:
        run_demo(stack, args.recovery)
    except (DemoError, OSError) as error:
        print(f"Demo failed: {error}", file=sys.stderr)
        return 1
    finally:
        stack.instructions()
    return 0


if __name__ == "__main__":
    sys.exit(main())
