#!/usr/bin/env python3
"""Inspect a Flink job using its REST API and a short observation interval."""

import argparse
import json
import sys
import time
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import urlopen


COUNTERS = ("invalid_events", "filtered_events", "duplicate_events", "late_events", "future_events")
STOPPED = {"FAILED", "CANCELED", "FINISHED", "SUSPENDED"}


def metrics(get, path, names, *, exact=()):
    available = [entry["id"] for entry in get(path)]
    matches = {name: [key for key in available if key == name or
                      (name not in exact and key.endswith("." + name))] for name in names}
    ids = sorted({key for keys in matches.values() for key in keys})
    readings = {}
    if ids:
        for item in get(path + "?" + urlencode({"get": ",".join(ids)})):
            try:
                readings[item["id"]] = int(item["value"])
            except (KeyError, TypeError, ValueError):
                continue
    return {name: [readings[key] for key in keys if key in readings] for name, keys in matches.items()}


def snapshot(get, job_id):
    job_path = f"/jobs/{job_id}"
    job = get(job_path)
    checkpoints = get(job_path + "/checkpoints")
    restart_values = metrics(get, job_path + "/metrics", ("numRestarts", "fullRestarts"))
    observations = []
    for vertex in job["vertices"]:
        vertex_path = f"{job_path}/vertices/{vertex['id']}"
        source = "kafka-events" in vertex["name"]
        window = "finalized-minute-kpi" in vertex["name"]
        for subtask in get(vertex_path).get("subtasks", []):
            path = f"{vertex_path}/subtasks/{subtask['subtask']}/metrics"
            names = list(COUNTERS)
            if source:
                names.extend(("numRecordsOut", "pendingRecords"))
            if window:
                names.append("currentInputWatermark")
            values = metrics(get, path, names, exact=("numRecordsOut", "currentInputWatermark"))
            seen = {name: (sum(readings) if readings else None) for name, readings in values.items()}
            if window and seen["currentInputWatermark"] == -(2**63):
                seen["currentInputWatermark"] = None
            observations.append({"vertex": vertex["id"], "subtask": subtask["subtask"],
                                 "attempt": subtask.get("attempt"), "source": source, "window": window,
                                 "metrics": seen})
    latest = checkpoints.get("latest", {})
    return {
        "job_id": job_id, "job_state": job["state"],
        "latest_completed_checkpoint": latest.get("completed"),
        "latest_restored_checkpoint": latest.get("restored"),
        "restarts": next((max(values) for values in restart_values.values() if values), None),
        "subtasks": observations,
    }


def classify(before, after):
    if after["job_state"] in STOPPED:
        return "job_stopped"
    if after["job_state"] != "RUNNING":
        return "job_transitioning"
    older = {(row["vertex"], row["subtask"], row["attempt"]): row["metrics"] for row in before["subtasks"]}
    sources = [row for row in after["subtasks"] if row["source"]]
    windows = [row for row in after["subtasks"] if row["window"]]

    def deltas(rows, name):
        result = []
        for row in rows:
            prior = older.get((row["vertex"], row["subtask"], row["attempt"]), {}).get(name)
            current = row["metrics"].get(name)
            result.append(current - prior if prior is not None and current is not None and current >= prior else None)
        return result

    emitted = deltas(sources, "numRecordsOut")
    watermark = deltas(windows, "currentInputWatermark")
    if any(delta is not None and delta > 0 for delta in watermark):
        return "watermark_advancing"
    if any(delta is not None and delta > 0 for delta in emitted):
        return "input_advancing_without_watermark"
    if not emitted or any(delta is None for delta in emitted):
        return "insufficient_data_or_attempt_changed"
    lag = [row["metrics"].get("pendingRecords") for row in sources]
    if any(value is not None and value > 0 for value in lag):
        return "kafka_backlog_without_source_progress"
    if lag and all(value == 0 for value in lag):
        return "waiting_for_input_no_observed_kafka_backlog"
    return "no_source_progress_backlog_unknown"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--url", default="http://127.0.0.1:8081")
    parser.add_argument("--job-id", required=True)
    parser.add_argument("--observe", type=float, default=5, help="Seconds between two observations")
    args = parser.parse_args()
    if not 0.1 <= args.observe <= 60:
        parser.error("--observe must be between 0.1 and 60 seconds")

    def get(path):
        with urlopen(args.url.rstrip("/") + path, timeout=5) as response:
            return json.load(response)

    try:
        before = snapshot(get, args.job_id)
        time.sleep(args.observe)
        after = snapshot(get, args.job_id)
    except (HTTPError, URLError, TimeoutError, ValueError) as error:
        print(f"Flink REST observation failed: {error}", file=sys.stderr)
        return 1
    print(json.dumps({"observation": classify(before, after), **after}, indent=2))
    return 2 if after["job_state"] in STOPPED else 0


if __name__ == "__main__":
    sys.exit(main())
