import pytest

from scripts.flink_status import classify, snapshot as observe_job, stalled_source_subtasks


def snapshot(out, lag=0, watermark=100, attempt=0, state="RUNNING"):
    return {
        "job_state": state,
        "subtasks": [
            {
                "vertex": "source",
                "subtask": 0,
                "attempt": attempt,
                "source": True,
                "window": False,
                "metrics": {"numRecordsOut": out, "pendingRecords": lag},
            },
            {
                "vertex": "window",
                "subtask": 0,
                "attempt": attempt,
                "source": False,
                "window": True,
                "metrics": {"currentInputWatermark": watermark},
            },
        ],
    }


@pytest.mark.parametrize(
    ("after", "expected"),
    [
        (snapshot(0, state="FAILED"), "job_stopped"),
        (snapshot(0, state="RESTARTING"), "job_transitioning"),
        (snapshot(5, lag=3), "kafka_backlog_without_source_progress"),
        (snapshot(5), "waiting_for_input_no_observed_kafka_backlog"),
        (snapshot(5, lag=None), "no_source_progress_backlog_unknown"),
        (snapshot(6), "input_advancing_without_watermark"),
        (snapshot(6, watermark=None), "input_advancing_watermark_unavailable"),
        (snapshot(5, watermark=101), "watermark_advancing"),
        (snapshot(0, attempt=1), "insufficient_data_or_attempt_changed"),
        (snapshot(4), "insufficient_data_or_attempt_changed"),
    ],
)
def test_classify(after, expected):
    assert classify(snapshot(5), after) == expected


def test_one_stalled_subtask_is_reported_while_another_advances():
    before, after = snapshot(10), snapshot(10, lag=8, watermark=101)
    before["subtasks"].append(dict(snapshot(20)["subtasks"][0], subtask=1))
    after["subtasks"].append(dict(snapshot(24)["subtasks"][0], subtask=1))
    sources = [row for row in after["subtasks"] if row["source"]]
    assert classify(before, after) == "kafka_backlog_without_source_progress"
    assert stalled_source_subtasks(before, sources) == [
        {"vertex": "source", "subtask": 0, "pending_records": 8}
    ]


def test_snapshot_reads_clickhouse_retries():
    base = "/jobs/test/vertices/writer"
    endpoint = base + "/subtasks/0/metrics"
    responses = {
        "/jobs/test": {
            "state": "RUNNING",
            "vertices": [{"id": "writer", "name": "write-wiki-events"}],
        },
        "/jobs/test/checkpoints": {},
        "/jobs/test/metrics": [],
        base: {"subtasks": [{"subtask": 0, "attempt": 0}]},
        endpoint: [{"id": "writer.clickhouse_retries"}],
        endpoint + "?get=writer.clickhouse_retries": [
            {"id": "writer.clickhouse_retries", "value": "2"}
        ],
    }
    result = observe_job(responses.__getitem__, "test")
    assert result["subtasks"][0]["metrics"]["clickhouse_retries"] == 2
