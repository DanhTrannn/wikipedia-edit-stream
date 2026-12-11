import pytest

from scripts.flink_status import classify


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
        (snapshot(5, watermark=101), "watermark_advancing"),
        (snapshot(0, attempt=1), "insufficient_data_or_attempt_changed"),
        (snapshot(4), "insufficient_data_or_attempt_changed"),
    ],
)
def test_classify(after, expected):
    assert classify(snapshot(5), after) == expected
