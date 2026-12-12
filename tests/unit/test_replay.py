import argparse
import sys
from unittest.mock import Mock

import pytest

from clickhouse import replay


def source(start=0, end=5, topic_id="source", cleanup="delete"):
    return {
        "topic_id": topic_id,
        "earliest": {"0": start},
        "latest": {"0": end},
        "cleanup": cleanup,
    }


def test_replay_accepts_full_source_with_additional_new_records():
    replay.require_complete_input(source(), source(end=6))


@pytest.mark.parametrize(
    ("original", "current", "message"),
    [
        (source(start=2), source(start=2), "missing initial Kafka offsets"),
        (source(), source(start=2), "retained offsets changed"),
        (source(), source(topic_id="new"), "source topic or retained offsets changed"),
        (source(), source(cleanup="compact"), "delete-only retention"),
        (source(), source(end=4), "end offset moved backwards"),
    ],
)
def test_replay_refuses_unverifiable_source(original, current, message):
    with pytest.raises(ValueError, match=message):
        replay.require_complete_input(original, current)


@pytest.mark.parametrize(
    "value",
    ["2020-02-30T10:00Z", "2020-01-02T24:00Z", "2020-01-02T10:00+00:00", "2020-01-02T10:00:00Z"],
)
def test_replay_rejects_invalid_utc_minute(value):
    with pytest.raises(argparse.ArgumentTypeError, match="use a UTC minute"):
        replay.utc_minute(value)


def test_replay_compares_a_half_open_utc_range(monkeypatch):
    monkeypatch.setattr(
        sys,
        "argv",
        [
            "replay.py",
            "compare",
            "replay_test",
            "--start",
            "2020-01-02T23:59Z",
            "--end",
            "2020-01-03T00:01Z",
        ],
    )
    sql = Mock(return_value="")
    monkeypatch.setattr(replay, "sql", sql)

    replay.main()

    sql.assert_called_once()
    query = sql.call_args.args[0]
    assert query.count("window_start >= '2020-01-02 23:59:00'") == 2
    assert query.count("window_start < '2020-01-03 00:01:00'") == 2


@pytest.mark.parametrize("end", [None, "2020-01-02T09:59Z", "2020-01-02T10:00Z"])
def test_replay_rejects_missing_or_nonincreasing_end(monkeypatch, capsys, end):
    args = ["replay.py", "compare", "replay_test", "--start", "2020-01-02T10:00Z"]
    if end is not None:
        args.extend(("--end", end))
    monkeypatch.setattr(sys, "argv", args)
    sql = Mock()
    monkeypatch.setattr(replay, "sql", sql)

    with pytest.raises(SystemExit) as failure:
        replay.main()

    assert failure.value.code == 2
    assert "supply an increasing --start and --end UTC interval" in capsys.readouterr().err
    sql.assert_not_called()
