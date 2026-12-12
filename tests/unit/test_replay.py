import pytest

from clickhouse.replay import require_complete_input


def source(start=0, end=5, topic_id="source", cleanup="delete"):
    return {
        "topic_id": topic_id,
        "earliest": {"0": start},
        "latest": {"0": end},
        "cleanup": cleanup,
    }


def test_replay_accepts_full_source_with_additional_new_records():
    require_complete_input(source(), source(end=6))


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
        require_complete_input(original, current)
