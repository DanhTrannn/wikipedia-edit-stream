from io import BytesIO
import traceback
from unittest.mock import MagicMock, Mock, call
from urllib.error import HTTPError
from urllib.request import Request

import pytest

import http_insert


@pytest.fixture
def request_to_clickhouse():
    return Request(
        "http://clickhouse:8123/",
        data=b"private-request-body",
        headers={"Authorization": "private-credential"},
    )


@pytest.mark.parametrize("status", [429, 503, None], ids=["429", "503", "timeout"])
def test_transient_insert_error_retries_then_reads_response(
    monkeypatch, request_to_clickhouse, status
):
    error = TimeoutError("temporary timeout")
    if status is not None:
        error = HTTPError(request_to_clickhouse.full_url, status, "temporary", {}, BytesIO())
    response = MagicMock()
    send = Mock(side_effect=[error, response])
    sleep = Mock()
    on_retry = Mock()
    monkeypatch.setattr(http_insert, "urlopen", send)
    monkeypatch.setattr(http_insert.time, "sleep", sleep)

    http_insert.insert_with_retry(request_to_clickhouse, "wiki_events", on_retry)

    assert send.call_args_list == [call(request_to_clickhouse, timeout=5)] * 2
    response.__enter__.return_value.read.assert_called_once_with()
    sleep.assert_called_once_with(1)
    on_retry.assert_called_once_with()


@pytest.mark.parametrize(
    ("status", "code", "diagnostic"),
    [
        (400, "27", "HTTP 400, ClickHouse code 27"),
        (403, "private-header", "HTTP 403"),
    ],
)
def test_permanent_insert_error_stops_without_exposing_payload(
    monkeypatch, request_to_clickhouse, status, code, diagnostic
):
    body = BytesIO(b"private-response-body")
    error = HTTPError(
        request_to_clickhouse.full_url,
        status,
        "private-reason",
        {"X-ClickHouse-Exception-Code": code},
        body,
    )
    send = Mock(side_effect=error)
    sleep = Mock()
    on_retry = Mock()
    monkeypatch.setattr(http_insert, "urlopen", send)
    monkeypatch.setattr(http_insert.time, "sleep", sleep)

    with pytest.raises(RuntimeError) as failure:
        http_insert.insert_with_retry(request_to_clickhouse, "wiki_events", on_retry)

    assert str(failure.value) == f"ClickHouse wiki_events insert rejected ({diagnostic})"
    assert "private-" not in "".join(traceback.format_exception(failure.value))
    assert body.closed
    send.assert_called_once_with(request_to_clickhouse, timeout=5)
    sleep.assert_not_called()
    on_retry.assert_not_called()


def test_insert_retry_budget_is_bounded(monkeypatch, request_to_clickhouse):
    send = Mock(side_effect=TimeoutError("private-timeout"))
    sleep = Mock()
    on_retry = Mock()
    monkeypatch.setattr(http_insert, "urlopen", send)
    monkeypatch.setattr(http_insert.time, "sleep", sleep)

    with pytest.raises(RuntimeError, match=r"insert retries exhausted \(TimeoutError\)") as failure:
        http_insert.insert_with_retry(request_to_clickhouse, "wiki_events", on_retry)

    assert "private-timeout" not in "".join(traceback.format_exception(failure.value))
    assert send.call_count == 8
    assert sleep.call_args_list == [call(delay) for delay in (1, 2, 4, 4, 4, 4, 4)]
    assert on_retry.call_count == 7
