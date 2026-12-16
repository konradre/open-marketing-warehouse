"""GA4 client edge cases: paging boundaries, bounded retries on 429/5xx only, auth and request errors."""

from __future__ import annotations

import json
from datetime import date
from typing import Any

import pytest
import requests
import responses

from omw.sources.ga4 import METRICS, GA4AccessError, GA4Client, GA4PagingError
from omw.sources.ga4.client import MAX_LIMIT, default_session
from tests.unit.ga4.conftest import PROPERTY

URL = GA4Client.report_url(PROPERTY)
START, END = date(2026, 10, 1), date(2026, 10, 3)
DIMS = ["date", "sessionDefaultChannelGroup"]
ATTEMPTS = 3


def _client(limit: int = MAX_LIMIT, token: str = "tok") -> GA4Client:
    return GA4Client(
        lambda: token,
        session=default_session(max_attempts=ATTEMPTS, backoff_factor=0.0, timeout=5),
        limit=limit,
    )


def _row(day: str, channel: str, sessions: int = 1) -> dict[str, Any]:
    return {
        "dimensionValues": [{"value": day}, {"value": channel}],
        "metricValues": [{"value": str(sessions)} for _ in METRICS],
    }


def _page(rows: list[dict[str, Any]], row_count: int) -> dict[str, Any]:
    payload: dict[str, Any] = {"rowCount": row_count}
    if rows:
        payload["rows"] = rows
    return payload


def _pull(client: GA4Client) -> list[dict[str, Any]]:
    return list(client.run_report(PROPERTY, START, END, DIMS, METRICS))


def _offsets() -> list[int]:
    return [json.loads(c.request.body or "")["offset"] for c in responses.calls]


@responses.activate
def test_pages_ending_exactly_on_the_limit_stop_without_an_extra_request() -> None:
    rows = [_row("20261001", f"c{i}") for i in range(4)]
    responses.post(URL, json=_page(rows[:2], 4))
    responses.post(URL, json=_page(rows[2:], 4))
    assert _pull(_client(limit=2)) == rows
    assert _offsets() == [0, 2]


@responses.activate
def test_three_pages_with_a_short_last_page_yield_every_row_once_in_order() -> None:
    rows = [_row("20261001", f"c{i}") for i in range(5)]
    for chunk in (rows[0:2], rows[2:4], rows[4:5]):
        responses.post(URL, json=_page(chunk, 5))
    assert _pull(_client(limit=2)) == rows
    assert _offsets() == [0, 2, 4]
    assert all(json.loads(c.request.body or "")["limit"] == 2 for c in responses.calls)


@responses.activate
def test_an_empty_page_before_row_count_is_reached_raises() -> None:
    """Review T25: the page still counts five rows and returns none. Ending paging there passed a short
    answer for a complete one, and the slices clear the days it never reached."""
    rows = [_row("20261001", "a"), _row("20261001", "b")]
    responses.post(URL, json=_page(rows, 5))
    responses.post(URL, json=_page([], 5))
    with pytest.raises(GA4PagingError):
        _pull(_client(limit=2))
    assert len(responses.calls) == 2


@responses.activate
def test_a_report_with_no_rows_key_and_no_row_count_is_empty_after_one_request() -> None:
    responses.post(URL, json={"kind": "analyticsData#runReport"})
    assert _pull(_client()) == []
    assert len(responses.calls) == 1


@responses.activate
def test_request_body_never_asks_for_empty_rows_and_returns_quota() -> None:
    responses.post(URL, json={**_page([_row("20261001", "a")], 1), "propertyQuota": {"tokensPerDay": {}}})
    _pull(_client())
    body = json.loads(responses.calls[0].request.body or "")
    assert body["keepEmptyRows"] is False and body["returnPropertyQuota"] is True
    assert body["limit"] == MAX_LIMIT and body["offset"] == 0


@responses.activate
@pytest.mark.parametrize("status", [429, 500, 503])
def test_a_transient_status_is_retried_then_succeeds(status: int) -> None:
    responses.post(URL, json={"error": {"code": status}}, status=status)
    responses.post(URL, json=_page([_row("20261001", "a")], 1))
    assert len(_pull(_client())) == 1
    assert len(responses.calls) == 2


@responses.activate
def test_a_retried_page_mid_paging_repeats_the_same_offset() -> None:
    rows = [_row("20261001", f"c{i}") for i in range(3)]
    responses.post(URL, json=_page(rows[:2], 3))
    responses.post(URL, json={"error": {"code": 503}}, status=503)
    responses.post(URL, json=_page(rows[2:], 3))
    assert _pull(_client(limit=2)) == rows
    assert _offsets() == [0, 2, 2]


@responses.activate
@pytest.mark.parametrize("status", [429, 503])
def test_persistent_transient_errors_are_bounded_and_then_raise(status: int) -> None:
    responses.post(URL, json={"error": {"code": status}}, status=status)
    with pytest.raises(requests.HTTPError):
        _pull(_client())
    assert len(responses.calls) == ATTEMPTS


@responses.activate
def test_a_connection_error_is_retried() -> None:
    responses.post(URL, body=requests.ConnectionError("reset"))
    responses.post(URL, json=_page([_row("20261001", "a")], 1))
    assert len(_pull(_client())) == 1
    assert len(responses.calls) == 2


@responses.activate
@pytest.mark.parametrize("status", [401, 403])
def test_an_auth_error_is_never_retried_and_names_the_property(status: int) -> None:
    responses.post(URL, json={"error": {"code": status, "status": "PERMISSION_DENIED"}}, status=status)
    with pytest.raises(GA4AccessError, match=PROPERTY) as raised:
        _pull(_client(token="secret-token-value"))
    assert len(responses.calls) == 1
    assert str(status) in str(raised.value)
    assert "secret-token-value" not in str(raised.value)
    assert isinstance(raised.value, PermissionError)


@responses.activate
def test_an_auth_error_on_a_later_page_stops_paging() -> None:
    responses.post(URL, json=_page([_row("20261001", "a"), _row("20261001", "b")], 3))
    responses.post(URL, json={"error": {"code": 403}}, status=403)
    with pytest.raises(GA4AccessError):
        _pull(_client(limit=2))
    assert len(responses.calls) == 2


@responses.activate
def test_a_bad_request_is_raised_and_not_retried() -> None:
    responses.post(URL, json={"error": {"code": 400, "status": "INVALID_ARGUMENT"}}, status=400)
    with pytest.raises(requests.HTTPError):
        _pull(_client())
    assert len(responses.calls) == 1


@responses.activate
def test_the_token_is_asked_for_on_every_page() -> None:
    tokens = iter(["t1", "t2"])
    client = GA4Client(
        lambda: next(tokens), session=default_session(max_attempts=1, backoff_factor=0.0), limit=1
    )
    responses.post(URL, json=_page([_row("20261001", "a")], 2))
    responses.post(URL, json=_page([_row("20261001", "b")], 2))
    list(client.run_report(PROPERTY, START, END, DIMS, METRICS))
    assert [c.request.headers["Authorization"] for c in responses.calls] == ["Bearer t1", "Bearer t2"]


@pytest.mark.parametrize("limit", [0, -1, MAX_LIMIT + 1])
def test_a_limit_outside_the_api_range_is_refused(limit: int) -> None:
    with pytest.raises(ValueError, match="limit"):
        GA4Client(lambda: "tok", limit=limit)


def test_report_url_accepts_both_property_forms() -> None:
    assert GA4Client.report_url("properties/42") == GA4Client.report_url("42")
    assert GA4Client.report_url("42").endswith("/properties/42:runReport")
