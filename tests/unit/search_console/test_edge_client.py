"""Edge cases of the Search Console HTTP client: pagination boundaries, bounded retry on 429/5xx and
connection errors only, auth errors surfaced at once, and a fresh token per request."""

from __future__ import annotations

import json
from collections.abc import Iterator
from datetime import date
from typing import Any

import pytest
import requests
import responses

from omw.sources.search_console.client import (
    MAX_ROW_LIMIT,
    SearchConsoleAccessError,
    SearchConsoleClient,
    default_session,
)
from tests.unit.search_console.conftest import FIXTURES, SITE

URL = SearchConsoleClient.query_url(SITE)
DAY = date(2026, 10, 1)


def _client(row_limit: int = MAX_ROW_LIMIT, max_attempts: int = 3, token: Any = None) -> SearchConsoleClient:
    session = default_session(max_attempts=max_attempts, backoff_factor=0.0, timeout=5)
    return SearchConsoleClient(token or (lambda: "test-token"), session=session, row_limit=row_limit)


def _fixture(name: str) -> str:
    return (FIXTURES / f"{name}.json").read_text()


def _start_rows() -> list[int]:
    return [json.loads(call.request.body or "")["startRow"] for call in responses.calls]


def _rows_payload(*queries: str) -> str:
    return json.dumps(
        {
            "rows": [
                {"keys": ["2026-10-01", q], "clicks": 1, "impressions": 10, "ctr": 0.1, "position": 1.0}
                for q in queries
            ]
        }
    )


@responses.activate
def test_full_last_page_is_followed_by_one_empty_page_then_stops() -> None:
    """A page exactly ``rowLimit`` long cannot tell the client it was the last: it asks once more, gets an
    empty page and stops there."""
    responses.post(URL, body=_rows_payload("a", "b"), content_type="application/json")
    responses.post(URL, body=_rows_payload("c", "d"), content_type="application/json")
    responses.post(URL, body=_fixture("empty"), content_type="application/json")
    rows = list(_client(row_limit=2).query(SITE, DAY, DAY, ["date", "query"]))
    assert [row["keys"][1] for row in rows] == ["a", "b", "c", "d"]
    assert _start_rows() == [0, 2, 4]


@responses.activate
def test_explicit_empty_rows_list_ends_the_report() -> None:
    responses.post(URL, json={"rows": []})
    assert list(_client().query(SITE, DAY, DAY, ["date"])) == []
    assert len(responses.calls) == 1


@responses.activate
def test_three_pages_advance_start_row_by_page_length() -> None:
    responses.post(URL, body=_rows_payload("a", "b", "c"), content_type="application/json")
    responses.post(URL, body=_rows_payload("d", "e", "f"), content_type="application/json")
    responses.post(URL, body=_rows_payload("g"), content_type="application/json")
    rows = list(_client(row_limit=3).query(SITE, DAY, DAY, ["date", "query"]))
    assert [row["keys"][1] for row in rows] == list("abcdefg")
    assert _start_rows() == [0, 3, 6]
    assert all(json.loads(c.request.body or "")["rowLimit"] == 3 for c in responses.calls)


@responses.activate
def test_rate_limit_mid_pagination_retries_the_same_page() -> None:
    """A 429 on page two retries page two; it neither restarts at row 0 nor skips ahead."""
    responses.post(URL, body=_fixture("page_1"), content_type="application/json")
    responses.post(URL, body=_fixture("rate_limited"), status=429, content_type="application/json")
    responses.post(URL, body=_fixture("page_2"), content_type="application/json")
    rows = list(_client(row_limit=2).query(SITE, DAY, DAY, ["date", "query"]))
    assert [row["keys"][1] for row in rows] == ["a", "b", "c"]
    assert _start_rows() == [0, 2, 2]


@pytest.mark.parametrize("status", [500, 502, 503, 504])
@responses.activate
def test_server_error_is_retried_then_succeeds(status: int) -> None:
    responses.post(URL, json={"error": {"code": status}}, status=status)
    responses.post(URL, body=_fixture("page_2"), content_type="application/json")
    rows = list(_client().query(SITE, DAY, DAY, ["date", "query"]))
    assert len(rows) == 1
    assert [c.response.status_code for c in responses.calls] == [status, 200]  # type: ignore[union-attr]


@responses.activate
def test_server_error_retry_is_bounded() -> None:
    for _ in range(5):
        responses.post(URL, json={"error": {"code": 503}}, status=503)
    with pytest.raises(requests.HTTPError):
        list(_client(max_attempts=3).query(SITE, DAY, DAY, ["date"]))
    assert len(responses.calls) == 3


@responses.activate
def test_connection_error_is_retried() -> None:
    responses.post(URL, body=requests.ConnectionError("connection reset"))
    responses.post(URL, body=_fixture("page_2"), content_type="application/json")
    assert len(list(_client().query(SITE, DAY, DAY, ["date", "query"]))) == 1
    assert len(responses.calls) == 2


@responses.activate
def test_unauthorized_is_not_retried_and_is_a_permission_error() -> None:
    responses.post(URL, json={"error": {"code": 401, "status": "UNAUTHENTICATED"}}, status=401)
    with pytest.raises(PermissionError) as raised:
        list(_client().query(SITE, DAY, DAY, ["date"]))
    assert isinstance(raised.value, SearchConsoleAccessError)
    assert "401" in str(raised.value) and SITE in str(raised.value)
    assert len(responses.calls) == 1


@responses.activate
def test_bad_request_is_raised_without_retry() -> None:
    """A 400 (an invalid dimension, a date outside retention) is a caller error: retrying cannot fix it."""
    responses.post(URL, json={"error": {"code": 400, "status": "INVALID_ARGUMENT"}}, status=400)
    with pytest.raises(requests.HTTPError):
        list(_client().query(SITE, DAY, DAY, ["date"]))
    assert len(responses.calls) == 1


@responses.activate
def test_auth_error_on_a_later_page_stops_the_report() -> None:
    responses.post(URL, body=_fixture("page_1"), content_type="application/json")
    responses.post(URL, body=_fixture("forbidden"), status=403, content_type="application/json")
    with pytest.raises(SearchConsoleAccessError):
        list(_client(row_limit=2).query(SITE, DAY, DAY, ["date", "query"]))
    assert len(responses.calls) == 2


@responses.activate
def test_token_is_asked_for_on_every_request() -> None:
    """The provider refreshes an expiring token, so each page must ask it again rather than reuse one."""

    def tokens() -> Iterator[str]:
        n = 0
        while True:
            n += 1
            yield f"token-{n}"

    sequence = tokens()
    responses.post(URL, body=_fixture("page_1"), content_type="application/json")
    responses.post(URL, body=_fixture("page_2"), content_type="application/json")
    list(_client(row_limit=2, token=lambda: next(sequence)).query(SITE, DAY, DAY, ["date", "query"]))
    assert [c.request.headers["Authorization"] for c in responses.calls] == [
        "Bearer token-1",
        "Bearer token-2",
    ]


@responses.activate
def test_request_body_carries_search_type_data_state_and_inclusive_dates() -> None:
    responses.post(URL, body=_fixture("empty"), content_type="application/json")
    list(
        _client().query(
            SITE, date(2026, 9, 28), date(2026, 10, 7), ["date", "device"], "discover", data_state="final"
        )
    )
    body = json.loads(responses.calls[0].request.body or "")
    assert body["startDate"] == "2026-09-28" and body["endDate"] == "2026-10-07"
    assert body["searchType"] == "discover" and body["dataState"] == "final"
    assert body["dimensions"] == ["date", "device"]


def test_url_prefix_property_with_path_and_unicode_is_fully_encoded() -> None:
    url = SearchConsoleClient.query_url("https://例え.test/blog/?a=1&b=2")
    segment = url.split("/sites/", 1)[1].split("/searchAnalytics", 1)[0]
    assert "/" not in segment and "?" not in segment and "&" not in segment
    assert requests.utils.unquote(segment) == "https://例え.test/blog/?a=1&b=2"


@pytest.mark.parametrize("row_limit", [0, -1])
def test_row_limit_below_one_is_rejected(row_limit: int) -> None:
    with pytest.raises(ValueError):
        SearchConsoleClient(lambda: "t", session=requests.Session(), row_limit=row_limit)


def test_row_limit_at_the_api_maximum_is_accepted() -> None:
    SearchConsoleClient(lambda: "t", session=requests.Session(), row_limit=MAX_ROW_LIMIT)
