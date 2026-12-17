"""Round-2 edge cases of the Search Console client: retry on timeouts, retry followed by an auth error,
a failing token provider, hostile response bodies and pages that ignore ``rowLimit``. Round 1
(``test_edge_client.py``) covers the plain pagination and retry boundaries."""

from __future__ import annotations

import json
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
from tests.unit.search_console.conftest import SITE

URL = SearchConsoleClient.query_url(SITE)
DAY = date(2026, 10, 1)


def _client(row_limit: int = MAX_ROW_LIMIT, max_attempts: int = 3, token: Any = None) -> SearchConsoleClient:
    session = default_session(max_attempts=max_attempts, backoff_factor=0.0, timeout=5)
    return SearchConsoleClient(token or (lambda: "test-token"), session=session, row_limit=row_limit)


def _page(*queries: str) -> dict[str, Any]:
    return {
        "rows": [
            {"keys": ["2026-10-01", q], "clicks": 1, "impressions": 10, "ctr": 0.1, "position": 1.0}
            for q in queries
        ]
    }


def _start_rows() -> list[int]:
    return [json.loads(call.request.body or "")["startRow"] for call in responses.calls]


@responses.activate
def test_read_timeout_is_retried_like_a_connection_error() -> None:
    responses.post(URL, body=requests.ReadTimeout("read timed out"))
    responses.post(URL, json=_page("a"))
    rows = list(_client().query(SITE, DAY, DAY, ["date", "query"]))
    assert [row["keys"][1] for row in rows] == ["a"]
    assert len(responses.calls) == 2


@responses.activate
def test_rate_limit_retry_is_bounded() -> None:
    for _ in range(5):
        responses.post(URL, json={"error": {"code": 429}}, status=429)
    with pytest.raises(requests.HTTPError):
        list(_client(max_attempts=3).query(SITE, DAY, DAY, ["date"]))
    assert len(responses.calls) == 3


@responses.activate
def test_rate_limit_then_forbidden_surfaces_the_access_error_without_more_retries() -> None:
    """The retry loop must hand a 403 it meets after a 429 straight to the caller, not retry it away."""
    responses.post(URL, json={"error": {"code": 429}}, status=429)
    responses.post(URL, json={"error": {"code": 403, "status": "PERMISSION_DENIED"}}, status=403)
    responses.post(URL, json=_page("never"))
    with pytest.raises(SearchConsoleAccessError):
        list(_client(max_attempts=5).query(SITE, DAY, DAY, ["date"]))
    assert len(responses.calls) == 2


@responses.activate
def test_a_failing_token_provider_sends_no_request() -> None:
    def broken() -> str:
        raise RuntimeError("key file unreadable")

    responses.post(URL, json=_page("a"))
    with pytest.raises(RuntimeError, match="key file"):
        list(_client(token=broken).query(SITE, DAY, DAY, ["date"]))
    assert len(responses.calls) == 0


@responses.activate
def test_access_error_quotes_at_most_300_characters_of_a_hostile_body() -> None:
    body = "<html>" + "x" * 10_000 + "SECRET-TAIL</html>"
    responses.post(URL, body=body, status=403, content_type="text/html")
    with pytest.raises(SearchConsoleAccessError) as raised:
        list(_client().query(SITE, DAY, DAY, ["date"]))
    message = str(raised.value)
    assert "SECRET-TAIL" not in message
    assert message.endswith(body[:300])


@responses.activate
def test_non_json_success_body_raises_instead_of_ending_the_report_quietly() -> None:
    """A proxy's HTML page with HTTP 200 must not read as an empty, complete report."""
    responses.post(URL, body="<html>captive portal</html>", status=200, content_type="text/html")
    with pytest.raises(ValueError):
        list(_client().query(SITE, DAY, DAY, ["date"]))


@responses.activate
def test_a_page_longer_than_row_limit_advances_start_row_by_what_came_back() -> None:
    """A server that ignores ``rowLimit`` must not make the client skip or repeat rows."""
    responses.post(URL, json=_page("a", "b", "c"))
    responses.post(URL, json=_page("d"))
    rows = list(_client(row_limit=2).query(SITE, DAY, DAY, ["date", "query"]))
    assert [row["keys"][1] for row in rows] == ["a", "b", "c", "d"]
    assert _start_rows() == [0, 3]


@responses.activate
def test_pages_already_yielded_stay_yielded_when_a_later_page_fails() -> None:
    """The client streams: a failure on page two raises after page one's rows, so the caller (dlt extract)
    sees the error and must drop the partial window rather than load it."""
    responses.post(URL, json=_page("a", "b"))
    for _ in range(3):
        responses.post(URL, json={"error": {"code": 503}}, status=503)
    seen: list[str] = []
    with pytest.raises(requests.HTTPError):
        for row in _client(row_limit=2, max_attempts=3).query(SITE, DAY, DAY, ["date", "query"]):
            seen.append(row["keys"][1])
    assert seen == ["a", "b"]
    assert _start_rows() == [0, 2, 2, 2]


@responses.activate
def test_each_query_starts_pagination_from_row_zero() -> None:
    """Two reports through one client do not share a page cursor."""
    responses.post(URL, json=_page("a", "b"))
    responses.post(URL, json=_page("c"))
    responses.post(URL, json=_page("d"))
    client = _client(row_limit=2)
    assert len(list(client.query(SITE, DAY, DAY, ["date", "query"]))) == 3
    assert len(list(client.query(SITE, DAY, DAY, ["date", "query"]))) == 1
    assert _start_rows() == [0, 2, 0]
