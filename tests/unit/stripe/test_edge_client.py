"""Stripe client edge cases: paging boundaries, bounded retries on 429/5xx only, auth errors surfaced once.

Synthetic responses through ``responses``; no network. Backoff is zero so retries do not sleep.
"""

from __future__ import annotations

import json
from typing import Any
from urllib.parse import parse_qs, urlsplit

import pytest
import requests
import responses

from omw.sources.stripe import StripeAccessError, StripeClient
from omw.sources.stripe.client import API_BASE, API_VERSION, PAGE_LIMIT, default_session

ATTEMPTS = 3
URL = f"{API_BASE}/invoices"


def _client(page_limit: int = PAGE_LIMIT) -> StripeClient:
    session = default_session(max_attempts=ATTEMPTS, backoff_factor=0.0, timeout=5)
    return StripeClient("rk_test_edge", session=session, page_limit=page_limit)


def _page(ids: list[str], has_more: bool) -> str:
    data = [{"id": i, "object": "invoice", "created": 1790816400 + n} for n, i in enumerate(ids)]
    return json.dumps({"object": "list", "url": "/v1/invoices", "has_more": has_more, "data": data})


def _ok(body: str) -> None:
    responses.get(URL, body=body, status=200, content_type="application/json")


def _error(status: int, message: str = "synthetic") -> None:
    body = json.dumps({"error": {"message": message, "type": "api_error"}})
    responses.get(URL, body=body, status=status, content_type="application/json")


def _query(call: Any) -> dict[str, list[str]]:
    return parse_qs(urlsplit(str(call.request.url)).query)


@responses.activate
def test_three_pages_follow_the_last_id_of_each_page_and_keep_the_callers_filters() -> None:
    _ok(_page(["in_A1", "in_A2"], has_more=True))
    _ok(_page(["in_B1", "in_B2"], has_more=True))
    _ok(_page(["in_C1"], has_more=False))  # the last page is short
    params = {"created[gte]": 1790000000, "status": "paid"}
    rows = list(_client(page_limit=2).list("invoices", params))
    assert [r["id"] for r in rows] == ["in_A1", "in_A2", "in_B1", "in_B2", "in_C1"]
    assert len(responses.calls) == 3
    queries = [_query(call) for call in responses.calls]
    assert [q.get("starting_after") for q in queries] == [None, ["in_A2"], ["in_B2"]]
    for q in queries:  # every page keeps the window and the page size
        assert q["limit"] == ["2"] and q["created[gte]"] == ["1790000000"] and q["status"] == ["paid"]
    assert params == {"created[gte]": 1790000000, "status": "paid"}  # the caller's dict is not mutated


@responses.activate
def test_an_empty_first_page_yields_nothing_after_one_request() -> None:
    _ok(_page([], has_more=False))
    assert list(_client().list("invoices")) == []
    assert len(responses.calls) == 1


@responses.activate
def test_has_more_on_an_empty_page_does_not_loop() -> None:
    """A page that claims more but carries no objects has no cursor to follow: stop, do not spin."""
    _ok(_page([], has_more=True))
    assert list(_client().list("invoices")) == []
    assert len(responses.calls) == 1


@responses.activate
def test_a_full_last_page_without_has_more_stops() -> None:
    _ok(_page(["in_A1", "in_A2"], has_more=False))
    assert [r["id"] for r in _client(page_limit=2).list("invoices")] == ["in_A1", "in_A2"]
    assert len(responses.calls) == 1


@responses.activate
def test_requests_pin_the_api_version_and_send_the_key_only_in_the_header() -> None:
    _ok(_page(["in_A1"], has_more=False))
    list(_client().list("invoices"))
    request = responses.calls[0].request
    assert request.headers["Stripe-Version"] == API_VERSION
    assert request.headers["Authorization"] == "Bearer rk_test_edge"
    assert "rk_test_edge" not in str(request.url)


@pytest.mark.parametrize("status", [429, 500, 502, 503])
@responses.activate
def test_rate_limits_and_server_errors_are_retried_then_succeed(status: int) -> None:
    _error(status)
    _ok(_page(["in_A1"], has_more=False))
    assert [r["id"] for r in _client().list("invoices")] == ["in_A1"]
    assert len(responses.calls) == 2


@pytest.mark.parametrize("status", [429, 503])
@responses.activate
def test_retries_are_bounded_and_the_last_error_is_raised(status: int) -> None:
    _error(status)  # responses repeats the last registered answer
    with pytest.raises(requests.HTTPError) as raised:
        list(_client().list("invoices"))
    assert raised.value.response is not None and raised.value.response.status_code == status
    assert len(responses.calls) == ATTEMPTS


@responses.activate
def test_a_dropped_connection_is_retried() -> None:
    responses.get(URL, body=requests.ConnectionError("synthetic reset"))
    _ok(_page(["in_A1"], has_more=False))
    assert [r["id"] for r in _client().list("invoices")] == ["in_A1"]
    assert len(responses.calls) == 2


@pytest.mark.parametrize("status", [401, 403])
@responses.activate
def test_an_auth_error_is_raised_once_and_never_retried(status: int) -> None:
    _error(status, "Invalid API Key provided: rk_test_****edge")
    _ok(_page(["in_A1"], has_more=False))  # would be served if the client retried
    with pytest.raises(StripeAccessError, match=f"HTTP {status}"):
        list(_client().list("invoices"))
    assert len(responses.calls) == 1


@pytest.mark.parametrize("status", [400, 404])
@responses.activate
def test_a_client_error_is_raised_once_and_not_mistaken_for_an_auth_error(status: int) -> None:
    _error(status)
    _ok(_page(["in_A1"], has_more=False))
    with pytest.raises(requests.HTTPError) as raised:
        list(_client().list("invoices"))
    assert not isinstance(raised.value, StripeAccessError)
    assert len(responses.calls) == 1


@responses.activate
def test_an_auth_error_on_a_later_page_surfaces_after_the_earlier_rows() -> None:
    """A key revoked mid-listing must fail the run, not end the listing quietly as if it were complete."""
    _ok(_page(["in_A1", "in_A2"], has_more=True))
    _error(401)
    seen: list[str] = []
    with pytest.raises(StripeAccessError):
        for row in _client(page_limit=2).list("invoices"):
            seen.append(row["id"])
    assert seen == ["in_A1", "in_A2"]
    assert len(responses.calls) == 2
