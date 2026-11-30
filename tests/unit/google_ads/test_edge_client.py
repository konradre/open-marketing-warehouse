"""Edge cases of the searchStream client: stream chunks, bounded retries, auth errors, OAuth tokens.

Every response is synthetic and served by ``responses``; nothing leaves the process.
"""

from __future__ import annotations

import json
from typing import Any

import pytest
import requests
import responses

from omw.sources.google_ads.client import (
    TOKEN_URI,
    GoogleAdsClient,
    GoogleAdsQueryError,
    default_session,
    oauth_token_provider,
)
from tests.unit.google_ads.conftest import CUSTOMER

QUERY = "SELECT campaign.id FROM campaign"
FAILURE_TYPE = "type.googleapis.com/google.ads.googleads.v22.errors.GoogleAdsFailure"
ATTEMPTS = 3


def _client(token: Any = None) -> GoogleAdsClient:
    session = default_session(max_attempts=ATTEMPTS, backoff_factor=0.0, timeout=5)
    return GoogleAdsClient(token or (lambda: "test-token"), "dev-token", None, session=session)


URL = _client().search_stream_url(CUSTOMER)


def _row(campaign_id: str, day: str = "2026-10-01") -> dict[str, Any]:
    return {
        "customer": {"id": CUSTOMER, "currencyCode": "EUR"},
        "campaign": {"id": campaign_id},
        "segments": {"date": day},
        "metrics": {"costMicros": "1000000"},
    }


def _error(code: int, status: str, message: str, error_code: dict[str, str] | None = None) -> dict[str, Any]:
    error: dict[str, Any] = {"code": code, "message": message, "status": status}
    if error_code is not None:
        error["details"] = [
            {"@type": FAILURE_TYPE, "errors": [{"errorCode": error_code, "message": message}]}
        ]
    return {"error": error}


# --- pagination: a stream is a list of chunks -------------------------------------------------------


@responses.activate
def test_chunks_with_an_empty_middle_chunk_and_a_short_last_chunk_are_joined_in_order() -> None:
    """searchStream sends up to 10 000 rows per chunk. A chunk with only a field mask (no ``results``) is an
    empty page; the last chunk is short. Every row of every chunk comes back, in stream order."""
    body = [
        {"results": [_row("1"), _row("2"), _row("3")], "fieldMask": "campaign.id"},
        {"fieldMask": "campaign.id", "requestId": "req-1"},
        {"results": [], "fieldMask": "campaign.id"},
        {"results": [_row("4")], "requestId": "req-1"},
    ]
    responses.post(URL, json=body)
    rows = _client().search_stream(CUSTOMER, QUERY)
    assert [r["campaign"]["id"] for r in rows] == ["1", "2", "3", "4"]
    assert len(responses.calls) == 1


@responses.activate
def test_an_empty_array_is_no_rows() -> None:
    responses.post(URL, json=[])
    assert _client().search_stream(CUSTOMER, QUERY) == []


@responses.activate
def test_a_single_chunk_object_instead_of_an_array_is_read_as_one_chunk() -> None:
    responses.post(URL, json={"results": [_row("1"), _row("2")]})
    assert [r["campaign"]["id"] for r in _client().search_stream(CUSTOMER, QUERY)] == ["1", "2"]


@responses.activate
def test_an_error_in_the_last_chunk_discards_every_earlier_chunk() -> None:
    body = [{"results": [_row("1")]}, {"results": [_row("2")]}, _error(500, "INTERNAL", "Internal error.")]
    responses.post(URL, json=body)
    with pytest.raises(GoogleAdsQueryError, match="Internal error") as info:
        _client().search_stream(CUSTOMER, QUERY)
    assert info.value.status == 500


@responses.activate
def test_an_empty_body_with_status_200_is_a_failed_query_not_an_empty_answer() -> None:
    """An empty body is not "no rows": a slice must never be replaced with nothing because a proxy cut it."""
    responses.post(URL, body="", status=200, content_type="application/json")
    with pytest.raises(GoogleAdsQueryError, match="response is not JSON"):
        _client().search_stream(CUSTOMER, QUERY)


# --- bounded retry on 429 / 5xx; never on auth ------------------------------------------------------


@responses.activate
def test_a_server_error_is_retried_then_succeeds() -> None:
    responses.post(URL, json=_error(500, "INTERNAL", "Internal error encountered."), status=500)
    responses.post(URL, json=[{"results": [_row("1")]}])
    rows = _client().search_stream(CUSTOMER, QUERY)
    assert len(rows) == 1 and len(responses.calls) == 2


@responses.activate
def test_a_persistent_server_error_gives_up_after_the_attempt_budget() -> None:
    for _ in range(ATTEMPTS + 2):
        responses.post(
            URL, json=_error(503, "UNAVAILABLE", "The service is currently unavailable."), status=503
        )
    with pytest.raises(GoogleAdsQueryError, match="HTTP 503") as info:
        _client().search_stream(CUSTOMER, QUERY)
    assert info.value.status == 503 and info.value.customer_id == CUSTOMER
    assert len(responses.calls) == ATTEMPTS  # bounded: never more than the configured attempts


@responses.activate
def test_a_connection_error_is_retried_a_bounded_number_of_times() -> None:
    for _ in range(ATTEMPTS + 2):
        responses.post(URL, body=requests.ConnectionError("connection reset"))
    with pytest.raises(requests.ConnectionError):
        _client().search_stream(CUSTOMER, QUERY)
    assert len(responses.calls) == ATTEMPTS


@responses.activate
@pytest.mark.parametrize(
    ("status", "grpc_status", "error_code"),
    [
        (401, "UNAUTHENTICATED", {"authenticationError": "OAUTH_TOKEN_EXPIRED"}),
        (403, "PERMISSION_DENIED", {"authorizationError": "DEVELOPER_TOKEN_NOT_APPROVED"}),
        (403, "PERMISSION_DENIED", {"authorizationError": "USER_PERMISSION_DENIED"}),
    ],
)
def test_an_auth_error_is_surfaced_and_never_retried(
    status: int, grpc_status: str, error_code: dict[str, str]
) -> None:
    for _ in range(ATTEMPTS):
        responses.post(
            URL, json=_error(status, grpc_status, "Request is not authorized.", error_code), status=status
        )
    with pytest.raises(GoogleAdsQueryError) as info:
        _client().search_stream(CUSTOMER, QUERY)
    kind, code = next(iter(error_code.items()))
    assert f"{kind}={code}" in str(info.value)
    assert info.value.status == status and info.value.errors[0]["errorCode"] == error_code
    assert len(responses.calls) == 1


@responses.activate
def test_an_error_without_google_ads_failure_details_still_names_status_and_message() -> None:
    responses.post(
        URL, json=_error(403, "PERMISSION_DENIED", "The caller does not have permission"), status=403
    )
    with pytest.raises(GoogleAdsQueryError) as info:
        _client().search_stream(CUSTOMER, QUERY)
    text = str(info.value)
    assert "HTTP 403" in text and "The caller does not have permission" in text and "no error details" in text
    assert info.value.errors == [] and len(responses.calls) == 1


@pytest.mark.xfail(
    strict=True,
    reason="BUG: a 4xx searchStream error wrapped in the stream's JSON array loses Google's message and code",
)
@responses.activate
def test_a_refused_query_answered_as_a_one_chunk_array_keeps_googles_error_code() -> None:
    """searchStream is a streaming method: its REST body is a JSON array, and an error raised before the
    first chunk arrives as ``[{"error": {...}}]`` with the 4xx status. The client promises that 4xx carry
    Google's ``GoogleAdsFailure`` details into ``GoogleAdsQueryError``, whatever the wrapping."""
    error = _error(
        400,
        "INVALID_ARGUMENT",
        "Request contains an invalid argument.",
        {"authorizationError": "CUSTOMER_NOT_ENABLED"},
    )
    responses.post(URL, json=[error], status=400)
    with pytest.raises(GoogleAdsQueryError) as info:
        _client().search_stream(CUSTOMER, QUERY)
    assert "authorizationError=CUSTOMER_NOT_ENABLED" in str(info.value)
    assert "Request contains an invalid argument." in str(info.value)
    assert info.value.errors and info.value.status == 400
    assert len(responses.calls) == 1


# --- headers --------------------------------------------------------------------------------------------


@responses.activate
def test_every_request_asks_the_provider_for_a_current_token() -> None:
    """The token provider refreshes expired tokens; the client must not cache the first one it was given."""
    tokens = iter(["token-1", "token-2"])
    client = _client(lambda: next(tokens))
    responses.post(URL, json=[])
    responses.post(URL, json=[])
    client.search_stream(CUSTOMER, QUERY)
    client.search_stream(CUSTOMER, QUERY)
    sent = [call.request.headers["Authorization"] for call in responses.calls]
    assert sent == ["Bearer token-1", "Bearer token-2"]
    assert "login-customer-id" not in responses.calls[0].request.headers
    assert json.loads(responses.calls[0].request.body or "") == {"query": QUERY}


def test_an_empty_login_customer_id_sends_no_header() -> None:
    client = GoogleAdsClient(lambda: "t", "dev", "", session=requests.Session())
    assert "login-customer-id" not in client.headers()


# --- OAuth refresh-token provider -----------------------------------------------------------------------


@responses.activate
def test_the_oauth_provider_refreshes_once_and_reuses_a_valid_token() -> None:
    responses.post(
        TOKEN_URI, json={"access_token": "synthetic-access-token", "expires_in": 3600, "token_type": "Bearer"}
    )
    token = oauth_token_provider("client-id", "client-secret", "refresh-token")
    assert token() == "synthetic-access-token"
    assert token() == "synthetic-access-token"
    assert len(responses.calls) == 1


@responses.activate
def test_a_revoked_refresh_token_is_surfaced_and_not_retried() -> None:
    from google.auth.exceptions import RefreshError

    for _ in range(3):
        responses.post(
            TOKEN_URI,
            json={"error": "invalid_grant", "error_description": "Token has been expired or revoked."},
            status=400,
        )
    token = oauth_token_provider("client-id", "client-secret", "refresh-token")
    with pytest.raises(RefreshError, match="invalid_grant"):
        token()
    assert len(responses.calls) == 1
