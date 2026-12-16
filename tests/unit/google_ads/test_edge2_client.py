"""Round 2: the searchStream client against hostile bodies, and the round-1 fix (a 4xx error wrapped in the
stream array) under the shapes Google really sends: several details, other error types first, other API
versions, 5xx after retries.

Every response is synthetic and served by ``responses``; nothing leaves the process.
"""

from __future__ import annotations

from typing import Any

import pytest
import responses

from omw.sources.google_ads.client import GoogleAdsClient, GoogleAdsQueryError, default_session
from tests.unit.google_ads.conftest import CUSTOMER

QUERY = "SELECT campaign.id FROM campaign"
ATTEMPTS = 3


def _client() -> GoogleAdsClient:
    session = default_session(max_attempts=ATTEMPTS, backoff_factor=0.0, timeout=5)
    return GoogleAdsClient(lambda: "test-token", "dev-token", None, session=session)


URL = _client().search_stream_url(CUSTOMER)


def _failure(version: str, *codes: dict[str, str]) -> dict[str, Any]:
    return {
        "@type": f"type.googleapis.com/google.ads.googleads.{version}.errors.GoogleAdsFailure",
        "errors": [{"errorCode": code, "message": f"{code}"} for code in codes],
        "requestId": "synthetic-request",
    }


def _error(code: int, message: str, details: list[dict[str, Any]]) -> dict[str, Any]:
    return {"error": {"code": code, "message": message, "status": "INVALID_ARGUMENT", "details": details}}


# --- the round-1 fix: Google's error survives the stream-array wrapping ----------------------------------


@responses.activate
def test_a_wrapped_4xx_with_rows_before_the_error_chunk_still_names_googles_error() -> None:
    """The fix picks the chunk that carries ``error``, not the first chunk of the array."""
    body = [
        {"results": [{"campaign": {"id": "1"}}], "fieldMask": "campaign.id"},
        _error(
            400, "Query is invalid.", [_failure("v22", {"queryError": "PROHIBITED_FIELD_IN_SELECT_CLAUSE"})]
        ),
    ]
    responses.post(URL, json=body, status=400)
    with pytest.raises(GoogleAdsQueryError) as info:
        _client().search_stream(CUSTOMER, QUERY)
    assert "queryError=PROHIBITED_FIELD_IN_SELECT_CLAUSE" in str(info.value)
    assert "Query is invalid." in str(info.value) and info.value.status == 400


@responses.activate
def test_a_wrapped_4xx_finds_the_failure_after_other_detail_types() -> None:
    """``details`` often lead with ``google.rpc.ErrorInfo`` or ``RequestInfo``; the ``GoogleAdsFailure`` comes
    later and still names the codes."""
    details = [
        {"@type": "type.googleapis.com/google.rpc.ErrorInfo", "reason": "SERVICE_DISABLED"},
        {"@type": "type.googleapis.com/google.rpc.RequestInfo", "requestId": "synthetic-request"},
        _failure("v22", {"authorizationError": "USER_PERMISSION_DENIED"}),
    ]
    responses.post(URL, json=[_error(403, "The caller does not have permission", details)], status=403)
    with pytest.raises(GoogleAdsQueryError) as info:
        _client().search_stream(CUSTOMER, QUERY)
    assert "authorizationError=USER_PERMISSION_DENIED" in str(info.value)
    assert info.value.errors == details[2]["errors"]


@responses.activate
def test_every_error_of_a_failure_is_named_in_order() -> None:
    failure = _failure(
        "v22", {"queryError": "BAD_FIELD_NAME"}, {"fieldError": "REQUIRED"}, {"requestError": "INVALID_INPUT"}
    )
    responses.post(URL, json=[_error(400, "Request contains an invalid argument.", [failure])], status=400)
    with pytest.raises(GoogleAdsQueryError) as info:
        _client().search_stream(CUSTOMER, QUERY)
    assert "[queryError=BAD_FIELD_NAME, fieldError=REQUIRED, requestError=INVALID_INPUT]" in str(info.value)
    assert len(info.value.errors) == 3


@responses.activate
@pytest.mark.parametrize("version", ["v21", "v22", "v23"])
def test_a_failure_typed_for_another_api_version_is_still_read(version: str) -> None:
    """``api_version`` is configurable and Google may answer with another version's type URL."""
    failure = _failure(version, {"authenticationError": "NOT_ADS_USER"})
    responses.post(URL, json=[_error(401, "Not an Ads user.", [failure])], status=401)
    with pytest.raises(GoogleAdsQueryError, match="authenticationError=NOT_ADS_USER"):
        _client().search_stream(CUSTOMER, QUERY)


@responses.activate
def test_the_first_of_several_error_chunks_is_the_one_reported() -> None:
    body = [
        _error(400, "first", [_failure("v22", {"queryError": "FIRST"})]),
        _error(400, "second", [_failure("v22", {"queryError": "SECOND"})]),
    ]
    responses.post(URL, json=body, status=400)
    with pytest.raises(GoogleAdsQueryError) as info:
        _client().search_stream(CUSTOMER, QUERY)
    assert "queryError=FIRST" in str(info.value) and "SECOND" not in str(info.value)


@responses.activate
def test_a_wrapped_5xx_is_retried_and_after_the_budget_keeps_googles_message() -> None:
    body = [
        {"error": {"code": 503, "message": "The service is currently unavailable.", "status": "UNAVAILABLE"}}
    ]
    for _ in range(ATTEMPTS):
        responses.post(URL, json=body, status=503)
    with pytest.raises(GoogleAdsQueryError) as info:
        _client().search_stream(CUSTOMER, QUERY)
    assert "The service is currently unavailable." in str(info.value) and info.value.status == 503
    assert len(responses.calls) == ATTEMPTS


@responses.activate
def test_a_wrapped_429_is_retried_then_the_rows_come_back() -> None:
    responses.post(URL, json=[{"error": {"code": 429, "message": "Too many requests."}}], status=429)
    responses.post(URL, json=[{"results": [{"campaign": {"id": "7"}}]}])
    assert _client().search_stream(CUSTOMER, QUERY) == [{"campaign": {"id": "7"}}]
    assert len(responses.calls) == 2


@responses.activate
def test_a_4xx_body_without_any_error_chunk_keeps_the_status_and_a_bounded_message() -> None:
    responses.post(URL, json=[{"results": []} for _ in range(200)], status=400)
    with pytest.raises(GoogleAdsQueryError) as info:
        _client().search_stream(CUSTOMER, QUERY)
    assert info.value.status == 400 and info.value.errors == []
    assert len(str(info.value)) < 600  # the raw body is cut, never dumped whole into the log


# --- large and odd row payloads --------------------------------------------------------------------------


@responses.activate
def test_a_large_stream_of_many_chunks_keeps_every_row_in_order() -> None:
    """searchStream splits big answers into chunks of up to 10 000 rows; nothing is dropped at chunk edges."""
    chunks = [
        {"results": [{"campaign": {"id": str(c * 10_000 + i)}} for i in range(10_000)]} for c in range(5)
    ]
    chunks.append({"results": [{"campaign": {"id": "50000"}}]})
    responses.post(URL, json=chunks)
    rows = _client().search_stream(CUSTOMER, QUERY)
    assert len(rows) == 50_001
    assert [r["campaign"]["id"] for r in rows[9_999:10_001]] == ["9999", "10000"]
    assert rows[-1]["campaign"]["id"] == "50000"


@responses.activate
def test_the_query_text_is_sent_verbatim_even_with_quotes_and_unicode() -> None:
    query = "SELECT campaign.id FROM campaign WHERE campaign.name = 'Ünïcødé \"x\" – 日本'"
    responses.post(URL, json=[])
    _client().search_stream(CUSTOMER, query)
    import json

    assert json.loads(responses.calls[0].request.body or "") == {"query": query}


# --- hostile bodies with status 200 ----------------------------------------------------------------------


@pytest.mark.xfail(
    strict=True,
    reason="BUG: a 200 body that is not a stream (JSON string, number, null, non-object chunks) reads as "
    "no rows "
    "or crashes with TypeError instead of a GoogleAdsQueryError",
)
@responses.activate
@pytest.mark.parametrize("body", ['"ok"', '[1, "x"]', "null", "42", "true", '[{"results": null}]'])
def test_a_200_body_that_is_not_a_stream_is_a_failed_query(body: str) -> None:
    """The round-1 rule, an empty body is a failed query and not an empty answer, holds for any body that is
    not an array of chunk objects: a proxy page, a JSON scalar, chunks that are not objects. ``"ok"`` and
    ``[1, "x"]`` today return ``[]``, which the run loads as a customer with no spend."""
    responses.post(URL, body=body, status=200, content_type="application/json")
    with pytest.raises(GoogleAdsQueryError) as info:
        _client().search_stream(CUSTOMER, QUERY)
    assert info.value.status == 200 and info.value.customer_id == CUSTOMER


@pytest.mark.xfail(
    strict=True,
    reason="BUG: a chunk whose results is an object, not a list, extends the rows with its keys (strings)",
)
@responses.activate
def test_a_chunk_whose_results_is_an_object_is_a_failed_query() -> None:
    responses.post(URL, json=[{"results": {"campaign": {"id": "1"}}}])
    with pytest.raises(GoogleAdsQueryError):
        _client().search_stream(CUSTOMER, QUERY)


@pytest.mark.xfail(
    strict=True,
    reason="BUG: a malformed error (string, null, non-numeric code, non-object errors) raises "
    "AttributeError, "
    "TypeError or ValueError and loses the HTTP status instead of a GoogleAdsQueryError",
)
@responses.activate
@pytest.mark.parametrize(
    ("status", "body"),
    [
        (200, [{"results": [{"campaign": {"id": "1"}}]}, {"error": "boom"}]),
        (200, [{"results": [{"campaign": {"id": "1"}}]}, {"error": None}]),
        (200, [{"error": {"code": "UNAVAILABLE", "message": "Service unavailable."}}]),
        (400, {"error": {"code": 400, "message": "m", "details": None}}),
        (
            400,
            {
                "error": {
                    "code": 400,
                    "message": "m",
                    "details": [{"@type": "x.GoogleAdsFailure", "errors": ["bad"]}],
                }
            },
        ),
    ],
)
def test_a_malformed_error_is_still_a_google_ads_query_error(status: int, body: Any) -> None:
    """A stream that fails is a ``GoogleAdsQueryError`` naming the customer, whatever shape the error has."""
    for _ in range(ATTEMPTS):
        responses.post(URL, json=body, status=status)
    with pytest.raises(GoogleAdsQueryError) as info:
        _client().search_stream(CUSTOMER, QUERY)
    assert info.value.customer_id == CUSTOMER
