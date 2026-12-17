"""Edge cases over the mocked HTTP surface: paging ends, bounded retries on 429/5xx only, auth errors surfaced
without a retry, the OAuth token lifecycle, and several accounts in one run."""

from __future__ import annotations

import json
import re
import time
from datetime import date
from typing import Any

import pytest
import requests
import responses

from omw.sources.linkedin_ads import LinkedInAuth, linkedin_ads
from omw.sources.linkedin_ads import auth as auth_module
from omw.sources.linkedin_ads.auth import TOKEN_URL
from omw.sources.linkedin_ads.source import API_BASE
from omw.sources.slices import is_cleared
from omw.sources.windows import Window
from tests.unit.linkedin_ads.conftest import ACCOUNT, VERSION, body, fast_session, fixture

WINDOW = Window(date(2026, 10, 1), date(2026, 10, 3))
ANALYTICS = re.compile(re.escape(f"{API_BASE}adAnalytics") + r".*")
JSON = "application/json"


def _page(elements: list[dict[str, Any]], token: str | None = None) -> str:
    payload: dict[str, Any] = {
        "elements": elements,
        "paging": {"start": 0, "count": len(elements), "links": []},
    }
    if token:
        payload["metadata"] = {"nextPageToken": token}
    return json.dumps(payload)


def _account(mock: Any, account_id: str = ACCOUNT, currency: str = "EUR") -> None:
    mock.get(
        f"{API_BASE}adAccounts/{account_id}",
        body=json.dumps({"id": int(account_id), "currency": currency}),
        content_type=JSON,
    )


def _source(auth: LinkedInAuth, **kwargs: Any) -> Any:
    return linkedin_ads(account_ids=[ACCOUNT], auth=auth, session=fast_session(auth), window=WINDOW, **kwargs)


def _calls(fragment: str) -> list[str]:
    return [str(c.request.url) for c in responses.calls if fragment in str(c.request.url)]


# --- pagination ---


@responses.activate
def test_an_empty_first_page_is_zero_rows_in_one_request(auth: LinkedInAuth) -> None:
    responses.get(f"{API_BASE}adAccounts", body=body("ad_accounts"), content_type=JSON)
    responses.get(f"{API_BASE}adAccounts/{ACCOUNT}/adCampaigns", body=_page([]), content_type=JSON)
    assert list(_source(auth).resources["campaigns"]) == []
    assert len(_calls("/adCampaigns")) == 1


@responses.activate
def test_an_empty_last_page_without_a_token_ends_the_paging(auth: LinkedInAuth) -> None:
    first = fixture("campaigns_page_1")["elements"]
    responses.get(f"{API_BASE}adAccounts", body=body("ad_accounts"), content_type=JSON)
    responses.add(
        responses.GET,
        f"{API_BASE}adAccounts/{ACCOUNT}/adCampaigns",
        body=_page(first, token="t2"),
        content_type=JSON,
        match=[responses.matchers.query_param_matcher({"q": "search"}, strict_match=False)],
    )
    responses.add(
        responses.GET,
        f"{API_BASE}adAccounts/{ACCOUNT}/adCampaigns",
        body=_page([]),
        content_type=JSON,
        match=[responses.matchers.query_param_matcher({"pageToken": "t2"}, strict_match=False)],
    )
    campaigns = list(_source(auth).resources["campaigns"])
    assert [c["id"] for c in campaigns] == ["800001", "800002"]
    pages = _calls("/adCampaigns")
    assert len(pages) == 2 and "pageToken=t2" in pages[1] and "pageSize=100" in pages[0]


@responses.activate
def test_lead_responses_follow_the_page_token(auth: LinkedInAuth) -> None:
    leads = fixture("lead_form_responses")["elements"]
    responses.add(
        responses.GET,
        re.compile(re.escape(f"{API_BASE}leadFormResponses") + r".*pageToken=next.*"),
        body=_page(leads[2:]),
        content_type=JSON,
    )
    responses.add(
        responses.GET,
        re.compile(re.escape(f"{API_BASE}leadFormResponses") + r".*"),
        body=_page(leads[:2], token="next"),
        content_type=JSON,
    )
    rows = list(_source(auth, leads=True).resources["lead_form_responses"])
    assert [r["id"] for r in rows] == [lead["id"] for lead in leads]
    assert len({r["id"] for r in rows}) == len(rows) == 3


# --- retries: bounded, on 429 and 5xx only ---


@responses.activate
def test_a_transient_5xx_on_analytics_is_retried_and_the_day_loads(auth: LinkedInAuth) -> None:
    _account(responses)
    for status in (503, 502):
        responses.get(ANALYTICS, status=status, body="{}", content_type=JSON)
    responses.get(ANALYTICS, body=body("ad_analytics"), content_type=JSON)
    rows = list(_source(auth).resources["ad_analytics"])
    assert len(rows) == 6 and len(_calls("adAnalytics")) == 3


@responses.activate
def test_a_persistent_5xx_gives_up_at_the_bound(auth: LinkedInAuth) -> None:
    _account(responses)
    for _ in range(3):
        responses.get(ANALYTICS, status=500, body="{}", content_type=JSON)
    responses.get(ANALYTICS, body=body("ad_analytics"), content_type=JSON)  # never reached
    with pytest.raises(Exception, match="500"):
        list(_source(auth).resources["ad_analytics"])
    assert len(_calls("adAnalytics")) == 3


@responses.activate
def test_a_429_on_analytics_is_retried_and_the_day_loads(auth: LinkedInAuth) -> None:
    _account(responses)
    responses.get(ANALYTICS, status=429, body=body("rate_limited"), content_type=JSON)
    responses.get(ANALYTICS, body=body("ad_analytics"), content_type=JSON)
    assert len(list(_source(auth).resources["ad_analytics"])) == 6
    assert len(_calls("adAnalytics")) == 2


# --- auth errors: surfaced, never retried ---


@responses.activate
@pytest.mark.parametrize("status", [401, 403])
def test_an_auth_error_on_the_account_lookup_is_raised_without_a_retry(
    auth: LinkedInAuth, status: int
) -> None:
    responses.get(f"{API_BASE}adAccounts/{ACCOUNT}", status=status, body="{}", content_type=JSON)
    _account(responses)  # a second answer that a retry would reach
    with pytest.raises(Exception, match=str(status)):
        list(_source(auth).resources["ad_analytics"])
    assert len(_calls(f"adAccounts/{ACCOUNT}")) == 1 and not _calls("adAnalytics")


@responses.activate
@pytest.mark.parametrize("status", [401, 403])
def test_an_auth_error_on_analytics_is_raised_without_a_retry(auth: LinkedInAuth, status: int) -> None:
    _account(responses)
    responses.get(ANALYTICS, status=status, body="{}", content_type=JSON)
    responses.get(ANALYTICS, body=body("ad_analytics"), content_type=JSON)
    with pytest.raises(Exception, match=str(status)):
        list(_source(auth).resources["ad_analytics_creatives"])
    assert len(_calls("adAnalytics")) == 1


@responses.activate
def test_an_auth_error_on_an_entity_endpoint_is_raised_without_a_retry(auth: LinkedInAuth) -> None:
    responses.get(f"{API_BASE}adAccounts", body=body("ad_accounts"), content_type=JSON)
    responses.get(f"{API_BASE}adAccounts/{ACCOUNT}/adCampaigns", status=401, body="{}", content_type=JSON)
    responses.get(f"{API_BASE}adAccounts/{ACCOUNT}/adCampaigns", body=_page([]), content_type=JSON)
    with pytest.raises(Exception, match="401"):
        list(_source(auth).resources["campaigns"])
    assert len(_calls("/adCampaigns")) == 1


# --- the OAuth token ---


@responses.activate
@pytest.mark.parametrize("status", [400, 401])
def test_a_refused_refresh_token_is_an_access_error_asked_once(status: int) -> None:
    responses.post(TOKEN_URL, body=body("token_invalid"), status=status, content_type=JSON)
    responses.post(TOKEN_URL, body=body("token"), content_type=JSON)
    auth = LinkedInAuth(VERSION, client_id="cid", client_secret="secret", refresh_token="bad")
    with pytest.raises(PermissionError, match=f"HTTP {status}"):
        auth.token()
    assert len(responses.calls) == 1


@responses.activate
def test_the_access_token_is_cached_and_refreshed_a_minute_before_it_expires(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    now = [1_000.0]
    monkeypatch.setattr(time, "time", lambda: now[0])
    responses.post(TOKEN_URL, body=json.dumps({"access_token": "t1", "expires_in": 3600}), content_type=JSON)
    responses.post(TOKEN_URL, body=json.dumps({"access_token": "t2", "expires_in": 3600}), content_type=JSON)
    auth = LinkedInAuth(VERSION, client_id="cid", client_secret="secret", refresh_token="r")
    assert auth.token() == "t1"
    now[0] = 1_000 + 3600 - 61
    assert auth.token() == "t1" and len(responses.calls) == 1
    now[0] = 1_000 + 3600 - 60
    assert auth.token() == "t2" and len(responses.calls) == 2


@responses.activate
def test_a_token_without_expires_in_is_good_for_an_hour(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(time, "time", lambda: 0.0)
    responses.post(TOKEN_URL, body=json.dumps({"access_token": "t"}), content_type=JSON)
    assert auth_module.refresh_access_token("cid", "secret", "r") == ("t", 3600.0)


@responses.activate
def test_a_transient_5xx_on_the_token_endpoint_is_retried() -> None:
    """dlt-custom-source: bounded retries on 429/5xx. The source builds ``LinkedInAuth`` without a session, so
    the refresh has none."""
    responses.post(TOKEN_URL, status=503, body="{}", content_type=JSON)
    responses.post(TOKEN_URL, body=body("token"), content_type=JSON)
    auth = LinkedInAuth(VERSION, client_id="cid", client_secret="secret", refresh_token="AQW-refresh")
    try:
        token = auth.token()
    except requests.HTTPError as error:
        pytest.fail(f"the refresh was not retried: {error}")
    assert token == "AQV-fresh-access-token"


# --- several accounts ---


@responses.activate
def test_each_account_keeps_its_own_currency_and_rows(auth: LinkedInAuth) -> None:
    other = "598765432"
    _account(responses, ACCOUNT, "EUR")
    _account(responses, other, "USD")
    template = fixture("ad_analytics")["elements"][0]

    def answer(request: Any) -> tuple[int, dict[str, str], str]:
        account = re.search(r"sponsoredAccount%3A(\d+)\)", str(request.url))
        assert account, request.url
        row = {**template, "pivotValues": [f"urn:li:sponsoredCampaign:{account[1]}1"]}
        return 200, {"Content-Type": JSON}, _page([row])

    responses.add_callback(responses.GET, ANALYTICS, callback=answer)
    numeric: Any = [int(ACCOUNT), int(other)]  # TOML config may hand the ids over as integers
    source = linkedin_ads(account_ids=numeric, auth=auth, session=fast_session(auth), window=WINDOW)
    items = list(source.resources["ad_analytics"])
    rows = [r for r in items if not is_cleared(r)]  # each account's empty days yield clearing rows
    assert sorted((r["account_id"], r["currency"], r["campaign_id"]) for r in rows) == [
        (ACCOUNT, "EUR", f"{ACCOUNT}1"),
        (other, "USD", f"{other}1"),
    ]
    day = rows[0]["date"]
    cleared = sorted((r["account_id"], r["date"]) for r in items if is_cleared(r))
    assert cleared == sorted((a, d) for a in (ACCOUNT, other) for d in WINDOW if d != day)
