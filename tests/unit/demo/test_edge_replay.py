"""Edge cases of fixture mode: paging at its ends, refused and malformed requests, errors answered rather
than raised, and a transport that never retries or reaches the network."""

from __future__ import annotations

import json
from collections.abc import Mapping
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any

import pytest
import requests

from omw.demo.replay import FixtureAdapter, Replay
from omw.demo.replay.meta import usage_headers
from omw.demo.replay.transport import Answer, Call, fixture_session
from omw.demo.world import (
    GA4_PROPERTY,
    GOOGLE_USD,
    LINKEDIN_ACCOUNT,
    META_ACCOUNT,
    SITE_URL,
    TWENTY_URL,
)
from omw.pacing import MetaPacer
from tests.unit.demo.conftest import TODAY, payload

SC_URL = f"https://searchconsole.googleapis.com/webmasters/v3/sites/{SITE_URL}/searchAnalytics/query"
GA4_URL = f"https://analyticsdata.googleapis.com/v1beta/properties/{GA4_PROPERTY}:runReport"
ADS_URL = f"https://googleads.googleapis.com/v20/customers/{GOOGLE_USD}/googleAds:searchStream"
GRAPH = "https://graph.facebook.com/v22.0"
STRIPE = "https://api.stripe.com/v1"
LINKEDIN = "https://api.linkedin.com/rest"
TWENTY = f"{TWENTY_URL}/rest"

START = TODAY - timedelta(days=10)
END = TODAY - timedelta(days=1)


def _sc(replay: Replay, **body: Any) -> requests.Response:
    request = {"startDate": START.isoformat(), "endDate": END.isoformat(), "dimensions": ["date"]} | body
    return replay.session.post(SC_URL, json=request)


# ---- Search Console -------------------------------------------------------------------------------------


def test_search_console_last_page_is_short_and_a_page_past_the_end_has_no_rows_key(replay: Replay) -> None:
    pages = [_sc(replay, rowLimit=4, startRow=start).json() for start in (0, 4, 8, 12)]
    assert [len(page.get("rows", [])) for page in pages] == [4, 4, 2, 0]
    assert "rows" not in pages[3]  # the API leaves `rows` out of an empty answer
    days = [row["keys"][0] for page in pages for row in page.get("rows", [])]
    assert days == sorted(set(days)) and len(days) == 10  # no day twice, none missing


def test_search_console_window_is_inclusive_and_a_reversed_one_is_empty(replay: Replay) -> None:
    one_day = _sc(replay, startDate=END.isoformat(), endDate=END.isoformat()).json()["rows"]
    assert [row["keys"] for row in one_day] == [[END.isoformat()]]
    assert "rows" not in _sc(replay, startDate=END.isoformat(), endDate=START.isoformat()).json()


def test_search_console_unsupported_dimensions_are_a_400_not_an_empty_success(replay: Replay) -> None:
    response = _sc(replay, dimensions=["date", "searchAppearance"])
    assert response.status_code == 400


def test_search_console_dimensions_without_date_are_not_served_the_core_grain(replay: Replay) -> None:
    """The handlers honour the dimensions they are sent (module docstring). ``["query"]`` asks for one
    row per query; the core grain (one row per day, keyed by date) is a different answer."""
    response = _sc(replay, dimensions=["query"])
    rows = response.json().get("rows", []) if response.status_code == 200 else []
    assert response.status_code == 400 or all(not row["keys"][0][:4].isdigit() for row in rows), (
        f"got the core grain for dimensions ['query']: {rows[:1]}"
    )


# ---- GA4 ------------------------------------------------------------------------------------------------


def test_ga4_offset_past_the_end_returns_no_rows_but_the_full_row_count(replay: Replay) -> None:
    body = {
        "dateRanges": [{"startDate": START.isoformat(), "endDate": END.isoformat()}],
        "dimensions": [{"name": "date"}],
        "offset": 10_000,
    }
    answer = replay.session.post(GA4_URL, json=body).json()
    assert answer["rows"] == [] and answer["rowCount"] == 10


def test_ga4_last_page_is_short(replay: Replay) -> None:
    body: dict[str, Any] = {
        "dateRanges": [{"startDate": START.isoformat(), "endDate": END.isoformat()}],
        "dimensions": [{"name": "date"}],
        "limit": 4,
    }
    sizes = [len(replay.session.post(GA4_URL, json=body | {"offset": o}).json()["rows"]) for o in (0, 4, 8)]
    assert sizes == [4, 4, 2]


def test_ga4_dimensions_not_led_by_date_are_refused(replay: Replay) -> None:
    body = {
        "dateRanges": [{"startDate": START.isoformat(), "endDate": END.isoformat()}],
        "dimensions": [{"name": "sessionDefaultChannelGroup"}],
    }
    assert replay.session.post(GA4_URL, json=body).status_code == 400


# ---- Google Ads -----------------------------------------------------------------------------------------


def _gaql(replay: Replay, query: str) -> requests.Response:
    return replay.session.post(ADS_URL, json={"query": query})


def test_google_ads_window_is_inclusive_and_one_customer_only(replay: Replay) -> None:
    day = END.isoformat()
    query = (
        f"SELECT campaign.id, metrics.clicks FROM campaign WHERE segments.date BETWEEN '{day}' AND '{day}'"
    )
    results = [row for chunk in _gaql(replay, query).json() for row in chunk["results"]]
    assert results and {row["segments"]["date"] for row in results} == {day}
    assert {row["customer"]["id"] for row in results} == {GOOGLE_USD}


def test_google_ads_window_before_the_company_returns_no_chunks(replay: Replay) -> None:
    query = "SELECT campaign.id FROM campaign WHERE segments.date BETWEEN '2020-01-01' AND '2020-03-31'"
    response = _gaql(replay, query)
    assert response.status_code == 200 and response.json() == []


def test_google_ads_unsupported_resource_with_a_window_is_a_400(replay: Replay) -> None:
    query = f"SELECT x FROM keyword_view WHERE segments.date BETWEEN '{START}' AND '{END}'"
    assert _gaql(replay, query).status_code == 400


def test_google_ads_a_dateless_query_on_another_resource_is_not_answered_with_campaigns(
    replay: Replay,
) -> None:
    """The handler honours the GAQL ``FROM`` (module docstring): ``FROM ad_group`` must not come back as
    campaign entity rows."""
    response = _gaql(replay, "SELECT ad_group.id, ad_group.name FROM ad_group")
    if response.status_code != 200:
        return
    rows = [row for chunk in response.json() for row in chunk["results"]]
    assert all("adGroup" in row for row in rows), f"got {sorted(rows[0])} for FROM ad_group"


def test_google_ads_get_is_not_answered(replay: Replay) -> None:
    assert replay.session.get(ADS_URL).status_code == 404


# ---- Meta -----------------------------------------------------------------------------------------------


def test_meta_paging_stops_exactly_at_the_end(replay: Replay) -> None:
    url = f"{GRAPH}/act_{META_ACCOUNT}/campaigns"
    pages = [replay.session.get(url, params={"limit": 2, "after": a}).json() for a in ("", "2", "4")]
    assert [len(page["data"]) for page in pages] == [2, 2, 0]
    assert "next" in pages[0]["paging"]
    assert "next" not in pages[1]["paging"]  # four campaigns: the second page of two is the last
    assert "paging" not in pages[2]


def test_meta_async_run_is_running_once_then_complete(replay: Replay) -> None:
    day = END.isoformat()
    started = replay.session.post(
        f"{GRAPH}/act_{META_ACCOUNT}/insights",
        data={"level": "campaign", "time_range": json.dumps({"since": day, "until": day})},
    ).json()
    run = started["report_run_id"]
    statuses = [replay.session.get(f"{GRAPH}/{run}").json()["async_status"] for _ in range(3)]
    assert statuses == ["Job Running", "Job Completed", "Job Completed"]
    rows = replay.session.get(f"{GRAPH}/{run}/insights", params={"limit": 100}).json()["data"]
    assert rows and {row["date_start"] for row in rows} == {day}


def test_meta_unknown_breakdown_is_answered_with_an_error_not_raised(replay: Replay) -> None:
    """A request no handler knows gets an error answer (transport docstring); it must not blow up inside
    the transport, where a ``StopIteration`` would also silently end any generator driving the request."""
    day = END.isoformat()
    response = replay.session.post(
        f"{GRAPH}/act_{META_ACCOUNT}/insights",
        data={"breakdowns": json.dumps(["region"]), "time_range": json.dumps({"since": day})},
    )
    assert 400 <= response.status_code < 500


def test_meta_leads_filter_is_strictly_after_time_created(replay: Replay, demo_dir: Path) -> None:
    leads = payload(demo_dir, "restated", "meta_ads", "leads")["data"]
    lead = leads[-1]
    created = int(datetime.strptime(lead["created_time"], "%Y-%m-%dT%H:%M:%S%z").timestamp())
    url = f"{GRAPH}/{lead['ad_id']}/leads"

    def ids(since: int) -> set[str]:
        flt = json.dumps([{"field": "time_created", "operator": "GREATER_THAN", "value": since}])
        data = replay.session.get(url, params={"filtering": flt, "limit": "1000"}).json()["data"]
        return {row["id"] for row in data}

    assert lead["id"] in ids(created - 1)
    assert lead["id"] not in ids(created)


@pytest.mark.parametrize("requests_seen", [0, 1, 400, 1_000_000])
def test_meta_usage_headers_never_make_the_pacer_slow_down(requests_seen: int) -> None:
    pacer = MetaPacer(sleep=lambda _: None)
    decision = pacer.observe(usage_headers(META_ACCOUNT, requests_seen))
    assert decision.stop is None and decision.sleep_seconds == 0.0
    assert 0 < decision.utilisation < pacer.config.slow_at


def test_meta_a_write_to_an_unknown_node_is_a_graph_error(replay: Replay) -> None:
    response = replay.session.post(f"{GRAPH}/act_999/insights", data={})
    assert response.status_code == 404
    assert response.json()["error"]["code"] == 100


# ---- Stripe ---------------------------------------------------------------------------------------------


def test_stripe_last_page_is_short_and_ends_has_more(replay: Replay, demo_dir: Path) -> None:
    every = payload(demo_dir, "restated", "stripe", "customers")["data"]
    limit = 7
    seen: list[str] = []
    after: str | None = None
    while True:
        params: dict[str, Any] = {"limit": limit} | ({"starting_after": after} if after else {})
        page = replay.session.get(f"{STRIPE}/customers", params=params).json()
        seen += [obj["id"] for obj in page["data"]]
        if not page["has_more"]:
            break
        after = page["data"][-1]["id"]
    assert seen == [obj["id"] for obj in every]  # every object once, newest first
    assert 0 < len(page["data"]) <= limit
    tail = replay.session.get(f"{STRIPE}/customers", params={"starting_after": every[-1]["id"]}).json()
    assert tail["data"] == [] and tail["has_more"] is False


def test_stripe_unknown_cursor_is_an_invalid_request(replay: Replay) -> None:
    response = replay.session.get(f"{STRIPE}/invoices", params={"starting_after": "in_UNKNOWN"})
    assert response.status_code == 400
    assert response.json()["error"]["type"] == "invalid_request_error"


def test_stripe_created_filter_past_the_newest_object_is_empty(replay: Replay, demo_dir: Path) -> None:
    newest = payload(demo_dir, "restated", "stripe", "invoices")["data"][0]["created"]
    answer = replay.session.get(f"{STRIPE}/invoices", params={"created[gte]": newest + 1}).json()
    assert answer["data"] == [] and answer["has_more"] is False
    same = replay.session.get(f"{STRIPE}/invoices", params={"created[gte]": newest}).json()
    assert newest in {obj["created"] for obj in same["data"]}  # gte is inclusive


# ---- Twenty ---------------------------------------------------------------------------------------------


def _twenty(replay: Replay, obj: str, **params: Any) -> dict[str, Any]:
    answer: dict[str, Any] = replay.session.get(f"{TWENTY}/{obj}", params=params).json()
    return answer


def test_twenty_pages_every_live_record_once_and_the_last_page_says_so(
    replay: Replay, demo_dir: Path
) -> None:
    records = payload(demo_dir, "restated", "twenty", "companies")["data"]["companies"]
    live = sorted((r for r in records if r["deletedAt"] is None), key=lambda r: (r["updatedAt"], r["id"]))
    seen: list[str] = []
    after = ""
    while True:
        page = _twenty(replay, "companies", limit=9, **({"starting_after": after} if after else {}))
        seen += [r["id"] for r in page["data"]["companies"]]
        if not page["pageInfo"]["hasNextPage"]:
            break
        after = page["pageInfo"]["endCursor"]
    assert seen == [r["id"] for r in live]


def test_twenty_empty_answer_has_no_cursors(replay: Replay) -> None:
    page = _twenty(replay, "companies", filter='updatedAt[gte]:"2099-01-01T00:00:00Z"')
    assert page["data"]["companies"] == [] and page["totalCount"] == 0
    assert page["pageInfo"] == {"hasNextPage": False, "startCursor": None, "endCursor": None}


def test_twenty_cursor_compares_both_timestamp_spellings(replay: Replay, demo_dir: Path) -> None:
    records = payload(demo_dir, "restated", "twenty", "people")["data"]["people"]
    stamp = sorted(r["updatedAt"] for r in records)[len(records) // 2]
    plain = stamp.replace(".000Z", "Z")
    with_ms = _twenty(replay, "people", limit=1000, filter=f'updatedAt[gte]:"{stamp}"')
    without = _twenty(replay, "people", limit=1000, filter=f'updatedAt[gte]:"{plain}"')
    assert with_ms["totalCount"] == without["totalCount"] > 0
    assert all(r["updatedAt"] >= stamp for r in with_ms["data"]["people"])


def test_twenty_unknown_cursor_does_not_restart_from_the_first_record(replay: Replay) -> None:
    """A cursor that names no record cannot be resumed from. Answering with the first page again (as
    Stripe's handler beside it does not) makes a paging client read records twice or loop."""
    first = _twenty(replay, "companies", limit=3)["data"]["companies"]
    response = replay.session.get(f"{TWENTY}/companies", params={"limit": "3", "starting_after": "nope"})
    page = response.json()["data"]["companies"] if response.status_code == 200 else []
    assert response.status_code >= 400 or page != first


def test_twenty_unknown_cursor_is_refused_with_twentys_error_shape(replay: Replay) -> None:
    response = replay.session.get(f"{TWENTY}/companies", params={"limit": "3", "starting_after": "nope"})
    assert response.status_code == 400
    body = response.json()
    assert body["statusCode"] == 400 and body["error"] == "BadRequestException"
    assert any("nope" in message for message in body["messages"])


def test_twenty_cursor_from_the_other_pass_is_refused(replay: Replay, demo_dir: Path) -> None:
    """The live and deleted passes are different listings: a cursor of one names no record of the other."""
    records = payload(demo_dir, "restated", "twenty", "opportunities")["data"]["opportunities"]
    live = next(r["id"] for r in records if r["deletedAt"] is None)
    gone = next(r["id"] for r in records if r["deletedAt"] is not None)
    deleted_pass = {"filter": "deletedAt[is]:NOT_NULL", "starting_after": live}
    assert replay.session.get(f"{TWENTY}/opportunities", params=deleted_pass).status_code == 400
    live_pass = {"starting_after": gone}
    assert replay.session.get(f"{TWENTY}/opportunities", params=live_pass).status_code == 400
    own = replay.session.get(f"{TWENTY}/opportunities", params={**deleted_pass, "starting_after": gone})
    assert own.status_code == 200


def test_twenty_cursor_of_the_last_record_answers_an_empty_last_page(replay: Replay, demo_dir: Path) -> None:
    records = payload(demo_dir, "restated", "twenty", "companies")["data"]["companies"]
    live = sorted((r for r in records if r["deletedAt"] is None), key=lambda r: (r["updatedAt"], r["id"]))
    page = _twenty(replay, "companies", starting_after=live[-1]["id"])
    assert page["data"]["companies"] == []
    assert page["pageInfo"] == {"hasNextPage": False, "startCursor": None, "endCursor": None}


# ---- LinkedIn -------------------------------------------------------------------------------------------


def _analytics(replay: Replay, query: str) -> requests.Response:
    return replay.session.get(f"{LINKEDIN}/adAnalytics?{query}")


def test_linkedin_date_range_is_inclusive(replay: Replay) -> None:
    d = END
    span = (
        f"(start:(year:{d.year},month:{d.month},day:{d.day}),end:(year:{d.year},month:{d.month},day:{d.day}))"
    )
    account = f"urn:li:sponsoredAccount:{LINKEDIN_ACCOUNT}"
    query = f"q=analytics&pivot=CAMPAIGN&dateRange={span}&accounts=List({account})"
    elements = _analytics(replay, query).json()["elements"]
    assert elements
    assert {tuple(e["dateRange"]["start"].values()) for e in elements} == {(d.year, d.month, d.day)}


def test_linkedin_analytics_without_window_or_for_a_foreign_account_is_refused(replay: Replay) -> None:
    d = END
    span = (
        f"(start:(year:{d.year},month:{d.month},day:{d.day}),end:(year:{d.year},month:{d.month},day:{d.day}))"
    )
    assert _analytics(replay, f"accounts=List(urn:li:sponsoredAccount:{LINKEDIN_ACCOUNT})").status_code == 400
    foreign = f"dateRange={span}&accounts=List(urn:li:sponsoredAccount:999)"
    assert _analytics(replay, foreign).status_code == 400
    assert replay.session.get(f"{LINKEDIN}/adAccounts/999").status_code == 404
    assert replay.session.get(f"{LINKEDIN}/leadFormResponses").status_code == 400


def test_linkedin_lead_window_is_inclusive_on_both_ends(replay: Replay, demo_dir: Path) -> None:
    lead = payload(demo_dir, "restated", "linkedin_ads", "lead_form_responses")["elements"][0]
    at = lead["submittedAt"]
    query = f"submittedAtTimeRange=(start:{at},end:{at})"
    found = replay.session.get(f"{LINKEDIN}/leadFormResponses?{query}").json()["elements"]
    assert lead["id"] in {e["id"] for e in found}


# ---- the transport --------------------------------------------------------------------------------------


def _adapter(answer: Answer) -> tuple[FixtureAdapter, requests.Session]:
    def handle(_call: Call) -> Answer:
        return answer

    adapter = FixtureAdapter({"api.example": handle})
    return adapter, fixture_session(adapter)


@pytest.mark.parametrize("status", [429, 500, 503])
def test_a_rate_limit_or_server_error_is_returned_once_and_never_retried(status: int) -> None:
    adapter, session = _adapter((status, {"error": "busy"}))
    response = session.get("https://api.example/x")
    assert response.status_code == status and len(adapter.calls) == 1


def test_an_auth_error_is_surfaced_with_its_body(replay: Replay) -> None:
    response = replay.session.post(
        SC_URL.replace(SITE_URL, "sc-domain:other.example"),
        json={"startDate": START.isoformat(), "endDate": END.isoformat()},
    )
    assert response.status_code == 403
    assert response.json()["error"]["status"] == "PERMISSION_DENIED"
    assert len(replay.adapter.calls) == 1  # not retried


def test_handler_headers_reach_the_response_and_odd_bodies_are_kept_as_text() -> None:
    seen: list[Any] = []

    def handle(call: Call) -> Answer:
        seen.append(call.body)
        headers: Mapping[str, str] = {"x-test": "1"}
        return 200, {"ok": True}, headers

    adapter = FixtureAdapter({"api.example": handle})
    session = fixture_session(adapter)
    response = session.post("https://api.example/x?a=1&a=2&b=%20c", data="plain=text&n=1")
    assert response.headers["x-test"] == "1" and response.json() == {"ok": True}
    assert seen == ["plain=text&n=1"]
    call = adapter.calls[0]
    assert call.query == {"a": "1", "b": " c"}  # the first value of a repeated parameter
    session.get("https://api.example/empty")
    assert adapter.calls[1].body is None


def test_http_and_unknown_hosts_never_leave_the_process() -> None:
    adapter = FixtureAdapter({})
    session = fixture_session(adapter)
    for url in ("http://127.0.0.1:1/", "https://does-not-resolve.invalid/x"):
        assert session.get(url).status_code == 404
    assert len(adapter.calls) == 2
