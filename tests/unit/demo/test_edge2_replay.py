"""Round 2 for fixture mode: malformed requests, the round-1 fixes under their neighbouring inputs, windows
across a year end, a filter combined with a cursor, and reads that leave the cached fixtures untouched.

The transport's promise (``omw.demo.replay.transport``): a request no handler can serve gets an error
answer; nothing raises inside the transport, where the real client would see an exception it was never
built to handle instead of the 4xx the platform sends.
"""

from __future__ import annotations

import json
from collections.abc import Callable
from datetime import date, timedelta
from pathlib import Path
from typing import Any

import pytest
import requests

from omw.demo.fixtures import Manifest, generate
from omw.demo.replay import Replay
from omw.demo.replay.google import GAQL_RESOURCES
from omw.demo.world import (
    GA4_PROPERTY,
    GOOGLE_EUR,
    GOOGLE_USD,
    LINKEDIN_ACCOUNT,
    META_ACCOUNT,
    SITE_URL,
    TWENTY_URL,
)
from omw.sources.meta_ads.settings import BREAKDOWNS
from tests.unit.demo.conftest import TODAY, payload

SC_URL = f"https://searchconsole.googleapis.com/webmasters/v3/sites/{SITE_URL}/searchAnalytics/query"
GA4_URL = f"https://analyticsdata.googleapis.com/v1beta/properties/{GA4_PROPERTY}:runReport"
ADS_URL = "https://googleads.googleapis.com/v20/customers/{}/googleAds:searchStream"
GRAPH = "https://graph.facebook.com/v22.0"
INSIGHTS = f"{GRAPH}/act_{META_ACCOUNT}/insights"
STRIPE = "https://api.stripe.com/v1"
LINKEDIN = "https://api.linkedin.com/rest"
TWENTY = f"{TWENTY_URL}/rest"
DAY = (TODAY - timedelta(days=3)).isoformat()
ONE_DAY = json.dumps({"since": DAY, "until": DAY})


# ---- malformed requests are answered, never raised ------------------------------------------------------

MALFORMED: dict[str, Callable[[requests.Session], requests.Response]] = {
    "search console without startDate": lambda s: s.post(SC_URL, json={"dimensions": ["date"]}),
    "ga4 without dateRanges": lambda s: s.post(GA4_URL, json={"dimensions": [{"name": "date"}]}),
    "meta insights without time_range": lambda s: s.post(INSIGHTS, data={"level": "campaign"}),
    "meta insights at an unknown level": lambda s: s.post(
        INSIGHTS, data={"level": "adset", "time_range": ONE_DAY}
    ),
    "meta paging cursor that is not a number": lambda s: s.get(
        f"{GRAPH}/act_{META_ACCOUNT}/campaigns", params={"after": "MjQZD"}
    ),
    "stripe created[gte] that is not a timestamp": lambda s: s.get(
        f"{STRIPE}/invoices", params={"created[gte]": "yesterday"}
    ),
    "twenty limit that is not a number": lambda s: s.get(f"{TWENTY}/companies", params={"limit": "many"}),
}
RAISING = (
    "BUG: the replay handler raises inside the transport on this malformed request instead of answering 400"
)


@pytest.mark.parametrize(
    "case",
    [
        pytest.param(
            name, marks=pytest.mark.xfail(strict=True, raises=(KeyError, ValueError), reason=RAISING)
        )
        for name in MALFORMED
    ],
)
def test_a_malformed_request_gets_a_client_error_answer(replay: Replay, case: str) -> None:
    response = MALFORMED[case](replay.session)
    assert 400 <= response.status_code < 500


@pytest.mark.xfail(
    strict=True,
    raises=AssertionError,
    reason="BUG: replay/rest.py stripe() answers limit=0 with no data and has_more=true; Stripe answers 400",
)
def test_stripe_limit_zero_is_refused_rather_than_an_endless_empty_page(replay: Replay) -> None:
    """``has_more`` with no object to continue after leaves a pager with no cursor and no end."""
    response = replay.session.get(f"{STRIPE}/invoices", params={"limit": "0"})
    assert response.status_code == 400 or not response.json()["has_more"]


@pytest.mark.xfail(
    strict=True,
    raises=AssertionError,
    reason="BUG: replay/meta.py start_run keeps only time_range.since; a multi-day run returns its first day",
)
def test_a_meta_run_over_several_days_answers_every_day_or_refuses(replay: Replay) -> None:
    since, until = TODAY - timedelta(days=4), TODAY - timedelta(days=2)
    window = json.dumps({"since": since.isoformat(), "until": until.isoformat()})
    started = replay.session.post(
        INSIGHTS, data={"level": "campaign", "time_range": window, "time_increment": 1}
    )
    if started.status_code >= 400:
        return
    run = started.json()["report_run_id"]
    replay.session.get(f"{GRAPH}/{run}")
    rows = replay.session.get(f"{GRAPH}/{run}/insights", params={"limit": 1000}).json()["data"]
    assert {row["date_start"] for row in rows} == {(since + timedelta(days=n)).isoformat() for n in range(3)}


# ---- the round-1 fixes, under their neighbouring inputs -------------------------------------------------


@pytest.mark.parametrize(
    ("dimensions", "status"),
    [
        (None, 200),  # no dimensions: the API's default, one row per day
        (["date"], 200),
        (["date", "query"], 200),
        (["date", "query", "page"], 200),
        (["date", "device"], 200),
        (["query", "date"], 400),  # the same names in another order are another report
        (["date", "date"], 400),
        ([], 400),
        (["date", "query", "page", "country"], 400),
    ],
)
def test_search_console_serves_exactly_the_date_led_grains(
    replay: Replay, dimensions: list[str] | None, status: int
) -> None:
    body: dict[str, Any] = {"startDate": DAY, "endDate": DAY}
    if dimensions is not None:
        body["dimensions"] = dimensions
    response = replay.session.post(SC_URL, json=body)
    assert response.status_code == status
    if status == 200:
        rows = response.json()["rows"]
        assert rows and all(
            row["keys"][0] == DAY and len(row["keys"]) == len(dimensions or ["date"]) for row in rows
        )


def test_a_dateless_gaql_query_from_campaign_lists_that_customer_s_entities_only(replay: Replay) -> None:
    for customer in (GOOGLE_USD, GOOGLE_EUR):
        response = replay.session.post(
            ADS_URL.format(customer), json={"query": "SELECT campaign.id FROM campaign"}
        )
        rows = [row for chunk in response.json() for row in chunk["results"]]
        assert response.status_code == 200 and rows
        assert {row["customer"]["id"] for row in rows} == {customer}
        assert all("segments" not in row for row in rows)


@pytest.mark.parametrize("resource", sorted(GAQL_RESOURCES))
def test_every_windowed_gaql_resource_is_served_and_none_without_a_window_but_campaign(
    replay: Replay, resource: str
) -> None:
    windowed = f"SELECT x FROM {resource} WHERE segments.date BETWEEN '{DAY}' AND '{DAY}'"
    answer = replay.session.post(ADS_URL.format(GOOGLE_USD), json={"query": windowed})
    assert answer.status_code == 200
    assert all(row["segments"]["date"] == DAY for chunk in answer.json() for row in chunk["results"])
    dateless = replay.session.post(ADS_URL.format(GOOGLE_USD), json={"query": f"SELECT x FROM {resource}"})
    assert dateless.status_code == (200 if resource == "campaign" else 400)


def _run_rows(session: requests.Session, run: str) -> list[dict[str, Any]]:
    assert session.get(f"{GRAPH}/{run}").json()["async_status"] == "Job Running"
    assert session.get(f"{GRAPH}/{run}").json()["async_status"] == "Job Completed"
    rows: list[dict[str, Any]] = session.get(f"{GRAPH}/{run}/insights", params={"limit": 1000}).json()["data"]
    return rows


def test_a_refused_breakdown_leaves_the_runs_around_it_working(replay: Replay) -> None:
    """The breakdown fix answers a 400 for a report the fixtures lack; the async runs started before and
    after it, on the same transport, must still poll and page normally."""
    session = replay.session
    first = session.post(INSIGHTS, data={"level": "campaign", "time_range": ONE_DAY}).json()["report_run_id"]
    refused = session.post(INSIGHTS, data={"breakdowns": json.dumps(["region"]), "time_range": ONE_DAY})
    assert refused.status_code == 400 and refused.json()["error"]["code"] == 100
    reordered = session.post(
        INSIGHTS, data={"breakdowns": json.dumps(["gender", "age"]), "time_range": ONE_DAY}
    )
    assert reordered.status_code in (200, 400)
    other = replay.new_session()  # the Meta source wraps its own session around the same transport
    runs = {}
    for name, fields in BREAKDOWNS.items():
        started = other.post(INSIGHTS, data={"breakdowns": json.dumps(list(fields)), "time_range": ONE_DAY})
        assert started.status_code == 200, name
        runs[name] = started.json()["report_run_id"]
    assert len({first, *runs.values()}) == 1 + len(BREAKDOWNS)  # no run id handed out twice
    campaign_rows = _run_rows(session, first)
    assert campaign_rows and {row["date_start"] for row in campaign_rows} == {DAY}
    for name, run in runs.items():
        rows = _run_rows(other, run)
        assert rows and all(all(field in row for field in BREAKDOWNS[name]) for row in rows), name
        assert {row["date_start"] for row in rows} == {DAY}


# ---- windows across a year end --------------------------------------------------------------------------


@pytest.fixture(scope="module")
def year_end(tmp_path_factory: pytest.TempPathFactory) -> Replay:
    out = tmp_path_factory.mktemp("year-end")
    manifest = generate(out, date(2027, 1, 3), 45)
    return Replay(out / "restated", manifest.data["accounts"])


YEAR_END = [date(2026, 12, 30) + timedelta(days=n) for n in range(4)]  # 30 Dec .. 2 Jan


def test_every_api_window_across_a_year_end_is_inclusive_and_ordered(year_end: Replay) -> None:
    first, last = YEAR_END[0], YEAR_END[-1]
    wanted = {d.isoformat() for d in YEAR_END}
    sc = year_end.session.post(SC_URL, json={"startDate": str(first), "endDate": str(last)}).json()["rows"]
    assert [row["keys"][0] for row in sc] == sorted(wanted)
    ga4_body = {
        "dateRanges": [{"startDate": str(first), "endDate": str(last)}],
        "dimensions": [{"name": "date"}],
    }
    ga4 = year_end.session.post(GA4_URL, json=ga4_body).json()["rows"]
    assert {row["dimensionValues"][0]["value"] for row in ga4} == {d.strftime("%Y%m%d") for d in YEAR_END}
    gaql = f"SELECT campaign.id FROM campaign WHERE segments.date BETWEEN '{first}' AND '{last}'"
    ads = year_end.session.post(ADS_URL.format(GOOGLE_USD), json={"query": gaql}).json()
    assert {row["segments"]["date"] for chunk in ads for row in chunk["results"]} == wanted
    span = (
        f"(start:(year:{first.year},month:{first.month},day:{first.day}),"
        f"end:(year:{last.year},month:{last.month},day:{last.day}))"
    )
    account = f"urn:li:sponsoredAccount:{LINKEDIN_ACCOUNT}"
    query = f"q=analytics&pivot=CAMPAIGN&dateRange={span}&accounts=List({account})"
    elements = year_end.session.get(f"{LINKEDIN}/adAnalytics?{query}").json()["elements"]
    starts = {date(**e["dateRange"]["start"]).isoformat() for e in elements}
    assert starts == wanted


# ---- a filter and a cursor together ---------------------------------------------------------------------


def test_stripe_paging_under_a_created_filter_reads_every_match_once(replay: Replay, demo_dir: Path) -> None:
    """The daily invoice window is ``created[gte]`` plus ``starting_after`` paging, both at once."""
    every = payload(demo_dir, "restated", "stripe", "invoices")["data"]
    since = sorted(obj["created"] for obj in every)[len(every) // 2]  # a value at least one invoice has
    wanted = [obj["id"] for obj in every if obj["created"] >= since]
    seen: list[str] = []
    after: str | None = None
    for _ in range(len(every)):
        params: dict[str, Any] = {"created[gte]": since, "limit": 3} | (
            {"starting_after": after} if after else {}
        )
        page = replay.session.get(f"{STRIPE}/invoices", params=params).json()
        seen += [obj["id"] for obj in page["data"]]
        if not page["has_more"]:
            break
        after = page["data"][-1]["id"]
    assert seen == wanted


def test_twenty_deleted_pass_pages_by_deletedat_and_honours_its_cursor(
    replay: Replay, demo_dir: Path
) -> None:
    records = payload(demo_dir, "restated", "twenty", "opportunities")["data"]["opportunities"]
    deleted = sorted((r for r in records if r["deletedAt"]), key=lambda r: (r["deletedAt"], r["id"]))
    assert len(deleted) >= 2
    since = deleted[1]["deletedAt"]
    criteria = f'and(deletedAt[is]:NOT_NULL,deletedAt[gte]:"{since.replace(".000Z", "Z")}")'
    seen: list[str] = []
    after = ""
    for _ in range(len(records)):
        params = {"filter": criteria, "limit": 1} | ({"starting_after": after} if after else {})
        page = replay.session.get(f"{TWENTY}/opportunities", params=params).json()
        seen += [r["id"] for r in page["data"]["opportunities"]]
        if not page["pageInfo"]["hasNextPage"]:
            break
        after = page["pageInfo"]["endCursor"]
    assert seen == [r["id"] for r in deleted[1:]]


# ---- repeated reads are identical and leave the fixtures as read ----------------------------------------


def test_a_second_identical_read_gets_the_same_answer_and_the_cache_is_not_mutated(
    replay: Replay, demo_dir: Path, manifest: Manifest
) -> None:
    def read_all() -> list[Any]:
        session = replay.new_session()
        found = [
            session.get(
                f"{GRAPH}/act_{META_ACCOUNT}/campaigns", params={"fields": "name", "limit": 2}
            ).json(),
            session.get(f"{GRAPH}/act_{META_ACCOUNT}", params={"fields": "currency"}).json(),
            session.post(
                SC_URL, json={"startDate": DAY, "endDate": DAY, "rowLimit": 2, "dimensions": ["date", "page"]}
            ).json(),
            session.post(
                GA4_URL,
                json={"dateRanges": [{"startDate": DAY, "endDate": DAY}], "dimensions": [{"name": "date"}]},
            ).json(),
            session.get(f"{STRIPE}/customers", params={"limit": 2}).json(),
            session.get(f"{TWENTY}/people", params={"limit": 2}).json(),
            session.get(f"{LINKEDIN}/adAccounts/{LINKEDIN_ACCOUNT}/adCampaigns").json(),
        ]
        gaql = f"SELECT campaign.id FROM campaign WHERE segments.date BETWEEN '{DAY}' AND '{DAY}'"
        found.append(session.post(ADS_URL.format(GOOGLE_USD), json={"query": gaql}).json())
        return found

    assert read_all() == read_all()
    for source, name in (
        ("meta_ads", "campaigns"),
        ("meta_ads", "account"),
        ("search_console", "pages"),
        ("ga4", "core"),
        ("stripe", "customers"),
        ("twenty", "people"),
        ("google_ads", "campaigns_stream"),
    ):
        assert replay.fixtures.load(source, name) == payload(demo_dir, "restated", source, name), (
            source,
            name,
        )
    assert manifest.data["accounts"]["meta_ads"]["account_ids"] == [META_ACCOUNT]
