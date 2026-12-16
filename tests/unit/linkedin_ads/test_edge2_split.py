"""Round 2 on the analytics slice: the request-side split across calendar edges, the campaign batch boundary,
the round-1 fix for a capped day whose campaign pivot names nothing (in its other shapes), a campaign pivot
that names only some of the campaigns, and rows LinkedIn returns for days outside the window asked."""

from __future__ import annotations

import json
import re
from datetime import date, timedelta
from typing import Any

import pytest
import responses

from omw.sources.linkedin_ads import LinkedInAuth, linkedin_ads
from omw.sources.linkedin_ads.analytics import (
    CAMPAIGN_BATCH,
    AnalyticsCapError,
    analytics_path,
    fetch_analytics,
)
from omw.sources.linkedin_ads.source import API_BASE
from omw.sources.windows import Window
from tests.unit.linkedin_ads.capped import CappedAnalytics
from tests.unit.linkedin_ads.conftest import ACCOUNT, fast_session, fixture

ANALYTICS = re.compile(re.escape(f"{API_BASE}adAnalytics") + r".*")
JSON = "application/json"
_RANGE = re.compile(
    r"dateRange=\(start:\(year:(\d+),month:(\d+),day:(\d+)\),end:\(year:(\d+),month:(\d+),day:(\d+)\)\)"
)


def _day(item: dict[str, Any]) -> date:
    start = item["dateRange"]["start"]
    return date(start["year"], start["month"], start["day"])


def _keys(pages: Any) -> list[tuple[date, str]]:
    return sorted((_day(i), i["pivotValues"][0]) for page in pages for i in page)


def _ranges(requests: list[str]) -> list[tuple[date, date]]:
    out = []
    for path in requests:
        found = _RANGE.search(path)
        assert found, path
        y1, m1, d1, y2, m2, d2 = (int(p) for p in found.groups())
        out.append((date(y1, m1, d1), date(y2, m2, d2)))
    return out


# --- the date split across month, year and leap-day edges ---


@pytest.mark.parametrize(
    ("start", "days"),
    [
        (date(2028, 2, 24), 10),  # across the leap day and into March
        (date(2026, 12, 27), 9),  # across the new year
        (date(2027, 2, 25), 5),  # a February without a leap day
        (date(2026, 10, 25), 13),  # across the end of European summer time (UTC is unaffected)
        (date(2026, 3, 1), 31),  # a whole month, an odd number of days
    ],
)
def test_a_split_window_covers_every_day_once_across_calendar_edges(start: date, days: int) -> None:
    account = CappedAnalytics({"800001": 3, "800002": 2}, start, days=days, cap=12)
    window = Window(start, start + timedelta(days=days - 1))
    pages = list(fetch_analytics(account, ACCOUNT, window, "CREATIVE", cap=12))
    keys = _keys(pages)
    assert keys == _keys([account.rows("CREATIVE")]) and len(keys) == 5 * days
    assert len(keys) == len(set(keys))
    # The requests that were trusted (under the cap) tile the window: no gap, no overlap, oldest first.
    trusted = [r for r, served in zip(_ranges(account.requests), account.served, strict=True) if served < 12]
    covered = [day for first, last in trusted for day in Window(first, last)]
    assert covered == list(window)


def test_a_leap_day_is_asked_for_as_february_the_29th() -> None:
    path = analytics_path(ACCOUNT, Window(date(2028, 2, 28), date(2028, 3, 1)))
    assert "dateRange=(start:(year:2028,month:2,day:28),end:(year:2028,month:3,day:1))" in path


# --- the campaign batch boundary ---


@pytest.mark.parametrize(
    ("campaigns", "facets"),
    [
        (CAMPAIGN_BATCH, [CAMPAIGN_BATCH, CAMPAIGN_BATCH // 2, CAMPAIGN_BATCH // 2]),
        (CAMPAIGN_BATCH + 1, [CAMPAIGN_BATCH, CAMPAIGN_BATCH // 2, CAMPAIGN_BATCH // 2, 1]),
    ],
)
def test_a_day_with_exactly_a_batch_of_campaigns_is_one_batch_and_one_more_is_two(
    campaigns: int, facets: list[int]
) -> None:
    """Two creatives per campaign against a cap of 60: the campaign pivot fits, the creative pivot does not
    and is asked per batch of ``CAMPAIGN_BATCH``; a full batch (100 rows) is halved once more."""
    cap = 60
    account = CappedAnalytics({str(820000 + n): 2 for n in range(campaigns)}, date(2026, 10, 1), 1, cap=cap)
    day = Window(date(2026, 10, 1), date(2026, 10, 1))
    pages = list(fetch_analytics(account, ACCOUNT, day, "CREATIVE", cap=cap))
    assert _keys(pages) == _keys([account.rows("CREATIVE")]) and len(_keys(pages)) == 2 * campaigns
    assert [p.count("sponsoredCampaign") for p in account.requests if "campaigns=" in p] == facets
    assert all(len(page) < cap for page in pages)


def test_a_response_one_under_the_cap_is_trusted_in_one_request() -> None:
    account = CappedAnalytics({"800001": 3}, date(2026, 10, 1), days=3, cap=10)
    pages = list(
        fetch_analytics(account, ACCOUNT, Window(date(2026, 10, 1), date(2026, 10, 3)), "CREATIVE", 10)
    )
    assert account.served == [9] and len(account.requests) == 1 and len(_keys(pages)) == 9


# --- the round-1 fix, in the shapes the campaign pivot can take ---


def _creative_rows(day: date, count: int) -> list[dict[str, Any]]:
    stamp = {"year": day.year, "month": day.month, "day": day.day}
    return [
        {
            "dateRange": {"start": stamp, "end": stamp},
            "pivotValues": [f"urn:li:sponsoredCreative:{900000 + n}"],
        }
        for n in range(count)
    ]


@pytest.mark.parametrize(
    "campaign_rows",
    [
        [{"pivotValues": []}],
        [{"pivotValues": None}, {}],
        [{"pivotValues": [""]}, {"pivotValues": [None]}],
    ],
    ids=["empty-pivot-values", "missing-pivot-values", "blank-urns"],
)
def test_a_capped_day_whose_campaign_rows_name_no_campaign_fails(campaign_rows: list[dict[str, Any]]) -> None:
    """The round-1 fix raised for a campaign pivot that came back empty. Rows that carry no campaign urn name
    no campaign either: the day must fail the same way, not load nothing."""
    day = date(2026, 10, 1)

    def fetch(path: str) -> list[dict[str, Any]]:
        return campaign_rows if "pivot=CAMPAIGN" in path else _creative_rows(day, 10)

    loaded: list[Any] = []
    with pytest.raises(AnalyticsCapError, match="named no campaign"):
        loaded.extend(fetch_analytics(fetch, ACCOUNT, Window(day, day), "CREATIVE", cap=10))
    assert not loaded


def test_the_round_1_fix_leaves_a_window_split_of_the_campaign_pivot_alone() -> None:
    """The fix is on the creative path; a capped multi-day campaign pivot still splits by date and loads."""
    account = CappedAnalytics({str(830000 + n): 1 for n in range(6)}, date(2026, 10, 1), days=4, cap=10)
    pages = list(
        fetch_analytics(account, ACCOUNT, Window(date(2026, 10, 1), date(2026, 10, 4)), "CAMPAIGN", 10)
    )
    assert _keys(pages) == _keys([account.rows("CAMPAIGN")]) and "campaigns=" not in "".join(account.requests)


@pytest.mark.xfail(
    strict=True,
    reason="BUG: a capped creative day split by a campaign pivot that names only some of its campaigns loads "
    "fewer rows than the capped response already proved exist, and does not fail",
)
def test_a_campaign_pivot_that_misses_a_campaign_does_not_load_a_short_creative_day() -> None:
    """The creative pivot of the day came back at the cap (10 of 12 rows). The campaign pivot of the same day
    names campaign 800001 only (LinkedIn settles the pivots apart: the round-1 fix's own premise), so only its
    4 creatives are asked for, while the first response showed at least 10 rows. The 8 creatives of 800002
    are dropped with nothing to say so: the slice is silently short, which analytics.py promises never to
    load."""
    day = date(2026, 10, 1)
    stamp = {"year": 2026, "month": 10, "day": 1}
    creatives = {"800001": 4, "800002": 8}
    requests: list[str] = []

    def fetch(path: str) -> list[dict[str, Any]]:
        requests.append(path)
        if "pivot=CAMPAIGN" in path:
            return [{"dateRange": {"start": stamp}, "pivotValues": ["urn:li:sponsoredCampaign:800001"]}]
        facet = re.search(r"campaigns=List\(([^)]*)\)", path)
        wanted = set(re.findall(r"sponsoredCampaign%3A(\d+)", facet[1])) if facet else set(creatives)
        rows = [
            {"dateRange": {"start": stamp}, "pivotValues": [f"urn:li:sponsoredCreative:{campaign}{n:02d}"]}
            for campaign, count in sorted(creatives.items())
            if campaign in wanted
            for n in range(count)
        ]
        return rows[:10]

    try:
        pages = list(fetch_analytics(fetch, ACCOUNT, Window(day, day), "CREATIVE", cap=10))
    except AnalyticsCapError:
        return  # failing the day is correct: the split could not account for the capped rows
    assert sum(len(page) for page in pages) >= 10, f"loaded {sum(len(p) for p in pages)} of at least 10 rows"


# --- rows outside the window asked for ---


def _answer(elements: list[dict[str, Any]]) -> Any:
    def answer(request: Any) -> tuple[int, dict[str, str], str]:
        return 200, {"Content-Type": JSON}, json.dumps({"elements": elements, "paging": {"start": 0}})

    return answer


@pytest.mark.xfail(
    strict=True,
    reason="BUG: an adAnalytics row dated outside the requested window is loaded, and the (account_id, date) "
    "merge key then deletes every other row of that out-of-window day",
)
def test_a_row_dated_outside_the_window_never_reaches_the_load(auth: LinkedInAuth) -> None:
    """DESIGN §4: a sync replaces its own (source, report, window) slice. The merge key is (account_id, date),
    so a stray row for 2026-10-01 in a pull of 2026-10-02..03 would replace the whole of 2026-10-01 with that
    one row: every other campaign's spend on that day is deleted. The row must be dropped or fail the run."""
    window = Window(date(2026, 10, 2), date(2026, 10, 3))
    with responses.RequestsMock() as mock:
        mock.get(f"{API_BASE}adAccounts/{ACCOUNT}", body=json.dumps({"currency": "EUR"}), content_type=JSON)
        mock.add_callback(responses.GET, ANALYTICS, callback=_answer(fixture("ad_analytics")["elements"]))
        source = linkedin_ads(account_ids=[ACCOUNT], auth=auth, session=fast_session(auth), window=window)
        try:
            rows = list(source.resources["ad_analytics"])
        except Exception:  # noqa: BLE001 - refusing the response is also correct
            return
    assert rows and all(window.start <= row["date"] <= window.end for row in rows), sorted(
        {str(row["date"]) for row in rows}
    )
