"""The restatement caveat dates its boundary by the day each source's daily re-pull ends its window on.

Slices ruling #12: Google Ads, Meta and GA4 by ``[daily] timezone`` (else ``[intraday]``, else UTC), LinkedIn
by UTC, Search Console by Pacific time. The live day ("is not over") keeps ``[intraday] timezone``, as the
hourly jobs do. Frozen clocks only.
"""

from __future__ import annotations

import re
from datetime import UTC, date, datetime, timedelta
from typing import Any

import pytest

import omw.sources.windows as windows_module
from omw.metrics import Catalog, MetricRequest, Plan, compile_request, load_catalog

RANGE_DAYS = 20


@pytest.fixture(scope="module")
def catalog() -> Catalog:
    return load_catalog()


def _freeze(monkeypatch: pytest.MonkeyPatch, now: datetime) -> None:
    class FrozenDateTime(datetime):
        @classmethod
        def now(cls, tz: Any = None) -> datetime:  # type: ignore[override]
            return now if tz is None else now.astimezone(tz)

    monkeypatch.setattr(windows_module, "datetime", FrozenDateTime)


def _plan(catalog: Catalog, metric: str, end: date, **kwargs: Any) -> Plan:
    request = MetricRequest.model_validate(
        {
            "metrics": [metric],
            "time_range": {"start": (end - timedelta(days=RANGE_DAYS)).isoformat(), "end": end.isoformat()},
        }
    )
    return compile_request(catalog, request, **kwargs)


def _first_days(plan: Plan, report_key: str) -> list[date]:
    found = []
    for caveat in plan.caveats:
        if caveat.startswith(f"{report_key}:") and "restatement window" in caveat:
            match = re.search(r"days from (\d{4}-\d{2}-\d{2}) on", caveat)
            assert match is not None, caveat
            found.append(date.fromisoformat(match[1]))
    return found


@pytest.mark.parametrize(
    ("metric", "report_key", "first_day"),
    [
        pytest.param("meta_impressions", "meta_ads.campaigns", date(2026, 11, 3), id="meta-28"),
        pytest.param("sessions", "ga4.core", date(2026, 11, 28), id="ga4-3"),
    ],
)
def test_the_account_dated_sources_follow_the_daily_zone_west_of_the_live_day(
    monkeypatch: pytest.MonkeyPatch, catalog: Catalog, metric: str, report_key: str, first_day: date
) -> None:
    """02:00 UTC on 2 December: 1 December in Los Angeles ([daily]), 2 December in Berlin ([intraday]). The
    next daily run is dated 1 December, so its re-pull's first day may still change."""
    monkeypatch.setenv("DAILY__TIMEZONE", "America/Los_Angeles")
    monkeypatch.setenv("INTRADAY__TIMEZONE", "Europe/Berlin")
    _freeze(monkeypatch, datetime(2026, 12, 2, 2, 0, tzinfo=UTC))
    assert _first_days(_plan(catalog, metric, first_day), report_key) == [first_day]
    assert _first_days(_plan(catalog, metric, first_day - timedelta(days=1)), report_key) == []


@pytest.mark.parametrize(
    ("metric", "report_key", "first_day"),
    [
        # LinkedIn books UTC days: 2 December in UTC, minus 7.
        pytest.param("linkedin_impressions", "linkedin_ads.campaigns", date(2026, 11, 25), id="linkedin-utc"),
        # Search Console books Pacific days: 2 December in Los Angeles, minus 3.
        pytest.param("search_clicks", "search_console.core", date(2026, 11, 29), id="search-console-pacific"),
    ],
)
def test_the_utc_and_pacific_sources_ignore_the_account_zones(
    monkeypatch: pytest.MonkeyPatch, catalog: Catalog, metric: str, report_key: str, first_day: date
) -> None:
    """12:00 UTC on 2 December is already 3 December in Auckland, the accounts' zone; LinkedIn's and Search
    Console's re-pulls are still dated 2 December, so the boundary is one day earlier than Auckland's."""
    monkeypatch.delenv("DAILY__TIMEZONE", raising=False)
    monkeypatch.setenv("INTRADAY__TIMEZONE", "Pacific/Auckland")
    _freeze(monkeypatch, datetime(2026, 12, 2, 12, 0, tzinfo=UTC))
    assert _first_days(_plan(catalog, metric, first_day), report_key) == [first_day]
    assert _first_days(_plan(catalog, metric, first_day - timedelta(days=1)), report_key) == []


def test_the_live_day_keeps_the_intraday_zone_when_daily_is_west(
    monkeypatch: pytest.MonkeyPatch, catalog: Catalog
) -> None:
    """[daily] never moves the live day: Berlin's 2 December is still the day the hourly jobs are loading."""
    monkeypatch.setenv("DAILY__TIMEZONE", "America/Los_Angeles")
    monkeypatch.setenv("INTRADAY__TIMEZONE", "Europe/Berlin")
    _freeze(monkeypatch, datetime(2026, 12, 2, 2, 0, tzinfo=UTC))
    plan = _plan(catalog, "google_clicks", date(2026, 12, 2))
    assert plan.reaches_today
    assert any(c.startswith("google_ads.campaigns: 2026-12-02 is not over") for c in plan.caveats)
    assert not any("2026-12-01 is not over" in c for c in plan.caveats)


def test_a_pinned_today_pins_the_re_pull_day_too(monkeypatch: pytest.MonkeyPatch, catalog: Catalog) -> None:
    """A caller that pins ``today`` (the eval, a test) never gets the wall clock's re-pull day."""
    monkeypatch.setenv("DAILY__TIMEZONE", "America/Los_Angeles")
    monkeypatch.setenv("INTRADAY__TIMEZONE", "Europe/Berlin")
    _freeze(monkeypatch, datetime(2026, 12, 2, 2, 0, tzinfo=UTC))
    today = date(2027, 6, 15)
    plan = _plan(catalog, "google_clicks", today - timedelta(days=31), today=today)
    assert _first_days(plan, "google_ads.campaigns") == [today - timedelta(days=31)]


def test_a_given_re_pull_day_dates_only_its_own_source(catalog: Catalog) -> None:
    today = date(2027, 6, 15)
    re_pull = {"google_ads": date(2027, 6, 14)}
    plan = _plan(catalog, "google_clicks", date(2027, 5, 14), today=today, re_pull_today=re_pull)
    assert _first_days(plan, "google_ads.campaigns") == [date(2027, 5, 14)]
    plan = _plan(catalog, "meta_impressions", date(2027, 5, 18), today=today, re_pull_today=re_pull)
    assert _first_days(plan, "meta_ads.campaigns") == [date(2027, 5, 18)]


def test_a_partial_re_pull_mapping_on_the_wall_clock_keeps_the_other_sources_on_their_own_clock(
    monkeypatch: pytest.MonkeyPatch, catalog: Catalog
) -> None:
    """A wall-clock caller that names Google Ads only must not move Meta off ``[daily] timezone`` onto the
    live day: 02:00 UTC on 2 December is 1 December in Los Angeles, so Meta's first re-pulled day is 3 Nov."""
    monkeypatch.setenv("DAILY__TIMEZONE", "America/Los_Angeles")
    monkeypatch.setenv("INTRADAY__TIMEZONE", "Europe/Berlin")
    _freeze(monkeypatch, datetime(2026, 12, 2, 2, 0, tzinfo=UTC))
    re_pull = {"google_ads": date(2026, 11, 20)}
    plan = _plan(catalog, "google_clicks", date(2026, 10, 20), re_pull_today=re_pull)
    assert _first_days(plan, "google_ads.campaigns") == [date(2026, 10, 20)]
    plan = _plan(catalog, "meta_impressions", date(2026, 11, 3), re_pull_today=re_pull)
    assert _first_days(plan, "meta_ads.campaigns") == [date(2026, 11, 3)]
    plan = _plan(catalog, "meta_impressions", date(2026, 11, 2), re_pull_today=re_pull)
    assert _first_days(plan, "meta_ads.campaigns") == []


def test_an_empty_re_pull_mapping_on_the_wall_clock_keeps_every_source_on_its_own_clock(
    monkeypatch: pytest.MonkeyPatch, catalog: Catalog
) -> None:
    monkeypatch.setenv("DAILY__TIMEZONE", "America/Los_Angeles")
    monkeypatch.setenv("INTRADAY__TIMEZONE", "Europe/Berlin")
    _freeze(monkeypatch, datetime(2026, 12, 2, 2, 0, tzinfo=UTC))
    plan = _plan(catalog, "meta_impressions", date(2026, 11, 3), re_pull_today={})
    assert _first_days(plan, "meta_ads.campaigns") == [date(2026, 11, 3)]
    plan = _plan(catalog, "meta_impressions", date(2026, 11, 2), re_pull_today={})
    assert _first_days(plan, "meta_ads.campaigns") == []


def test_a_pinned_today_with_a_partial_re_pull_mapping_pins_the_other_sources(
    monkeypatch: pytest.MonkeyPatch, catalog: Catalog
) -> None:
    """A pinned ``today`` still pins every source the mapping leaves out: never the wall clock's day."""
    monkeypatch.setenv("DAILY__TIMEZONE", "America/Los_Angeles")
    monkeypatch.setenv("INTRADAY__TIMEZONE", "Europe/Berlin")
    _freeze(monkeypatch, datetime(2026, 12, 2, 2, 0, tzinfo=UTC))
    today = date(2027, 6, 15)
    re_pull = {"google_ads": date(2027, 6, 14)}
    plan = _plan(catalog, "meta_impressions", today - timedelta(days=28), today=today, re_pull_today=re_pull)
    assert _first_days(plan, "meta_ads.campaigns") == [today - timedelta(days=28)]
    plan = _plan(catalog, "meta_impressions", today - timedelta(days=29), today=today, re_pull_today=re_pull)
    assert _first_days(plan, "meta_ads.campaigns") == []
