"""Round 3: the metric layer's restatement caveat for the Google Ads grains (``restatement_days: 31``).

The daily re-pull covers ``today - 31`` through yesterday. A window that reaches ``today - 31`` (day 31) or
later may still change and must say so, naming ``today - 31`` as the first such day; a window ending on
``today - 32`` is settled and must not. The caveat's first day is the default window's first day, across
month, year, leap and century edges, and in the zone the re-pull books its days in.
"""

from __future__ import annotations

import re
from datetime import UTC, date, datetime, timedelta
from typing import Any

import pytest

import omw.sources.windows as windows_module
from omw.metrics import Catalog, MetricRequest, Plan, load_catalog
from omw.metrics.runner import plan_request
from omw.sources.google_ads import RE_PULL_DAYS
from omw.sources.windows import account_today, trailing_window

GOOGLE_REPORTS = {
    "google_ads.campaigns": ("google_clicks", {}),
    "google_ads.ad_groups": ("google_ad_group_spend", {"currency": "EUR"}),
    "google_ads.search_terms": ("google_search_term_clicks", {}),
    "google_ads.asset_groups": ("google_asset_group_clicks", {}),
}
EDGE_TODAYS = [
    date(2028, 3, 31),  # day 31 is the leap day
    date(2028, 3, 1),  # day 31 is in January, the window crosses the leap day
    date(2027, 1, 1),  # day 31 is in the old year
    date(2027, 3, 1),  # no leap day
    date(2100, 3, 1),  # a century year that is not a leap year
    date(2026, 10, 5),
]


@pytest.fixture(scope="module")
def catalog() -> Catalog:
    return load_catalog()


def _restatement(catalog: Catalog, report_key: str, end: date, today: date | None) -> list[str]:
    metric, filters = GOOGLE_REPORTS[report_key]
    request = MetricRequest.model_validate(
        {
            "metrics": [metric],
            "filters": filters,
            "time_range": {"start": (end - timedelta(days=60)).isoformat(), "end": end.isoformat()},
        }
    )
    planned = plan_request(catalog, request, today)
    assert isinstance(planned, Plan), getattr(planned, "reason", planned)
    return [c for c in planned.caveats if c.startswith(f"{report_key}:") and "restatement window" in c]


def _first_day(caveat: str) -> date:
    found = re.search(r"days from (\d{4}-\d{2}-\d{2}) on", caveat)
    assert found is not None, caveat
    return date.fromisoformat(found[1])


def test_every_google_dated_report_declares_the_re_pull_length(catalog: Catalog) -> None:
    for key in GOOGLE_REPORTS:
        assert catalog.reports[key].restatement_days == RE_PULL_DAYS, key


@pytest.mark.parametrize("report_key", sorted(GOOGLE_REPORTS))
@pytest.mark.parametrize("today", EDGE_TODAYS, ids=str)
def test_a_window_ending_on_day_thirty_two_has_no_restatement_caveat(
    catalog: Catalog, report_key: str, today: date
) -> None:
    assert _restatement(catalog, report_key, today - timedelta(days=RE_PULL_DAYS + 1), today) == []


@pytest.mark.parametrize("report_key", sorted(GOOGLE_REPORTS))
@pytest.mark.parametrize("today", EDGE_TODAYS, ids=str)
@pytest.mark.parametrize("days_back", [RE_PULL_DAYS, RE_PULL_DAYS - 1], ids=["day-31", "day-30"])
def test_a_window_ending_on_day_thirty_one_or_thirty_names_day_thirty_one_as_the_first_changing_day(
    catalog: Catalog, report_key: str, today: date, days_back: int
) -> None:
    (caveat,) = _restatement(catalog, report_key, today - timedelta(days=days_back), today)
    assert _first_day(caveat) == today - timedelta(days=RE_PULL_DAYS)
    assert f"{RE_PULL_DAYS}-day restatement window" in caveat


def test_the_caveat_first_day_is_the_default_window_first_day_on_every_day_of_a_leap_year(
    catalog: Catalog,
) -> None:
    """The metric layer and the source agree on where the window starts on every run date of 2028."""
    for offset in range(366):
        today = date(2028, 1, 1) + timedelta(days=offset)
        window = trailing_window(today, RE_PULL_DAYS)
        (caveat,) = _restatement(catalog, "google_ads.campaigns", window.start, today)
        assert _first_day(caveat) == window.start, today
        assert _restatement(catalog, "google_ads.campaigns", window.start - timedelta(days=1), today) == []


def _freeze(monkeypatch: pytest.MonkeyPatch, now: datetime) -> None:
    class FrozenDateTime(datetime):
        @classmethod
        def now(cls, tz: Any = None) -> datetime:  # type: ignore[override]
            return now if tz is None else now.astimezone(tz)

    monkeypatch.setattr(windows_module, "datetime", FrozenDateTime)


def test_the_wall_clock_caveat_starts_on_the_daily_window_start_in_one_zone(
    monkeypatch: pytest.MonkeyPatch, catalog: Catalog
) -> None:
    """With one account zone, a plan built from the clock names the day the daily window starts on."""
    monkeypatch.delenv("DAILY__TIMEZONE", raising=False)
    monkeypatch.setenv("INTRADAY__TIMEZONE", "America/Los_Angeles")
    _freeze(monkeypatch, datetime(2026, 12, 2, 2, 0, tzinfo=UTC))
    start = trailing_window(account_today(), RE_PULL_DAYS).start
    assert start == date(2026, 10, 31)
    (caveat,) = _restatement(catalog, "google_ads.campaigns", start, None)
    assert _first_day(caveat) == start


@pytest.mark.xfail(
    strict=True,
    reason="BUG GADS-W2: the compiler dates the restatement boundary by intraday_today, but the daily "
    "re-pull books its days by account_today ([daily] timezone first); a west [daily] zone leaves "
    "the re-pull's first day outside the caveat",
)
def test_the_wall_clock_caveat_follows_the_daily_zone_the_re_pull_uses(
    monkeypatch: pytest.MonkeyPatch, catalog: Catalog
) -> None:
    """Ruling #12: the daily window ends on the last complete day in ``[daily] timezone`` (the westernmost
    account), while the hourly jobs keep ``[intraday] timezone``. At 02:00 UTC it is already 2 December in
    Berlin but still 1 December in Los Angeles: the next daily run re-pulls from 31 October, so a window
    ending on 31 October may still change and the caveat must say so."""
    monkeypatch.setenv("DAILY__TIMEZONE", "America/Los_Angeles")
    monkeypatch.setenv("INTRADAY__TIMEZONE", "Europe/Berlin")
    _freeze(monkeypatch, datetime(2026, 12, 2, 2, 0, tzinfo=UTC))
    start = trailing_window(account_today(), RE_PULL_DAYS).start
    assert start == date(2026, 10, 31)
    caveats = _restatement(catalog, "google_ads.campaigns", start, None)
    assert caveats, "a window ending on the re-pull's first day carries no restatement caveat"
    assert _first_day(caveats[0]) == start
