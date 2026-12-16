"""Round 2 of time: day edges between time zones, DST, leap days, the restatement edge on them, windows
outside the calendar ``date`` can hold, and what a comparison caveat says about the two windows."""

from __future__ import annotations

from datetime import UTC, date, datetime, timedelta
from typing import Any

import pytest

import omw.sources.windows as windows
from omw.metrics import Catalog, MetricRequest, Plan, TimeRange, compile_request, relative_range
from omw.metrics.runner import plan_request
from omw.metrics.server import query_metrics_payload
from tests.unit.metrics.conftest import TODAY


def _freeze(monkeypatch: pytest.MonkeyPatch, instant: datetime, zone: str) -> None:
    class Frozen(datetime):
        @classmethod
        def now(cls, tz: Any = None) -> datetime:  # type: ignore[override]
            return instant

    monkeypatch.setattr(windows, "datetime", Frozen)
    monkeypatch.setenv("INTRADAY__TIMEZONE", zone)


def _range(start: str, end: str) -> TimeRange:
    return TimeRange(start=date.fromisoformat(start), end=date.fromisoformat(end))


@pytest.mark.parametrize(
    ("instant", "zone", "today"),
    [
        # Clocks go back at 01:00 UTC on 25 October 2026: 00:30 UTC is 01:30 BST, already the 25th.
        (datetime(2026, 10, 25, 0, 30, tzinfo=UTC), "Europe/London", date(2026, 10, 25)),
        # Clocks go forward at 01:00 UTC on 29 March 2026: 23:30 UTC on the 28th is still the 28th.
        (datetime(2026, 3, 28, 23, 30, tzinfo=UTC), "Europe/London", date(2026, 3, 28)),
        (datetime(2026, 3, 29, 1, 0, tzinfo=UTC), "Europe/London", date(2026, 3, 29)),
        # Behind UTC: 03:00 UTC on 1 March is still the last day of February in Los Angeles (PST).
        (datetime(2028, 3, 1, 3, 0, tzinfo=UTC), "America/Los_Angeles", date(2028, 2, 29)),
        (datetime(2027, 1, 1, 7, 59, tzinfo=UTC), "America/Los_Angeles", date(2026, 12, 31)),
    ],
)
def test_today_and_the_restatement_edge_follow_the_accounts_day_across_dst_and_year_ends(
    catalog: Catalog, monkeypatch: pytest.MonkeyPatch, instant: datetime, zone: str, today: date
) -> None:
    _freeze(monkeypatch, instant, zone)
    plan = compile_request(catalog, MetricRequest(metrics=["meta_clicks"], time_range="today"), today=None)
    assert f"date BETWEEN '{today}' AND '{today}'" in plan.sql and plan.reaches_today
    boundary = today - timedelta(days=28)
    assert f"meta_ads.campaigns: days from {boundary} on" in " ".join(plan.caveats)
    assert f"meta_ads.campaigns: {today} is not over" in " ".join(plan.caveats)


@pytest.mark.parametrize(
    ("report", "metric", "days"),
    [("ga4.core", "sessions", 3), ("linkedin_ads.campaigns", "linkedin_clicks", 7)],
)
def test_the_restatement_edge_counts_the_leap_day(
    catalog: Catalog, report: str, metric: str, days: int
) -> None:
    """On 1 March 2028 the 3-day window starts on 27 February (29, 28, 27 back), the 7-day one
    on 23 February."""
    today = date(2028, 3, 1)
    first = {3: date(2028, 2, 27), 7: date(2028, 2, 23)}[days]
    settled = compile_request(
        catalog,
        MetricRequest(
            metrics=[metric], time_range=TimeRange(start=date(2028, 2, 1), end=first - timedelta(1))
        ),
        today,
    )
    assert not any("restatement window" in c for c in settled.caveats)
    inside = compile_request(
        catalog, MetricRequest(metrics=[metric], time_range=TimeRange(start=first, end=first)), today
    )
    assert f"{report}: days from {first} on are inside the source's {days}-day" in " ".join(inside.caveats)


@pytest.mark.parametrize(
    ("today", "name", "start", "end"),
    [
        (date(2028, 3, 1), "yesterday", date(2028, 2, 29), date(2028, 2, 29)),
        (date(2028, 3, 1), "last_7_days", date(2028, 2, 23), date(2028, 2, 29)),
        (date(2028, 3, 1), "last_30_days", date(2028, 1, 31), date(2028, 2, 29)),
        (date(2028, 3, 1), "last_month", date(2028, 2, 1), date(2028, 2, 29)),
        (date(2028, 3, 1), "month_to_date", date(2028, 3, 1), date(2028, 3, 1)),
        (date(2027, 1, 1), "year_to_date", date(2027, 1, 1), date(2027, 1, 1)),
        (date(2027, 1, 1), "last_90_days", date(2026, 10, 3), date(2026, 12, 31)),
        (date(2027, 1, 1), "yesterday", date(2026, 12, 31), date(2026, 12, 31)),
        (date(2028, 2, 29), "year_to_date", date(2028, 1, 1), date(2028, 2, 29)),
    ],
)
def test_named_ranges_on_month_year_and_leap_edges(today: date, name: str, start: date, end: date) -> None:
    window = relative_range(name, today)  # type: ignore[arg-type]
    assert (window.start, window.end) == (start, end)
    assert window.days == (end - start).days + 1


def test_a_window_wholly_after_today_does_not_include_today(catalog: Catalog) -> None:
    plan = compile_request(
        catalog, MetricRequest(metrics=["sessions"], time_range=_range("2026-12-01", "2026-12-31")), TODAY
    )
    assert not plan.reaches_today
    assert not any(f"{TODAY} is not over" in caveat for caveat in plan.caveats)


def test_a_window_from_yesterday_to_today_includes_today(catalog: Catalog) -> None:
    yesterday = TODAY - timedelta(days=1)
    plan = compile_request(
        catalog, MetricRequest(metrics=["sessions"], time_range=TimeRange(start=yesterday, end=TODAY)), TODAY
    )
    assert plan.reaches_today and any(f"{TODAY} is not over" in c for c in plan.caveats)


@pytest.mark.parametrize(
    ("compare", "current", "previous_days"),
    [
        # 28 February to 1 March 2029, a month back: 28 January to 1 February, 5 days against 2.
        ("month", ("2029-02-28", "2029-03-01"), 5),
        # A year back lands in leap 2028: 28 February to 1 March is 3 days against 2.
        ("year", ("2029-02-28", "2029-03-01"), 3),
    ],
)
def test_a_longer_previous_window_is_never_called_shorter(
    catalog: Catalog, compare: str, current: tuple[str, str], previous_days: int
) -> None:
    request = MetricRequest(metrics=["sessions"], time_range=_range(*current), compare=compare)  # type: ignore[arg-type]
    plan = compile_request(catalog, request, date(2029, 6, 1))
    assert plan.comparison is not None and plan.comparison.previous.days == previous_days
    assert plan.comparison.previous.days > plan.comparison.current.days
    assert not any("shorter" in caveat for caveat in plan.caveats), plan.caveats


def test_a_whole_leap_february_against_the_february_before_is_a_calendar_month(catalog: Catalog) -> None:
    plan = compile_request(
        catalog,
        MetricRequest(metrics=["sessions"], time_range=_range("2028-02-01", "2028-02-29"), compare="year"),
        date(2028, 6, 1),
    )
    assert plan.comparison is not None
    assert (plan.comparison.previous.start, plan.comparison.previous.end) == (
        date(2027, 2, 1),
        date(2027, 2, 28),
    )
    assert "date BETWEEN '2027-02-01' AND '2027-02-28'" in plan.sql
    assert plan.caveats == []


def _execute(sql: str) -> tuple[list[str], list[list[Any]]]:
    return [], []


@pytest.mark.parametrize(
    ("time_range", "compare"),
    [
        ({"start": "0001-01-01", "end": "0001-01-03"}, "previous_period"),
        ({"start": "0001-01-01", "end": "0001-01-03"}, "week"),
        ({"start": "0001-01-01", "end": "0001-01-03"}, "month"),
        ({"start": "9999-12-01", "end": "9999-12-31"}, "previous_period"),
        ({"start": "9999-12-01", "end": "9999-12-31"}, "month"),
    ],
)
def test_a_window_at_the_end_of_the_calendar_is_answered_never_raised(
    catalog: Catalog, time_range: dict[str, str], compare: str
) -> None:
    payload = query_metrics_payload(catalog, _execute, ["sessions"], time_range, compare=compare, today=TODAY)  # type: ignore[arg-type]
    assert payload["mood"] in {"serve", "disclose", "refuse"}
    if time_range["start"] == "0001-01-01":  # there is no earlier window to compare with
        assert payload["mood"] == "refuse"


def test_a_utc_source_day_still_in_progress_is_never_served_as_settled(
    catalog: Catalog, monkeypatch: pytest.MonkeyPatch
) -> None:
    """20:00 UTC on 4 October is 09:00 on 5 October in Auckland. ``yesterday`` there is 4 October, which for
    Stripe (dated in UTC) still has four hours of payments to come."""
    _freeze(monkeypatch, datetime(2026, 10, 4, 20, 0, tzinfo=UTC), "Pacific/Auckland")
    planned = plan_request(
        catalog,
        MetricRequest(metrics=["revenue"], filters={"currency": "USD"}, time_range="yesterday"),
        today=None,
    )
    assert isinstance(planned, Plan)
    settled = "'2026-10-04'" not in planned.sql  # resolved to a UTC day that is over
    disclosed = any("2026-10-04" in c and "not over" in c for c in planned.caveats)
    assert settled or disclosed, (planned.sql, planned.caveats)


@pytest.mark.parametrize("metric", ["revenue", "meta_spend"])
def test_a_pinned_today_pins_the_utc_sources_too(
    catalog: Catalog, monkeypatch: pytest.MonkeyPatch, metric: str
) -> None:
    """The eval pins ``today``; a Stripe or Twenty plan must not read the wall clock behind it, or the same
    question gets other caveats on another day. ``today`` pinned to 1 October, the clock in December."""
    _freeze(monkeypatch, datetime(2026, 12, 17, 12, 0, tzinfo=UTC), "UTC")
    pinned = date(2026, 10, 1)
    request = MetricRequest(metrics=[metric], filters={"currency": "USD"}, time_range="today")
    planned = compile_request(catalog, request, today=pinned)
    assert planned.reaches_today
    assert any("2026-10-01" in c and "not over" in c for c in planned.caveats), planned.caveats


def test_a_utc_today_given_beside_today_dates_the_utc_sources(catalog: Catalog) -> None:
    """Ahead of UTC: the accounts are on 2 October, Stripe's UTC day is still 1 October."""
    request = MetricRequest(metrics=["revenue"], filters={"currency": "USD"}, time_range="yesterday")
    planned = compile_request(catalog, request, today=date(2026, 10, 2), utc_today=date(2026, 10, 1))
    assert planned.reaches_today
    assert any("2026-10-01" in c and "not over" in c for c in planned.caveats), planned.caveats
