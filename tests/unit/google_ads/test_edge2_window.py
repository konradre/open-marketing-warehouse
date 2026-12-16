"""Round 2: the re-pull window at its edges. The 30-day conversion lag against the window's first day, month,
year and leap-day boundaries, the account time zone of a "complete" day, and DST around the hourly job.

Synthetic clients and frozen clocks only; nothing leaves the process.
"""

from __future__ import annotations

from datetime import UTC, date, datetime, timedelta
from typing import Any

import pytest

import omw.pipelines.google_ads as pipeline_module
import omw.sources.google_ads.source as source_module
import omw.sources.windows as windows_module
from omw.sources.google_ads import RE_PULL_DAYS, google_ads
from omw.sources.windows import Window
from tests.unit.google_ads.conftest import CUSTOMER, FakeGoogleAdsClient


def _queried_window(today: date) -> Window:
    """The window the daily run asks Google for when it runs on ``today``."""
    client = FakeGoogleAdsClient()
    source = google_ads(customer_ids=[CUSTOMER], client=client, today=today, entities=False)
    list(source.resources["performance_campaigns"])
    (query,) = [q for _, q in client.queries]
    marker = "segments.date BETWEEN '"
    start = query.index(marker) + len(marker)
    return Window(
        date.fromisoformat(query[start : start + 10]), date.fromisoformat(query[start + 17 : start + 27])
    )


def _frozen_clock(monkeypatch: pytest.MonkeyPatch, now: datetime) -> None:
    """Freeze the host clock the source and the window helpers read; ``date.today()`` gives the host's
    UTC day."""

    class FrozenDate(date):
        @classmethod
        def today(cls) -> date:  # type: ignore[override]
            return now.astimezone(UTC).date()

    class FrozenDateTime(datetime):
        @classmethod
        def now(cls, tz: Any = None) -> datetime:  # type: ignore[override]
            return now if tz is None else now.astimezone(tz)

    monkeypatch.setattr(source_module, "date", FrozenDate)
    monkeypatch.setattr(windows_module, "datetime", FrozenDateTime)


# --- the conversion-lag edge -----------------------------------------------------------------------------


@pytest.mark.xfail(
    strict=True,
    reason=(
        "BUG: RE_PULL_DAYS=30 ending yesterday drops the click day of a conversion made on the 30th day "
        "after "
        "the click; the first run that sees that day whole starts one day later; awaits the operator's "
        "slices design ruling"
    ),
)
@pytest.mark.parametrize("click_day", [date(2026, 10, 1), date(2028, 2, 29), date(2026, 12, 31)])
def test_a_conversion_on_the_last_attributed_day_reaches_its_click_day(click_day: date) -> None:
    """Google attributes conversions for up to 30 days after the click (``RE_PULL_DAYS``) and books them on
    the
    click's day. A conversion made on day 30 is complete only once that day is over: the first daily run that
    can see it runs the day after. That run must still re-pull the click's day, or the conversion never
    reaches the warehouse and the day keeps its old count for good."""
    last_attributed_day = click_day + timedelta(days=RE_PULL_DAYS)
    first_run_that_sees_it = last_attributed_day + timedelta(days=1)
    window = _queried_window(first_run_that_sees_it)
    assert window.start <= click_day <= window.end, (click_day, window)


def test_the_window_holds_every_day_up_to_29_days_after_the_click() -> None:
    """The edge test above fails by exactly one day: a conversion on day 29 is still caught."""
    click_day = date(2026, 10, 1)
    run = click_day + timedelta(days=RE_PULL_DAYS - 1) + timedelta(days=1)
    window = _queried_window(run)
    assert window.start == click_day and window.days == RE_PULL_DAYS


# --- calendar boundaries of the default window -----------------------------------------------------------


@pytest.mark.parametrize(
    ("today", "expected"),
    [
        (date(2028, 3, 1), Window(date(2028, 1, 31), date(2028, 2, 29))),  # ends on the leap day
        (date(2028, 3, 30), Window(date(2028, 2, 29), date(2028, 3, 29))),  # starts on the leap day
        (date(2027, 3, 1), Window(date(2027, 1, 30), date(2027, 2, 28))),  # no leap day
        (date(2027, 1, 1), Window(date(2026, 12, 2), date(2026, 12, 31))),  # ends on new year's eve
        (date(2027, 1, 15), Window(date(2026, 12, 16), date(2027, 1, 14))),  # spans the year end
        (date(2026, 11, 1), Window(date(2026, 10, 2), date(2026, 10, 31))),  # month end, DST weekend
    ],
)
def test_the_default_window_is_thirty_whole_days_ending_yesterday_across_calendar_edges(
    today: date, expected: Window
) -> None:
    window = _queried_window(today)
    assert window == expected
    assert window.days == RE_PULL_DAYS and window.end == today - timedelta(days=1)


def test_the_sync_log_records_the_window_that_was_queried() -> None:
    """The freshness and row-count checks trust the log's window: it is the queried one, not a
    recomputation."""
    client = FakeGoogleAdsClient()
    today = date(2028, 3, 1)
    source = google_ads(customer_ids=[CUSTOMER], client=client, today=today)
    (log,) = list(source.resources["sync_windows"])
    assert (log["window_start"], log["window_end"]) == (date(2028, 1, 31), date(2028, 2, 29))
    assert log["mode"] == "daily"


# --- a "complete" day is a day in the account time zone -------------------------------------------------


@pytest.mark.xfail(
    strict=True,
    reason=(
        "BUG: the daily default window ends on the host's yesterday (date.today()), not the last complete "
        "day "
        "in the configured account timezone; at the 04:00 UTC default a US account's live day is loaded as "
        "complete; awaits the operator's slices design ruling"
    ),
)
def test_the_default_daily_window_ends_on_the_last_complete_day_of_the_account(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """``google_ads`` promises "the last 30 complete days" and Google reports days in the account time zone
    (``[intraday] timezone``). At the daily job's default 04:00 UTC it is 20:00 the evening before in Los
    Angeles: that day is still running, so the window ends the day before it."""
    monkeypatch.setenv("INTRADAY__TIMEZONE", "America/Los_Angeles")
    _frozen_clock(monkeypatch, datetime(2026, 12, 2, 4, 0, tzinfo=UTC))
    client = FakeGoogleAdsClient()
    source = google_ads(customer_ids=[CUSTOMER], client=client, entities=False)
    (log,) = list(source.resources["sync_windows"])
    assert log["window_end"] == date(2026, 11, 30)


def test_the_default_daily_window_in_utc_ends_on_the_host_yesterday(monkeypatch: pytest.MonkeyPatch) -> None:
    """With no account time zone configured, UTC is the account day: the window ends on the UTC yesterday."""
    monkeypatch.delenv("INTRADAY__TIMEZONE", raising=False)
    _frozen_clock(monkeypatch, datetime(2026, 12, 2, 4, 0, tzinfo=UTC))
    source = google_ads(customer_ids=[CUSTOMER], client=FakeGoogleAdsClient(), entities=False)
    (log,) = list(source.resources["sync_windows"])
    assert (log["window_start"], log["window_end"]) == (date(2026, 11, 2), date(2026, 12, 1))


# --- the hourly job around DST and UTC day edges ---------------------------------------------------------


@pytest.mark.parametrize(
    ("now", "zone", "expected_today"),
    [
        # Los Angeles leaves DST at 09:00 UTC on 2026-11-01; the local day is 25 hours long.
        (datetime(2026, 11, 1, 6, 59, tzinfo=UTC), "America/Los_Angeles", date(2026, 10, 31)),
        (datetime(2026, 11, 1, 7, 0, tzinfo=UTC), "America/Los_Angeles", date(2026, 11, 1)),
        (datetime(2026, 11, 2, 7, 59, tzinfo=UTC), "America/Los_Angeles", date(2026, 11, 1)),
        (datetime(2026, 11, 2, 8, 0, tzinfo=UTC), "America/Los_Angeles", date(2026, 11, 2)),
        # Kiritimati is UTC+14: its new year starts at 10:00 UTC on new year's eve.
        (datetime(2026, 12, 31, 10, 0, tzinfo=UTC), "Pacific/Kiritimati", date(2027, 1, 1)),
        # A leap day reached from the UTC evening before, in Auckland (UTC+13 in February).
        (datetime(2028, 2, 28, 11, 0, tzinfo=UTC), "Pacific/Auckland", date(2028, 2, 29)),
    ],
)
def test_the_hourly_job_loads_the_account_day_and_the_one_before_across_dst_and_day_edges(
    monkeypatch: pytest.MonkeyPatch, now: datetime, zone: str, expected_today: date
) -> None:
    monkeypatch.setenv("INTRADAY__TIMEZONE", zone)
    _frozen_clock(monkeypatch, now)
    seen: dict[str, Any] = {}
    monkeypatch.setattr(pipeline_module, "build_pipeline", lambda: None)
    monkeypatch.setattr(pipeline_module, "run_daily", lambda _p, **kwargs: seen.update(kwargs) or {})
    assert pipeline_module.main(["today"]) == 0
    assert seen["window"] == Window(expected_today - timedelta(days=1), expected_today)
    assert seen["mode"] == "today" and seen["fail_on_empty"] is False


def test_the_daily_job_passes_no_window_and_keeps_the_empty_window_guard(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """``daily`` leaves the window to the source (30 days ending yesterday) and fails on an empty answer."""
    seen: dict[str, Any] = {}
    monkeypatch.setattr(pipeline_module, "build_pipeline", lambda: None)
    monkeypatch.setattr(pipeline_module, "run_daily", lambda _p, **kwargs: seen.update(kwargs) or {})
    assert pipeline_module.main(["daily"]) == 0
    assert seen == {}


def test_an_unknown_mode_is_refused() -> None:
    with pytest.raises(SystemExit):
        pipeline_module.main(["weekly"])
