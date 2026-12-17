"""Slices ruling #12: a daily window ends on the last day that is over where the platform books it, never on
the host's calendar. Google Ads, Meta and GA4 book days in the account's (property's) zone, the configured
``[intraday] timezone``; LinkedIn's adAnalytics books them in UTC whatever the account's zone."""

from __future__ import annotations

from datetime import UTC, date, datetime, timedelta, timezone
from typing import Any

import pytest

from omw.sources import windows

NOW = datetime(2026, 12, 2, 4, 0, tzinfo=UTC)  # the daily job's default hour: 20:00 on 1 Dec in Los Angeles


def test_the_account_day_is_today_in_the_configured_zone(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("INTRADAY__TIMEZONE", "America/Los_Angeles")
    assert windows.account_today(NOW) == date(2026, 12, 1)
    assert windows.trailing_window(windows.account_today(NOW), 7).end == date(2026, 11, 30)


def test_the_daily_zone_wins_over_the_intraday_one(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("INTRADAY__TIMEZONE", "Asia/Tokyo")
    monkeypatch.setenv("DAILY__TIMEZONE", "America/Los_Angeles")
    assert windows.account_today(NOW) == date(2026, 12, 1)
    assert windows.intraday_today(NOW) == date(2026, 12, 2)  # the hourly jobs' live day does not move


def test_without_a_configured_zone_the_account_day_is_utc(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("INTRADAY__TIMEZONE", raising=False)
    monkeypatch.delenv("DAILY__TIMEZONE", raising=False)
    assert windows.account_today(NOW) == date(2026, 12, 2)


def test_the_search_console_day_is_pacific() -> None:
    from omw.sources.search_console.windows import search_console_today

    assert search_console_today(NOW) == date(2026, 12, 1)  # 20:00 on 1 Dec in Mountain View


def test_the_utc_day_ignores_the_zone_of_the_clock_it_reads() -> None:
    perth = NOW.astimezone(timezone(timedelta(hours=8)))  # 12:00 on 2 Dec in Perth, 04:00 UTC
    late = datetime(2026, 12, 1, 22, 0, tzinfo=UTC).astimezone(timezone(timedelta(hours=8)))  # 06:00 2 Dec
    assert windows.utc_today(perth) == date(2026, 12, 2)
    assert windows.utc_today(late) == date(2026, 12, 1)


class _StopError(Exception):
    pass


@pytest.mark.parametrize(
    ("module", "clock", "window_fn", "call"),
    [
        ("omw.sources.ga4.source", "account_today", "trailing_window", "ga4"),
        ("omw.sources.meta_ads.source", "account_today", "cadence_window", "meta_ads"),
        ("omw.sources.linkedin_ads.source", "utc_today", "trailing_window", "linkedin_ads"),
        ("omw.sources.search_console.source", "search_console_today", "daily_window", "search_console"),
    ],
)
def test_each_source_ends_its_default_window_on_its_platform_day(
    monkeypatch: pytest.MonkeyPatch, module: str, clock: str, window_fn: str, call: str
) -> None:
    """The default ``today`` comes from the platform's day helper, not ``date.today()``."""
    import importlib

    mod = importlib.import_module(module)
    platform_day = date(2031, 1, 2)
    seen: list[Any] = []
    monkeypatch.setattr(mod, clock, lambda *a, **k: platform_day)

    def spy(*args: Any, **kwargs: Any) -> Any:
        seen.append(args)
        raise _StopError

    monkeypatch.setattr(mod, window_fn, spy)
    with pytest.raises(Exception) as caught:
        if call == "ga4":
            mod.ga4(property_ids=["1"], client=object())
        elif call == "meta_ads":
            mod.meta_ads(account_ids=["1"], access_token="token")
        elif call == "search_console":
            mod.search_console(site_urls=["sc-domain:example.com"], client=object())
        else:
            mod.linkedin_ads(
                account_ids=["1"], client_id="id", client_secret="secret", refresh_token="refresh"
            )
    assert seen, caught.value
    assert platform_day in seen[0]
