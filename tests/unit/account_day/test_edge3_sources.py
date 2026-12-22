"""Round 3: each source's and pipeline's default day (slices ruling #12), read from a frozen clock and the
configured zones, never patched day helpers. Google Ads, Meta and GA4 end their daily windows on the last
day over in ``[daily] timezone`` (else ``[intraday] timezone``); LinkedIn on the last UTC day; Search Console
on the last Pacific day. The hourly ``today`` jobs keep ``[intraday] timezone``'s live day whatever ``[daily]
timezone`` says.

Synthetic ids and fake clients only; nothing leaves the process.
"""

from __future__ import annotations

from datetime import UTC, date, datetime, timedelta
from types import SimpleNamespace
from typing import Any

import pytest

import omw.pipelines.ga4 as ga4_pipeline
import omw.pipelines.google_ads as google_ads_pipeline
import omw.pipelines.meta_ads as meta_pipeline
import omw.sources.search_console.windows as sc_windows
import omw.sources.windows as windows
from omw.pacing import MetaPacer
from omw.sources.ga4 import ga4
from omw.sources.google_ads import RE_PULL_DAYS, google_ads
from omw.sources.linkedin_ads import linkedin_ads
from omw.sources.meta_ads import meta_ads
from omw.sources.search_console import search_console
from omw.sources.windows import Window
from tests.unit.ga4.conftest import PROPERTY, FakeGA4Client
from tests.unit.google_ads.conftest import CUSTOMER, FakeGoogleAdsClient
from tests.unit.linkedin_ads.conftest import ACCOUNT as LINKEDIN_ACCOUNT
from tests.unit.linkedin_ads.conftest import VERSION as LINKEDIN_VERSION
from tests.unit.meta_ads.conftest import ACCOUNT as META_ACCOUNT
from tests.unit.meta_ads.conftest import FakeAccount
from tests.unit.search_console.conftest import SITE, FakeSearchConsoleClient

TOKYO_MIDNIGHT = datetime(2026, 12, 1, 15, 0, tzinfo=UTC)
"""00:00 on 2 December in Tokyo, 07:00 on 1 December in Los Angeles, 15:00 on 1 December in UTC."""


def _zones(monkeypatch: pytest.MonkeyPatch, daily: str | None = None, intraday: str | None = None) -> None:
    for key, value in (("DAILY__TIMEZONE", daily), ("INTRADAY__TIMEZONE", intraday)):
        if value is None:
            monkeypatch.delenv(key, raising=False)
        else:
            monkeypatch.setenv(key, value)


def _freeze(monkeypatch: pytest.MonkeyPatch, now: datetime) -> None:
    """Freeze the clock the day helpers read (the shared ones and Search Console's)."""

    class FrozenDateTime(datetime):
        @classmethod
        def now(cls, tz: Any = None) -> datetime:  # type: ignore[override]
            return now if tz is None else now.astimezone(tz)

    monkeypatch.setattr(windows, "datetime", FrozenDateTime)
    monkeypatch.setattr(sc_windows, "datetime", FrozenDateTime)


def _logged(source: Any) -> tuple[date, date]:
    rows = list(source.resources["sync_windows"])
    assert rows
    assert len({(r["window_start"], r["window_end"]) for r in rows}) == 1
    return rows[0]["window_start"], rows[0]["window_end"]


def _meta_source(**kwargs: Any) -> Any:
    pacer = MetaPacer()
    return meta_ads(
        account_ids=[META_ACCOUNT], accounts={META_ACCOUNT: FakeAccount(pacer=pacer)}, pacer=pacer, **kwargs
    )


# --- the daily sources: [daily] timezone, else [intraday] timezone --------------------------------------


def test_google_ads_ends_on_the_westernmost_daily_zone_not_the_eastern_intraday_one(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """11:00 UTC on 1 January 2027 is 2 January in Kiritimati but 31 December at UTC-12: with accounts in
    both, ``[daily] timezone`` is the westernmost and the window ends on 30 December, the last day over in
    both."""
    _zones(monkeypatch, daily="Etc/GMT+12", intraday="Pacific/Kiritimati")
    _freeze(monkeypatch, datetime(2027, 1, 1, 11, 0, tzinfo=UTC))
    source = google_ads(customer_ids=[CUSTOMER], client=FakeGoogleAdsClient(), entities=False)
    end = date(2026, 12, 30)
    assert _logged(source) == (end - timedelta(days=RE_PULL_DAYS - 1), end)


def test_google_ads_with_only_a_daily_zone_ends_on_its_yesterday(monkeypatch: pytest.MonkeyPatch) -> None:
    """``[intraday] timezone`` stays at the shipped UTC; ``[daily] timezone`` alone moves the daily window."""
    _zones(monkeypatch, daily="Pacific/Kiritimati")
    _freeze(monkeypatch, datetime(2026, 12, 31, 10, 0, tzinfo=UTC))  # Kiritimati's new year
    source = google_ads(customer_ids=[CUSTOMER], client=FakeGoogleAdsClient(), entities=False)
    assert _logged(source)[1] == date(2026, 12, 31)


def test_an_explicit_today_overrides_every_configured_zone(monkeypatch: pytest.MonkeyPatch) -> None:
    _zones(monkeypatch, daily="Pacific/Kiritimati", intraday="Etc/GMT+12")
    _freeze(monkeypatch, datetime(2026, 12, 31, 10, 0, tzinfo=UTC))
    source = google_ads(
        customer_ids=[CUSTOMER], client=FakeGoogleAdsClient(), entities=False, today=date(2026, 6, 15)
    )
    assert _logged(source)[1] == date(2026, 6, 14)


@pytest.mark.parametrize(
    ("daily", "intraday", "expected_end"),
    [
        ("Asia/Tokyo", None, date(2026, 12, 1)),  # Tokyo's 1 December just ended
        (None, "Asia/Tokyo", date(2026, 12, 1)),  # the intraday zone stands in for an unset daily one
        ("America/Los_Angeles", "Asia/Tokyo", date(2026, 11, 30)),  # 07:00 on 1 December in LA
        (None, None, date(2026, 11, 30)),  # UTC: 15:00 on 1 December
    ],
)
def test_ga4_ends_on_the_last_day_over_in_the_configured_zone_at_its_midnight(
    monkeypatch: pytest.MonkeyPatch, daily: str | None, intraday: str | None, expected_end: date
) -> None:
    _zones(monkeypatch, daily=daily, intraday=intraday)
    _freeze(monkeypatch, TOKYO_MIDNIGHT)
    source = ga4(property_ids=[PROPERTY], client=FakeGA4Client(), days=3)
    assert _logged(source) == (expected_end - timedelta(days=2), expected_end)


@pytest.mark.parametrize(("mode", "days"), [("daily", 7), ("weekly", 28)])
def test_meta_daily_and_weekly_windows_end_on_the_daily_zone_yesterday(
    monkeypatch: pytest.MonkeyPatch, mode: str, days: int
) -> None:
    _zones(monkeypatch, daily="America/Los_Angeles", intraday="Asia/Tokyo")
    _freeze(monkeypatch, TOKYO_MIDNIGHT)
    end = date(2026, 11, 30)  # 1 December is still running in Los Angeles
    assert _logged(_meta_source(mode=mode)) == (end - timedelta(days=days - 1), end)


# --- the platform-fixed days: LinkedIn (UTC) and Search Console (Pacific) --------------------------------


@pytest.mark.parametrize(
    ("now", "expected_end"),
    [
        (datetime(2026, 12, 31, 10, 0, tzinfo=UTC), date(2026, 12, 30)),  # Kiritimati's 1 January
        (datetime(2027, 1, 1, 0, 0, tzinfo=UTC), date(2026, 12, 31)),  # UTC midnight: 31 December is over
        (datetime(2027, 1, 1, 11, 59, tzinfo=UTC), date(2026, 12, 31)),  # still 31 December at UTC-12
    ],
)
def test_linkedin_ends_on_the_utc_yesterday_whatever_zone_is_configured(
    monkeypatch: pytest.MonkeyPatch, now: datetime, expected_end: date
) -> None:
    from omw.sources.linkedin_ads.auth import LinkedInAuth

    _zones(monkeypatch, daily="Pacific/Kiritimati", intraday="Etc/GMT+12")
    _freeze(monkeypatch, now)
    source = linkedin_ads(
        account_ids=[LINKEDIN_ACCOUNT],
        auth=LinkedInAuth(LINKEDIN_VERSION, token_provider=lambda: "test-token"),
        days=5,
    )
    assert _logged(source) == (expected_end - timedelta(days=4), expected_end)


@pytest.mark.parametrize(
    ("now", "expected_end"),
    [
        (datetime(2026, 12, 2, 4, 0, tzinfo=UTC), date(2026, 11, 30)),  # 20:00 on 1 December in Pacific
        (datetime(2026, 11, 2, 8, 0, tzinfo=UTC), date(2026, 11, 1)),  # Pacific midnight after the fall back
        (datetime(2026, 11, 2, 7, 59, tzinfo=UTC), date(2026, 10, 31)),  # the 25-hour 1 November not over yet
        (datetime(2026, 3, 9, 7, 0, tzinfo=UTC), date(2026, 3, 8)),  # Pacific midnight after spring forward
    ],
)
def test_search_console_ends_on_the_pacific_yesterday_whatever_zone_is_configured(
    monkeypatch: pytest.MonkeyPatch, now: datetime, expected_end: date
) -> None:
    _zones(monkeypatch, daily="Asia/Tokyo", intraday="Pacific/Kiritimati")
    _freeze(monkeypatch, now)
    source = search_console(site_urls=[SITE], client=FakeSearchConsoleClient())
    assert _logged(source)[1] == expected_end


# --- the hourly jobs keep the intraday day ---------------------------------------------------------------


@pytest.mark.parametrize(
    ("now", "live_day"),
    [
        (TOKYO_MIDNIGHT, date(2026, 12, 2)),
        (TOKYO_MIDNIGHT - timedelta(microseconds=1), date(2026, 12, 1)),
    ],
)
def test_the_hourly_meta_job_hands_run_the_intraday_live_day_not_the_daily_zone(
    monkeypatch: pytest.MonkeyPatch, now: datetime, live_day: date
) -> None:
    monkeypatch.setenv("SOURCES__META_ADS__ACCOUNT_IDS", '["100000000000001"]')
    _zones(monkeypatch, daily="America/Los_Angeles", intraday="Asia/Tokyo")
    _freeze(monkeypatch, now)
    seen: list[dict[str, Any]] = []

    def fake_run(_pipeline: Any, mode: Any, *_args: Any, **kwargs: Any) -> meta_pipeline.RunResult:
        seen.append({"mode": mode, **kwargs})
        return meta_pipeline.RunResult(mode)

    monkeypatch.setattr(meta_pipeline, "run", fake_run)
    monkeypatch.setattr(meta_pipeline, "build_pipeline", lambda: object())
    assert meta_pipeline.main(["today"]) == 0
    (call,) = seen
    assert (call["mode"], call["today"]) == ("today", live_day)


@pytest.mark.parametrize("module", [google_ads_pipeline, ga4_pipeline])
def test_the_hourly_google_ads_and_ga4_jobs_load_the_intraday_day_and_the_one_before(
    monkeypatch: pytest.MonkeyPatch, module: Any
) -> None:
    """At Tokyo midnight with Los Angeles as the daily zone: the live day is Tokyo's 2 December."""
    _zones(monkeypatch, daily="America/Los_Angeles", intraday="Asia/Tokyo")
    _freeze(monkeypatch, TOKYO_MIDNIGHT)
    seen: dict[str, Any] = {}
    monkeypatch.setattr(module, "build_pipeline", lambda: None)
    monkeypatch.setattr(module, "run_daily", lambda _p, **kwargs: seen.update(kwargs) or {})
    assert module.main(["today"]) == 0
    assert seen["window"] == Window(date(2026, 12, 1), date(2026, 12, 2))


class _StopError(Exception):
    pass


def _spy_meta_run(monkeypatch: pytest.MonkeyPatch, mode: str) -> dict[str, Any]:
    """Call ``run`` with no ``today``; record the day it hands the source, then stop."""
    seen: dict[str, Any] = {}

    def spy(**kwargs: Any) -> Any:
        seen.update(kwargs)
        raise _StopError

    monkeypatch.setattr(meta_pipeline, "meta_ads", spy)
    pipeline = SimpleNamespace(has_pending_data=False)
    with pytest.raises(_StopError):
        meta_pipeline.run(pipeline, mode, [META_ACCOUNT], record_ops=False, apply_sql=False)  # type: ignore[arg-type]
    return seen


def test_a_daily_meta_run_without_a_day_takes_the_daily_zone(monkeypatch: pytest.MonkeyPatch) -> None:
    _zones(monkeypatch, daily="America/Los_Angeles", intraday="Asia/Tokyo")
    _freeze(monkeypatch, TOKYO_MIDNIGHT)
    assert _spy_meta_run(monkeypatch, "daily")["today"] == date(2026, 12, 1)


def test_an_hourly_meta_run_without_a_day_keeps_the_intraday_live_day(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """``account_today`` moves the daily windows to ``[daily] timezone`` "without moving the hourly jobs'
    live day": a ``today`` run must still load Tokyo's 2 December, not Los Angeles's 1 December."""
    _zones(monkeypatch, daily="America/Los_Angeles", intraday="Asia/Tokyo")
    _freeze(monkeypatch, TOKYO_MIDNIGHT)
    assert _spy_meta_run(monkeypatch, "today")["today"] == date(2026, 12, 2)


def test_the_meta_source_hourly_cadence_without_a_day_ends_on_the_intraday_live_day(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _zones(monkeypatch, daily="America/Los_Angeles", intraday="Asia/Tokyo")
    _freeze(monkeypatch, TOKYO_MIDNIGHT)
    assert _logged(_meta_source(mode="today")) == (date(2026, 12, 1), date(2026, 12, 2))


def test_an_hourly_meta_day_with_only_a_daily_zone_stays_on_utc(monkeypatch: pytest.MonkeyPatch) -> None:
    """With ``[daily] timezone`` set and ``[intraday] timezone`` unset, the hourly live day is UTC's (the
    intraday default), not the daily zone's: Kiritimati's 2 December must not reach the hourly window."""
    _zones(monkeypatch, daily="Pacific/Kiritimati")
    _freeze(monkeypatch, TOKYO_MIDNIGHT)  # 05:00 on 2 December in Kiritimati, 15:00 on 1 December in UTC
    assert _spy_meta_run(monkeypatch, "today")["today"] == date(2026, 12, 1)
    assert _logged(_meta_source(mode="today")) == (date(2026, 11, 30), date(2026, 12, 1))
