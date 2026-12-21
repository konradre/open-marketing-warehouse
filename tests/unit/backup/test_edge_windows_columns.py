"""Edge cases of the shared date windows and column hints: one-day and reversed windows, month, leap-day and
year boundaries, the intraday day across time zones and DST, and the not-null column hint."""

from __future__ import annotations

import time
from collections.abc import Iterator
from datetime import UTC, date, datetime, timedelta, timezone
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

import pytest

from omw.sources.columns import column
from omw.sources.search_console.windows import search_console_today
from omw.sources.windows import (
    Window,
    account_today,
    intraday_today,
    intraday_window,
    today_in,
    trailing_window,
    utc_today,
)


def test_a_one_day_window_has_one_day_and_a_reversed_one_is_refused() -> None:
    day = Window(date(2026, 3, 1), date(2026, 3, 1))
    assert day.days == 1 and list(day) == [date(2026, 3, 1)] and str(day) == "2026-03-01..2026-03-01"
    with pytest.raises(ValueError, match="ends before it starts"):
        Window(date(2026, 3, 2), date(2026, 3, 1))


def test_a_window_iterates_oldest_first_over_a_leap_day_and_twice_the_same() -> None:
    window = Window(date(2028, 2, 27), date(2028, 3, 1))
    assert list(window) == [date(2028, 2, 27), date(2028, 2, 28), date(2028, 2, 29), date(2028, 3, 1)]
    assert list(window) == list(window) and window.days == 4


def test_windows_compare_by_start_then_end_and_hash_as_values() -> None:
    a = Window(date(2026, 1, 1), date(2026, 1, 31))
    b = Window(date(2026, 1, 1), date(2026, 2, 1))
    c = Window(date(2026, 1, 2), date(2026, 1, 3))
    assert sorted([c, b, a]) == [a, b, c]
    assert {a, Window(date(2026, 1, 1), date(2026, 1, 31))} == {a}


@pytest.mark.parametrize(
    ("today", "days", "expected"),
    [
        (date(2026, 1, 1), 1, Window(date(2025, 12, 31), date(2025, 12, 31))),  # year boundary
        (date(2028, 3, 1), 2, Window(date(2028, 2, 28), date(2028, 2, 29))),  # leap day
        (date(2026, 3, 1), 28, Window(date(2026, 2, 1), date(2026, 2, 28))),  # a whole February
        (date(2026, 10, 5), 7, Window(date(2026, 9, 28), date(2026, 10, 4))),
    ],
)
def test_the_trailing_window_ends_yesterday_and_holds_exactly_days(
    today: date, days: int, expected: Window
) -> None:
    window = trailing_window(today, days)
    assert window == expected and window.days == days and today not in list(window)


@pytest.mark.parametrize("days", [0, -3])
def test_a_trailing_window_of_no_days_is_refused(days: int) -> None:
    with pytest.raises(ValueError, match="ends before it starts"):
        trailing_window(date(2026, 10, 5), days)


def test_the_intraday_window_spans_month_and_year_ends() -> None:
    assert intraday_window(date(2027, 1, 1)) == Window(date(2026, 12, 31), date(2027, 1, 1))
    assert intraday_window(date(2028, 3, 1)).days == 2


@pytest.fixture
def host_zone(monkeypatch: pytest.MonkeyPatch) -> Iterator[None]:
    """A host far behind UTC, so a naive time read as host-local lands on another UTC day."""
    monkeypatch.setenv("TZ", "America/Los_Angeles")
    time.tzset()
    yield
    monkeypatch.undo()
    time.tzset()


def test_intraday_today_rolls_over_at_local_midnight_on_a_dst_day(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("INTRADAY__TIMEZONE", "America/New_York")
    # 2026-11-01 is the US fall-back day: EDT (UTC-4) until 06:00 UTC, EST (UTC-5) after.
    assert intraday_today(datetime(2026, 11, 1, 3, 59, tzinfo=UTC)) == date(2026, 10, 31)
    assert intraday_today(datetime(2026, 11, 1, 4, 0, tzinfo=UTC)) == date(2026, 11, 1)
    assert intraday_today(datetime(2026, 11, 2, 4, 59, tzinfo=UTC)) == date(2026, 11, 1)
    assert intraday_today(datetime(2026, 11, 2, 5, 0, tzinfo=UTC)) == date(2026, 11, 2)


def test_intraday_today_with_an_unknown_zone_fails_loudly(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("INTRADAY__TIMEZONE", "Mars/Olympus_Mons")
    with pytest.raises(ZoneInfoNotFoundError):
        intraday_today(datetime(2026, 11, 28, 12, 0, tzinfo=UTC))


def test_intraday_today_takes_a_naive_time_as_utc_like_every_other_clock(
    host_zone: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.delenv("INTRADAY__TIMEZONE", raising=False)
    # 20:00 UTC wall-clock on the 28th. Read as Los Angeles time it is 04:00 UTC on the 29th.
    assert intraday_today(datetime(2026, 11, 28, 20, 0)) == date(2026, 11, 28)


def test_every_day_clock_takes_a_naive_time_as_utc_on_any_host(
    host_zone: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Each time is picked so that reading it as Los Angeles time (UTC-8 in November, so 8 hours later in UTC)
    lands on another day in the clock's zone."""
    monkeypatch.setenv("INTRADAY__TIMEZONE", "Asia/Tokyo")
    monkeypatch.setenv("DAILY__TIMEZONE", "America/New_York")
    tokyo_evening = datetime(2026, 11, 28, 10, 0)  # 19:00 on the 28th in Tokyo; as LA time, 03:00 on the 29th
    ny_late = datetime(2026, 11, 28, 2, 0)  # 21:00 on the 27th in New York; as LA time, 05:00 on the 28th
    utc_evening = datetime(2026, 11, 28, 20, 0)  # as LA time, 04:00 UTC on the 29th
    pacific_late = datetime(2026, 11, 28, 2, 0)  # 18:00 on the 27th in Mountain View; as LA time, the 28th
    assert (
        intraday_today(tokyo_evening)
        == intraday_today(tokyo_evening.replace(tzinfo=UTC))
        == date(2026, 11, 28)
    )
    assert account_today(ny_late) == account_today(ny_late.replace(tzinfo=UTC)) == date(2026, 11, 27)
    assert utc_today(utc_evening) == utc_today(utc_evening.replace(tzinfo=UTC)) == date(2026, 11, 28)
    assert search_console_today(pacific_late) == date(2026, 11, 27)
    assert search_console_today(pacific_late.replace(tzinfo=UTC)) == date(2026, 11, 27)


@pytest.mark.parametrize(
    ("naive", "expected"),
    [
        (datetime(2026, 12, 31, 23, 59), date(2026, 12, 31)),  # last minute of the year stays in it
        (datetime(2027, 1, 1, 0, 0), date(2027, 1, 1)),  # midnight UTC is the new day, not the old one
        (datetime(2028, 2, 29, 23, 30), date(2028, 2, 29)),  # leap day
    ],
)
def test_the_utc_day_of_a_naive_time_is_its_own_date_at_day_boundaries(
    host_zone: None, naive: datetime, expected: date
) -> None:
    assert utc_today(naive) == expected
    assert today_in(ZoneInfo("UTC"), naive) == expected


def test_a_naive_time_rolls_the_local_day_at_local_midnight_not_the_hosts(host_zone: None) -> None:
    tokyo = ZoneInfo("Asia/Tokyo")  # UTC+9, no DST
    assert today_in(tokyo, datetime(2026, 11, 28, 14, 59)) == date(2026, 11, 28)
    assert today_in(tokyo, datetime(2026, 11, 28, 15, 0)) == date(2026, 11, 29)


def test_an_aware_time_in_another_zone_is_converted_not_relabelled(host_zone: None) -> None:
    perth = datetime(2026, 11, 29, 2, 0, tzinfo=timezone(timedelta(hours=8)))  # 18:00 UTC on the 28th
    assert utc_today(perth) == date(2026, 11, 28)
    assert today_in(ZoneInfo("Asia/Tokyo"), perth) == date(2026, 11, 29)


def test_a_column_hint_is_typed_not_null_and_a_fresh_dict_each_time() -> None:
    first = column("decimal")
    assert first == {"data_type": "decimal", "nullable": False}
    first["nullable"] = True
    assert column("decimal") == {"data_type": "decimal", "nullable": False}
    assert column("timestamp")["data_type"] == "timestamp"
