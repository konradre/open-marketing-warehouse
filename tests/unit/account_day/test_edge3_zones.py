"""Round 3: the day helpers at their edges (slices ruling #12). ``account_today`` books the day in ``[daily]
timezone``, else ``[intraday] timezone``, else UTC; ``utc_today`` in UTC whatever is configured;
``search_console_today`` in Pacific time whatever is configured. DST both ways in both hemispheres, a DST
change that skips local midnight, UTC+14 and UTC-12, quarter-hour zones, the instant of local midnight, an
empty or unknown zone, and the precedence between the two settings.

Frozen clocks and synthetic instants only.
"""

from __future__ import annotations

from datetime import UTC, date, datetime, timedelta, timezone
from typing import Any

import pytest

import omw.sources.search_console.windows as sc_windows
import omw.sources.windows as windows
from omw.sources.windows import Window, trailing_window

ZONE_KEYS = ("DAILY__TIMEZONE", "INTRADAY__TIMEZONE")


def _zones(monkeypatch: pytest.MonkeyPatch, daily: str | None = None, intraday: str | None = None) -> None:
    """Set (or clear) the two zone settings through the environment, which outranks ``.dlt/config.toml``."""
    for key, value in zip(ZONE_KEYS, (daily, intraday), strict=True):
        if value is None:
            monkeypatch.delenv(key, raising=False)
        else:
            monkeypatch.setenv(key, value)


def _freeze(monkeypatch: pytest.MonkeyPatch, module: Any, now: datetime) -> None:
    class FrozenDateTime(datetime):
        @classmethod
        def now(cls, tz: Any = None) -> datetime:  # type: ignore[override]
            return now if tz is None else now.astimezone(tz)

    monkeypatch.setattr(module, "datetime", FrozenDateTime)


def _utc(*args: int) -> datetime:
    return datetime(*args, tzinfo=UTC)  # type: ignore[misc]


# --- DST, both ways, both hemispheres --------------------------------------------------------------------


@pytest.mark.parametrize(
    ("now", "expected"),
    [
        # Los Angeles springs forward on 2026-03-08: that local day starts at 08:00 UTC (PST) and is 23 hours
        # long, so the next one starts at 07:00 UTC (PDT).
        (_utc(2026, 3, 8, 7, 59, 59), date(2026, 3, 7)),
        (_utc(2026, 3, 8, 8, 0), date(2026, 3, 8)),
        (_utc(2026, 3, 9, 6, 59, 59), date(2026, 3, 8)),
        (_utc(2026, 3, 9, 7, 0), date(2026, 3, 9)),
    ],
)
def test_the_daily_zone_day_follows_the_spring_forward_in_los_angeles(
    monkeypatch: pytest.MonkeyPatch, now: datetime, expected: date
) -> None:
    _zones(monkeypatch, daily="America/Los_Angeles", intraday="Asia/Tokyo")
    assert windows.account_today(now) == expected


@pytest.mark.parametrize("now", [_utc(2026, 11, 1, 8, 30), _utc(2026, 11, 1, 9, 30)])
def test_both_passes_through_the_repeated_hour_of_the_fall_back_are_the_same_day(
    monkeypatch: pytest.MonkeyPatch, now: datetime
) -> None:
    """01:30 happens twice in Los Angeles on 2026-11-01 (PDT, then PST): both are 1 November, and the daily
    window run then ends on 31 October."""
    _zones(monkeypatch, daily="America/Los_Angeles")
    assert windows.account_today(now) == date(2026, 11, 1)
    assert trailing_window(windows.account_today(now), 7) == Window(date(2026, 10, 25), date(2026, 10, 31))


@pytest.mark.parametrize(
    ("now", "expected"),
    [
        # Sydney springs forward on 2026-10-04 (AEST +10 to AEDT +11): that day starts at 14:00 UTC the day
        # before, the next one at 13:00 UTC.
        (_utc(2026, 10, 3, 13, 59, 59), date(2026, 10, 3)),
        (_utc(2026, 10, 3, 14, 0), date(2026, 10, 4)),
        (_utc(2026, 10, 4, 12, 59, 59), date(2026, 10, 4)),
        (_utc(2026, 10, 4, 13, 0), date(2026, 10, 5)),
    ],
)
def test_a_southern_hemisphere_spring_forward_moves_the_day_an_hour_earlier_in_utc(
    monkeypatch: pytest.MonkeyPatch, now: datetime, expected: date
) -> None:
    _zones(monkeypatch, daily="Australia/Sydney")
    assert windows.account_today(now) == expected


@pytest.mark.parametrize(
    ("now", "expected"),
    [
        # Santiago springs forward at local midnight on 2026-09-06: 00:00 never happens, the day starts at
        # 01:00 (04:00 UTC).
        (_utc(2026, 9, 6, 3, 59, 59), date(2026, 9, 5)),
        (_utc(2026, 9, 6, 4, 0), date(2026, 9, 6)),
        # And falls back at local midnight on 2026-04-05: 23:00-24:00 on 4 April happens twice; the second
        # pass is still 4 April, and 5 April starts at 04:00 UTC.
        (_utc(2026, 4, 5, 3, 30), date(2026, 4, 4)),
        (_utc(2026, 4, 5, 4, 0), date(2026, 4, 5)),
    ],
)
def test_a_dst_change_at_local_midnight_still_gives_one_day_per_instant(
    monkeypatch: pytest.MonkeyPatch, now: datetime, expected: date
) -> None:
    _zones(monkeypatch, daily="America/Santiago")
    assert windows.account_today(now) == expected


def test_every_minute_across_a_dst_week_moves_the_account_day_forward_one_day_at_a_time(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The day never goes backwards and never skips, through a fall-back weekend (25-hour day)."""
    _zones(monkeypatch, daily="America/Los_Angeles")
    instant = _utc(2026, 10, 29, 0, 0)
    previous = windows.account_today(instant)
    steps = 0
    lengths: list[int] = []
    while instant < _utc(2026, 11, 5, 0, 0):
        instant += timedelta(minutes=15)
        day = windows.account_today(instant)
        assert day in (previous, previous + timedelta(days=1)), instant
        steps += 1
        if day != previous:
            lengths.append(steps)
            steps = 0
        previous = day
    # 15-minute steps per local day: 96 for an ordinary day, 100 for the 25-hour 1 November.
    assert lengths[1:] == [96, 96, 96, 100, 96, 96]  # 29 Oct .. 3 Nov


# --- the far edges of the clock: UTC+14, UTC-12, quarter-hour zones ---------------------------------------


@pytest.mark.parametrize(
    ("now", "expected"),
    [
        (_utc(2026, 12, 31, 9, 59, 59), date(2026, 12, 31)),
        (_utc(2026, 12, 31, 10, 0), date(2027, 1, 1)),  # Kiritimati's new year, 14 hours before UTC's
    ],
)
def test_utc_plus_fourteen_reaches_the_new_year_at_ten_utc(
    monkeypatch: pytest.MonkeyPatch, now: datetime, expected: date
) -> None:
    _zones(monkeypatch, daily="Pacific/Kiritimati")
    assert windows.account_today(now) == expected
    assert trailing_window(windows.account_today(now), 1).end == expected - timedelta(days=1)


@pytest.mark.parametrize(
    ("now", "expected"),
    [
        (_utc(2027, 1, 1, 11, 59, 59), date(2026, 12, 31)),  # UTC-12 is still in last year until noon UTC
        (_utc(2027, 1, 1, 12, 0), date(2027, 1, 1)),
    ],
)
def test_utc_minus_twelve_reaches_the_new_year_at_noon_utc(
    monkeypatch: pytest.MonkeyPatch, now: datetime, expected: date
) -> None:
    _zones(monkeypatch, daily="Etc/GMT+12")  # POSIX sign: Etc/GMT+12 is UTC-12
    assert windows.account_today(now) == expected


def test_the_two_extreme_zones_are_two_calendar_days_apart_for_two_hours(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Between 10:00 and 12:00 UTC, Kiritimati (UTC+14) and UTC-12 are 26 hours apart: on 2 January and on 31
    December at once. The westernmost-zone rule is what keeps such accounts' daily window complete."""
    now = _utc(2027, 1, 1, 11, 0)
    _zones(monkeypatch, daily="Pacific/Kiritimati")
    east = windows.account_today(now)
    _zones(monkeypatch, daily="Etc/GMT+12")
    west = windows.account_today(now)
    assert (east, west) == (date(2027, 1, 2), date(2026, 12, 31))
    assert trailing_window(west, 7).end == date(2026, 12, 30)


@pytest.mark.parametrize(
    ("zone", "midnight_utc", "local_day"),
    [
        ("Asia/Kathmandu", _utc(2026, 12, 1, 18, 15), date(2026, 12, 2)),  # UTC+5:45
        ("Asia/Kolkata", _utc(2026, 12, 1, 18, 30), date(2026, 12, 2)),  # UTC+5:30
        ("Pacific/Chatham", _utc(2026, 12, 1, 10, 15), date(2026, 12, 2)),  # UTC+13:45 in its summer
        ("America/St_Johns", _utc(2026, 12, 2, 3, 30), date(2026, 12, 2)),  # UTC-3:30
    ],
)
def test_quarter_and_half_hour_zones_turn_the_day_at_their_own_midnight(
    monkeypatch: pytest.MonkeyPatch, zone: str, midnight_utc: datetime, local_day: date
) -> None:
    _zones(monkeypatch, daily=zone)
    assert windows.account_today(midnight_utc - timedelta(microseconds=1)) == local_day - timedelta(days=1)
    assert windows.account_today(midnight_utc) == local_day


# --- exactly local midnight -------------------------------------------------------------------------------


def test_at_local_midnight_the_day_just_ended_is_complete_and_in_the_window(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """At 00:00:00 in Tokyo (15:00 UTC) 1 December is over: the daily window ends on it. One microsecond
    earlier it is still running and the window ends on 30 November."""
    _zones(monkeypatch, daily="Asia/Tokyo")
    midnight = _utc(2026, 12, 1, 15, 0)
    assert trailing_window(windows.account_today(midnight), 7).end == date(2026, 12, 1)
    before = midnight - timedelta(microseconds=1)
    assert trailing_window(windows.account_today(before), 7).end == date(2026, 11, 30)


def test_at_utc_midnight_the_utc_day_turns_whatever_zone_is_configured(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _zones(monkeypatch, daily="Pacific/Kiritimati", intraday="Etc/GMT+12")
    midnight = _utc(2027, 1, 1, 0, 0)
    assert windows.utc_today(midnight) == date(2027, 1, 1)
    assert windows.utc_today(midnight - timedelta(microseconds=1)) == date(2026, 12, 31)


@pytest.mark.parametrize(
    ("now", "expected"),
    [
        # Pacific spring forward: 8 March starts at 08:00 UTC, 9 March at 07:00 UTC.
        (_utc(2026, 3, 8, 7, 59, 59), date(2026, 3, 7)),
        (_utc(2026, 3, 8, 8, 0), date(2026, 3, 8)),
        (_utc(2026, 3, 9, 6, 59, 59), date(2026, 3, 8)),
        (_utc(2026, 3, 9, 7, 0), date(2026, 3, 9)),
        # Pacific fall back: 1 November starts at 07:00 UTC, 2 November at 08:00 UTC.
        (_utc(2026, 11, 1, 6, 59, 59), date(2026, 10, 31)),
        (_utc(2026, 11, 2, 7, 59, 59), date(2026, 11, 1)),
        (_utc(2026, 11, 2, 8, 0), date(2026, 11, 2)),
    ],
)
def test_the_search_console_day_turns_at_pacific_midnight_across_dst(
    monkeypatch: pytest.MonkeyPatch, now: datetime, expected: date
) -> None:
    _zones(monkeypatch, daily="Asia/Tokyo", intraday="Asia/Tokyo")  # configured zones never move it
    assert sc_windows.search_console_today(now) == expected


def test_the_search_console_zone_is_los_angeles() -> None:
    assert str(sc_windows.REPORTING_ZONE) == "America/Los_Angeles"


# --- the clock's own zone never matters -------------------------------------------------------------------


@pytest.mark.parametrize(
    "clock_zone", [timezone(timedelta(hours=14)), timezone(timedelta(hours=-12)), timezone(timedelta(0))]
)
def test_every_helper_reads_the_instant_not_the_zone_of_the_clock_it_is_given(
    monkeypatch: pytest.MonkeyPatch, clock_zone: timezone
) -> None:
    """One instant (04:00 UTC on 2 December) expressed in three offsets is one day for each helper."""
    _zones(monkeypatch, daily="America/Los_Angeles", intraday="Asia/Tokyo")
    now = _utc(2026, 12, 2, 4, 0).astimezone(clock_zone)
    assert windows.account_today(now) == date(2026, 12, 1)  # 20:00 the evening before in Los Angeles
    assert windows.intraday_today(now) == date(2026, 12, 2)  # 13:00 in Tokyo
    assert windows.utc_today(now) == date(2026, 12, 2)
    assert sc_windows.search_console_today(now) == date(2026, 12, 1)


def test_the_default_clocks_read_utc_now_in_each_platform_zone(monkeypatch: pytest.MonkeyPatch) -> None:
    """Without ``now`` each helper reads the current instant, never the host's calendar day."""
    now = _utc(2026, 12, 31, 10, 30)  # 00:30 on 1 January in Kiritimati, 02:30 on 31 December in LA
    _freeze(monkeypatch, windows, now)
    _freeze(monkeypatch, sc_windows, now)
    _zones(monkeypatch, daily="Pacific/Kiritimati", intraday="Etc/GMT+12")
    assert windows.account_today() == date(2027, 1, 1)
    assert windows.intraday_today() == date(2026, 12, 30)  # 22:30 on 30 December at UTC-12
    assert windows.utc_today() == date(2026, 12, 31)
    assert sc_windows.search_console_today() == date(2026, 12, 31)


# --- config precedence, empty and unknown zones ----------------------------------------------------------

LATE_DEC_1 = _utc(2026, 12, 1, 23, 30)
"""13:30 on 2 December in Kiritimati, 23:30 on 1 December in UTC, 11:30 on 1 December at UTC-12."""


@pytest.mark.parametrize(
    ("daily", "intraday", "expected"),
    [
        ("Pacific/Kiritimati", None, date(2026, 12, 2)),  # daily alone
        (None, "Pacific/Kiritimati", date(2026, 12, 2)),  # intraday alone stands in for daily
        ("", "Pacific/Kiritimati", date(2026, 12, 2)),  # an empty daily zone is an unset one
        ("Etc/GMT+12", "Pacific/Kiritimati", date(2026, 12, 1)),  # daily wins
        ("UTC", "Pacific/Kiritimati", date(2026, 12, 1)),  # an explicit UTC daily zone is not "unset"
        ("", "", date(2026, 12, 1)),  # both empty: UTC
    ],
)
def test_the_daily_zone_then_the_intraday_zone_then_utc(
    monkeypatch: pytest.MonkeyPatch, daily: str | None, intraday: str | None, expected: date
) -> None:
    _zones(monkeypatch, daily=daily, intraday=intraday)
    assert windows.account_today(LATE_DEC_1) == expected


def test_the_intraday_day_never_reads_the_daily_zone(monkeypatch: pytest.MonkeyPatch) -> None:
    """``[daily] timezone`` alone moves the daily windows only; the hourly jobs' live day stays UTC."""
    _zones(monkeypatch, daily="Pacific/Kiritimati", intraday="")
    now = _utc(2026, 12, 31, 10, 0)
    assert windows.account_today(now) == date(2027, 1, 1)
    assert windows.intraday_today(now) == date(2026, 12, 31)


def test_a_valid_daily_zone_needs_no_valid_intraday_zone(monkeypatch: pytest.MonkeyPatch) -> None:
    """The daily jobs' day is fully set by ``[daily] timezone``; a broken intraday setting is the hourly
    jobs' problem, and fails there."""
    _zones(monkeypatch, daily="Asia/Tokyo", intraday="Not/AZone")
    assert windows.account_today(_utc(2026, 12, 1, 15, 0)) == date(2026, 12, 2)
    with pytest.raises(KeyError):
        windows.intraday_today(_utc(2026, 12, 1, 15, 0))


@pytest.mark.parametrize(
    ("daily", "intraday"),
    [("Mars/Olympus_Mons", None), (None, "Mars/Olympus_Mons"), (" ", "Asia/Tokyo"), ("utc+14", None)],
)
def test_an_unknown_zone_fails_loudly_and_never_falls_back_to_utc(
    monkeypatch: pytest.MonkeyPatch, daily: str | None, intraday: str | None
) -> None:
    """A typo in the zone must stop the run: silently booking the day in UTC would load an unfinished day
    as complete for an account ahead of UTC (or skip one behind it)."""
    _zones(monkeypatch, daily=daily, intraday=intraday)
    with pytest.raises(KeyError):  # zoneinfo.ZoneInfoNotFoundError
        windows.account_today(LATE_DEC_1)
