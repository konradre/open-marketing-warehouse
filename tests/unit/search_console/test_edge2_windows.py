"""Round-2 edge cases of the windows: schedules of daily and backfill runs over weeks (missed days, a
backfill cut short and resumed), the restatement edge where a day leaves the daily window, Pacific-time
days against the run's own clock across DST, and the retention limit moving day by day. Round 1
(``test_edge_windows.py``) covers single-day tiling, leap days and resume positions."""

from __future__ import annotations

from datetime import UTC, date, datetime, timedelta
from zoneinfo import ZoneInfo

import pytest

from omw.scheduler.jobs import JOBS
from omw.sources.search_console.windows import (
    DAILY_WINDOW_DAYS,
    Window,
    backfill_chunks,
    daily_window,
    retention_start,
)

PACIFIC = ZoneInfo("America/Los_Angeles")
GOOGLE_LAG_DAYS = 3
"""Search Console restates a day for 2-3 days after it ends (``windows.DAILY_WINDOW_DAYS`` docstring)."""


def _simulate(
    first: date, days: int, daily_on: set[int], backfill_on: dict[int, int | None]
) -> tuple[set[date], date | None, list[tuple[date, Window]]]:
    """Run the daily window on the offsets in ``daily_on`` and the backfill (with a chunk budget, ``None`` =
    all) on the offsets in ``backfill_on``. Returns every day fetched, the backfill progress and each
    backfill chunk with the day it ran."""
    fetched: set[date] = set()
    progress: date | None = None
    chunks_run: list[tuple[date, Window]] = []
    for offset in range(days):
        today = first + timedelta(days=offset)
        if offset in backfill_on:
            chunks = backfill_chunks(today, progress)
            budget = backfill_on[offset]
            for chunk in chunks if budget is None else chunks[:budget]:
                fetched.update(chunk)
                chunks_run.append((today, chunk))
                progress = chunk.end
        if offset in daily_on:
            fetched.update(daily_window(today))
    return fetched, progress, chunks_run


@pytest.mark.parametrize(
    ("daily_on", "backfill_on"),
    [
        (set(range(60)), {0: None, 59: None}),  # daily every day, backfill done at once
        (set(range(60)) - set(range(5, 30)), {0: None, 59: None}),  # 25 missed dailies
        (set(range(60)), {0: 2, 20: 1, 40: None, 59: None}),  # backfill cut short, resumed twice
        ({59}, {0: 1, 59: None}),  # nothing for two months
    ],
)
def test_backfill_then_daily_on_the_last_day_leaves_no_gap_after_any_schedule(
    daily_on: set[int], backfill_on: dict[int, int | None]
) -> None:
    first = date(2028, 1, 15)  # spans the leap day
    fetched, _, _ = _simulate(first, 60, daily_on, backfill_on)
    last = first + timedelta(days=59)
    missing = [d for d in Window(retention_start(last), last - timedelta(days=1)) if d not in fetched]
    assert missing == []


def test_backfill_only_fetches_days_already_past_the_restatement_lag() -> None:
    _, _, chunks_run = _simulate(date(2026, 10, 1), 45, set(range(45)), {0: 1, 10: 2, 30: None, 44: None})
    assert chunks_run
    for ran_on, chunk in chunks_run:
        assert (ran_on - chunk.end).days > GOOGLE_LAG_DAYS + 1, (ran_on, chunk)


def test_a_completed_backfill_re_run_the_next_day_plans_one_day_already_in_the_daily_window() -> None:
    today = date(2026, 11, 4)
    progress = backfill_chunks(today, None)[-1].end
    assert backfill_chunks(today, progress) == []
    tomorrow = backfill_chunks(today + timedelta(days=1), progress)
    assert tomorrow == [Window(daily_window(today).start, daily_window(today).start)]


def test_each_day_is_last_re_pulled_well_after_google_settles_it() -> None:
    """The restatement edge: a day leaves the window on the run ``DAILY_WINDOW_DAYS + 1`` days later, and the
    last run that still re-pulls it sees it settled."""
    day = date(2026, 2, 28)
    last_run = day + timedelta(days=DAILY_WINDOW_DAYS)
    assert day in list(daily_window(last_run))
    assert day not in list(daily_window(last_run + timedelta(days=1)))
    assert (last_run - day).days - 1 >= GOOGLE_LAG_DAYS


def _hours(day: date) -> list[datetime]:
    start = datetime(day.year, day.month, day.day, tzinfo=UTC) - timedelta(days=1)
    return [start + timedelta(hours=h) for h in range(72)]


@pytest.mark.parametrize("dst_day", [date(2026, 3, 8), date(2026, 11, 1), date(2027, 3, 14)])
@pytest.mark.parametrize("machine_tz", ["UTC", "Australia/Perth", "Pacific/Kiritimati", "Pacific/Pago_Pago"])
def test_daily_window_from_the_machine_date_brackets_the_pacific_day_around_dst(
    dst_day: date, machine_tz: str
) -> None:
    """``date.today()`` is the machine's date, Google's days are Pacific. Whatever hour the job runs, the
    window never asks for a Pacific day that has not begun, and the newest closed Pacific day is in this run
    or the next day's. On UTC (the scheduler's default clock) it is always in this run."""
    zone = ZoneInfo(machine_tz)
    for instant in _hours(dst_day):
        machine_today = instant.astimezone(zone).date()
        window = daily_window(machine_today)
        next_window = daily_window(machine_today + timedelta(days=1))
        pacific_today = instant.astimezone(PACIFIC).date()
        newest_closed = pacific_today - timedelta(days=1)
        assert window.end <= pacific_today, (machine_tz, instant)
        assert newest_closed in list(window) or newest_closed in list(next_window), (machine_tz, instant)
        if machine_tz == "UTC":
            assert newest_closed in list(window), instant


def test_the_scheduled_search_console_job_runs_the_daily_cli_command() -> None:
    job = next(j for j in JOBS if j.name == "search_console")
    assert job.module == "omw.pipelines.search_console" and job.argv == ("daily",)
    assert job.source == "search_console" and job.kind == "sync"


def test_retention_start_never_moves_backwards_day_by_day() -> None:
    """A backfill resumed tomorrow must not plan a day that was already out of retention today."""
    day = date(2027, 12, 1)
    previous = retention_start(day)
    for _ in range(800):
        day += timedelta(days=1)
        current = retention_start(day)
        assert current >= previous, day
        assert (current - previous).days <= 4, day  # month-end clamps jump at most Feb 28 -> Mar 1 + 1
        previous = current


def test_chunk_spanning_a_leap_day_is_ninety_calendar_days() -> None:
    chunks = backfill_chunks(date(2029, 6, 1), completed_through=date(2028, 1, 31))
    leap = next(c for c in chunks if date(2028, 2, 29) in list(c))
    assert leap == Window(date(2028, 2, 1), date(2028, 4, 30))
    assert leap.days == 90
