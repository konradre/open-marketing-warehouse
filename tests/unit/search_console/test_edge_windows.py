"""Edge cases of the daily window, the 16-month retention limit and the 90-day backfill chunks."""

from __future__ import annotations

from datetime import date, timedelta

import pytest

from omw.sources.search_console.windows import (
    CHUNK_DAYS,
    Window,
    backfill_chunks,
    daily_window,
    retention_start,
)


@pytest.mark.parametrize(
    ("today", "expected"),
    [
        (date(2025, 6, 29), date(2024, 2, 29)),  # lands on a leap day
        (date(2026, 6, 30), date(2025, 2, 28)),  # clamped to a non-leap February
        (date(2028, 2, 29), date(2026, 10, 29)),  # today is a leap day
        (date(2027, 4, 15), date(2025, 12, 15)),  # lands in December (month index wraps)
        (date(2027, 4, 30), date(2025, 12, 30)),
        (date(2026, 12, 31), date(2025, 8, 31)),
        (date(2027, 5, 1), date(2026, 1, 1)),
    ],
)
def test_retention_start_across_leap_years_and_year_ends(today: date, expected: date) -> None:
    assert retention_start(today) == expected


def test_daily_window_crosses_the_year_end() -> None:
    assert daily_window(date(2027, 1, 3)) == Window(date(2026, 12, 24), date(2027, 1, 2))


def test_one_day_daily_window_is_yesterday() -> None:
    assert daily_window(date(2026, 3, 1), days=1) == Window(date(2026, 2, 28), date(2026, 2, 28))


@pytest.mark.parametrize(
    "today", [date(2026, 11, 4), date(2028, 2, 29), date(2027, 1, 1), date(2026, 3, 31), date(2026, 7, 1)]
)
def test_backfill_and_daily_window_tile_retention_without_gap_or_overlap(today: date) -> None:
    """Every day from the retention limit to yesterday is owned by exactly one chunk or the daily window."""
    windows = [*backfill_chunks(today, None), daily_window(today)]
    days = [day for window in windows for day in window]
    assert days[0] == retention_start(today)
    assert days[-1] == today - timedelta(days=1)
    assert len(days) == len(set(days))
    assert days == sorted(days)
    assert (days[-1] - days[0]).days + 1 == len(days)
    assert all(chunk.days <= CHUNK_DAYS for chunk in windows[:-1])


def test_progress_older_than_retention_restarts_at_the_retention_limit() -> None:
    """A backfill paused for months resumes at the oldest day Google still serves, not at a dropped day."""
    today = date(2026, 11, 4)
    chunks = backfill_chunks(today, completed_through=date(2024, 1, 31))
    assert chunks[0].start == retention_start(today)
    assert chunks == backfill_chunks(today, None)


def test_progress_after_retention_resumes_the_next_day() -> None:
    today = date(2026, 11, 4)
    chunks = backfill_chunks(today, completed_through=date(2026, 1, 10))
    assert chunks[0].start == date(2026, 1, 11)
    assert chunks[0].days == CHUNK_DAYS


def test_progress_inside_or_past_the_daily_window_leaves_nothing() -> None:
    today = date(2026, 11, 4)
    assert backfill_chunks(today, completed_through=today - timedelta(days=1)) == []
    assert backfill_chunks(today, completed_through=today + timedelta(days=30)) == []


def test_progress_on_the_last_backfill_day_leaves_nothing() -> None:
    today = date(2026, 11, 4)
    last = daily_window(today).start - timedelta(days=1)
    assert backfill_chunks(today, completed_through=last) == []
    assert backfill_chunks(today, completed_through=last - timedelta(days=1)) == [Window(last, last)]


def test_custom_chunk_size_is_honoured() -> None:
    today = date(2026, 11, 4)
    chunks = backfill_chunks(today, None, chunk_days=30)
    assert all(chunk.days == 30 for chunk in chunks[:-1])
    assert 1 <= chunks[-1].days <= 30


def test_window_iterates_every_day_inclusive() -> None:
    window = Window(date(2026, 2, 27), date(2026, 3, 2))
    assert list(window) == [date(2026, 2, 27), date(2026, 2, 28), date(2026, 3, 1), date(2026, 3, 2)]
    assert window.days == 4
    assert str(window) == "2026-02-27..2026-03-02"


def test_single_day_window_is_allowed() -> None:
    window = Window(date(2026, 1, 1), date(2026, 1, 1))
    assert window.days == 1 and list(window) == [date(2026, 1, 1)]
