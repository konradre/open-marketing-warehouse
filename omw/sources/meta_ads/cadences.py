"""The cadences (DESIGN.md §5): daily re-pull of 7 days, weekly reconcile of 28 days, and the hourly ``today``
re-pull of yesterday and today."""

from __future__ import annotations

from datetime import date
from typing import Literal

from omw.sources.windows import Window, account_today, intraday_today, intraday_window, trailing_window

SyncMode = Literal["daily", "weekly", "today"]

CADENCES: dict[SyncMode, int] = {"daily": 7, "weekly": 28, "today": 2}
"""Days each cadence re-fetches: ``daily`` and ``weekly`` end yesterday (Meta restates for up to 28 days),
``today`` ends today."""


def cadence_today(mode: SyncMode) -> date:
    """The day a run of ``mode`` is dated by when none is given: the hourly ``today`` cadence ends on the
    intraday live day; ``[daily] timezone`` moves only the daily and weekly windows (slices ruling #12)."""
    return intraday_today() if mode == "today" else account_today()


def cadence_window(mode: SyncMode, today: date) -> Window:
    if mode == "today":
        return intraday_window(today)
    return trailing_window(today, CADENCES[mode])
