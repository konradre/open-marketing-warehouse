"""When a day of Meta's reports has had its last word. One rule, for the loader that schedules the last read,
the check that waits for it and the reader that says which days are settled."""

from __future__ import annotations

from calendar import monthrange
from datetime import UTC, date, datetime, time, timedelta
from zoneinfo import ZoneInfo

from omw.sources.meta_ads.cadences import CADENCES

DAILY_DAYS = CADENCES["daily"]
"""The daily run reads this many of the newest whole days again; the weekly run reads all that Meta still
changes."""
WEEKLY_EVERY = timedelta(days=7)
DAILY_EVERY = timedelta(days=1)
RESTATED_DAYS = 28
"""Meta still changes a day for this long. What was read before then is not the last word on it."""
REACH_MONTHS = 37
"""Meta's insights go back this far and refuse an older day (error 3018)."""


def reach(last: date) -> date:
    """The first day Meta reports on when ``last`` is the newest whole one: 37 months before the day after
    it."""
    today = last + timedelta(days=1)
    months = today.year * 12 + today.month - 1 - REACH_MONTHS
    year, month = months // 12, months % 12 + 1
    return date(year, month, min(today.day, monthrange(year, month)[1]))


def is_final(day: date, pulled_at: datetime, zone: str) -> bool:
    """The day was read after Meta had stopped changing it. Days are the ad account's own: a read at three in
    the morning UTC is still the evening before in Los Angeles, and that evening a correction can still
    come."""
    at = pulled_at if pulled_at.tzinfo else pulled_at.replace(tzinfo=UTC)
    return (at.astimezone(ZoneInfo(zone)).date() - day).days > RESTATED_DAYS


def read_by(day: date, at: datetime, zone: str) -> datetime:
    """The latest moment a read of ``day`` may have begun for its figures still to count as current at ``at``,
    while Meta can change the day. Up to ``DAILY_DAYS`` whole days back it is read daily: within the last day.
    After that weekly: within the last week, and never before the day's last daily read was due, so a day
    that had missed its daily reads does not turn current again by growing older. It only moves forward with
    ``at``: what is overdue stays overdue until a read comes. For the check, which takes ``at`` a freshness
    budget ago, and for the planner of a backfill alike."""
    at = (at if at.tzinfo else at.replace(tzinfo=UTC)).astimezone(UTC)
    # In UTC from here on: a day taken off a time in the account's zone is a calendar day, 23 or 25 hours
    # long where the clocks change, and the limit would step back across that night.
    local = datetime.combine(day + timedelta(days=DAILY_DAYS + 1), time(), ZoneInfo(zone))
    weekly_from = local.astimezone(UTC)
    if at < weekly_from:
        return at - DAILY_EVERY
    return max(weekly_from - DAILY_EVERY, at - WEEKLY_EVERY)


def is_overdue(day: date, pulled_at: datetime, at: datetime, zone: str) -> bool:
    """A usable day whose last read came too long ago, and before Meta had stopped changing it: its figures
    are old, and nothing in them shows it."""
    read = pulled_at if pulled_at.tzinfo else pulled_at.replace(tzinfo=UTC)
    return not is_final(day, read, zone) and read < read_by(day, at, zone)
