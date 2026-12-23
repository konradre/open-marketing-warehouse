"""When a day of Meta's reports has had its last word. One rule, for the loader that schedules the last read,
the check that waits for it and the reader that says which days are settled."""

from __future__ import annotations

from datetime import UTC, date, datetime
from zoneinfo import ZoneInfo

RESTATED_DAYS = 28
"""Meta still changes a day for this long. What was read before then is not the last word on it."""


def is_final(day: date, pulled_at: datetime, zone: str) -> bool:
    """The day was read after Meta had stopped changing it. Days are the ad account's own: a read at three in
    the morning UTC is still the evening before in Los Angeles, and that evening a correction can still
    come."""
    at = pulled_at if pulled_at.tzinfo else pulled_at.replace(tzinfo=UTC)
    return (at.astimezone(ZoneInfo(zone)).date() - day).days > RESTATED_DAYS
