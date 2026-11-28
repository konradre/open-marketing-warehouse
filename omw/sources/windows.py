"""An inclusive date window, shared by the sources that re-pull rolling ranges."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from zoneinfo import ZoneInfo

import dlt


@dataclass(frozen=True, order=True)
class Window:
    start: date
    end: date
    """Inclusive on both ends."""

    def __post_init__(self) -> None:
        if self.end < self.start:
            raise ValueError(f"window ends before it starts: {self.start} > {self.end}")

    @property
    def days(self) -> int:
        return (self.end - self.start).days + 1

    def __iter__(self):  # type: ignore[no-untyped-def]
        """Every day of the window, oldest first."""
        for offset in range(self.days):
            yield self.start + timedelta(days=offset)

    def __str__(self) -> str:
        return f"{self.start.isoformat()}..{self.end.isoformat()}"


def trailing_window(today: date, days: int) -> Window:
    """The last ``days`` complete days, ending yesterday."""
    end = today - timedelta(days=1)
    return Window(end - timedelta(days=days - 1), end)


def intraday_window(today: date) -> Window:
    """Yesterday and today, ending today: what the hourly ``today`` jobs re-fetch. Yesterday is in it because
    the platforms keep adding to a day for a while after it ends, and the daily window starts loading it only
    once it is over."""
    return Window(today - timedelta(days=1), today)


def intraday_today(now: datetime | None = None) -> date:
    """Today in ``[intraday] timezone`` (an IANA name; UTC unless set). Meta and Google Ads report days in
    each ad account's own timezone: set it to the accounts' one, or the hourly jobs miss the live day for as
    many hours as the accounts are ahead of UTC."""
    name = dlt.config.get("intraday.timezone", str) or "UTC"
    return (now or datetime.now(UTC)).astimezone(ZoneInfo(name)).date()
