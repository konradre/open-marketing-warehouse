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


def today_in(zone: ZoneInfo, now: datetime | None = None) -> date:
    """The calendar day ``now`` falls on in ``zone``: the current time when unset, and a naive ``now`` taken
    as UTC wall-clock, as ``omw.pipelines.instants`` takes it, never as the host's local time (which
    ``astimezone`` would assume, moving the day on any host west or east of UTC)."""
    now = now or datetime.now(UTC)
    return (now if now.utcoffset() is not None else now.replace(tzinfo=UTC)).astimezone(zone).date()


def account_today(now: datetime | None = None) -> date:
    """Today where Google Ads, Meta and GA4 book their days: ``[daily] timezone``, else ``[intraday]
    timezone``, else UTC. The daily windows end on the day before it, so a day is loaded as complete only
    once it is over there (slices ruling #12), never on the host's calendar. With accounts in several zones
    ``[daily] timezone`` is the westernmost, without moving the hourly jobs' live day."""
    name = dlt.config.get("daily.timezone", str) or dlt.config.get("intraday.timezone", str) or "UTC"
    return today_in(ZoneInfo(name), now)


def utc_today(now: datetime | None = None) -> date:
    """Today in UTC, for a platform that books its days in UTC whatever the account's zone (LinkedIn's
    adAnalytics does), never the host's calendar."""
    return today_in(ZoneInfo("UTC"), now)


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
    return today_in(ZoneInfo(name), now)
