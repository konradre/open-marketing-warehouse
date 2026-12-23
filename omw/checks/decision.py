"""The decision data of an ad account must be whole for every day Meta still restates: a day that is not is
unknown to whoever decides on its ads, and they go unjudged until it is pulled again."""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from datetime import UTC, date, datetime, timedelta
from typing import Any
from zoneinfo import ZoneInfo

from omw.checks.results import CheckResult, Status, Warehouse
from omw.pipelines.instants import instant
from omw.pipelines.meta_decision import Held
from omw.sources.meta_ads.cadences import CADENCES
from omw.sources.meta_ads.decision_accounts import configured_events, last_whole_day

VIEW = "marts.meta_ads_decision_days"
SOURCE = "meta_ads"
WINDOW_DAYS = 28


def checked_events(sources: Iterable[str]) -> dict[str, str]:
    """The accounts with decision data, when Meta is among ``sources``. No account, no check."""
    return configured_events() if SOURCE in set(sources) else {}


def decision_checks(
    client: Warehouse,
    now: datetime,
    events: Mapping[str, str],
    existing_views: set[str],
    budget_hours: float,
    window_days: int = WINDOW_DAYS,
) -> list[CheckResult]:
    """One result per configured account, whether or not anything of it was ever pulled. A day is due once it
    has been over in the account's own time zone for ``budget_hours``, the source's freshness budget: by then
    a daily run has had its turn. A day counted for another event than the configured one is not whole. Days
    before the account was made, or before its first pull, are not expected."""
    return [
        _check(client, instant(now), account_id, event, budget_hours, window_days)
        if VIEW in existing_views
        else _result(account_id, Status.FAIL, 0, 0, "no decision data was ever pulled")
        for account_id, event in events.items()
    ]


def _result(account_id: str, status: Status, held: int, due: int, detail: str) -> CheckResult:
    return CheckResult(SOURCE, "decision_data", account_id, status, float(held), float(due), detail)


def _check(
    client: Warehouse, now: datetime, account_id: str, event: str, budget_hours: float, window_days: int
) -> CheckResult:
    # account ids are digits, but they come from a configuration file: quoted as a literal all the same
    mine = "account_id = " + _text(account_id)
    rows = client.query(
        f"SELECT date, whole, reason, event, link_clicks, conversions, pulled_at, timezone, account_created "
        f"FROM {VIEW} WHERE {mine} ORDER BY date"
    ).result_rows
    if not rows:  # an account that cannot be read ends its run with an error; one made today has no day yet
        detail = "no day was pulled yet: the account was made today, or its first run is still to come"
        return _result(account_id, Status.WARN, 0, 0, detail)
    newest = max(rows, key=lambda row: instant(row[6]))
    deadline = now.astimezone(UTC) - timedelta(hours=budget_hours)
    last = last_whole_day(ZoneInfo(newest[7]), deadline)
    # Meta restates a day for 28 days. The daily run reads the last seven again and the weekly one all of
    # them. A day that was not reached keeps old figures and still looks whole.
    again = {name: timedelta(days=every) for name, every in (("daily", 1), ("weekly", 7))}
    good: dict[date, Any] = {}
    why: dict[date, str] = {}
    for row in rows:
        day, is_whole, reason, counted, _, _, pulled_at, _, _ = row
        age = (last - day).days
        every = again["daily" if age < CADENCES["daily"] else "weekly"]
        if not is_whole:
            why[day] = reason
        elif counted != event:
            why[day] = f"counted for {counted}, not {event}"
        elif age >= window_days + 7 and not Held(True, counted, instant(pulled_at)).last_word(day):
            why[day] = "last read while Meta could still change it"
        elif age < window_days and instant(pulled_at) < deadline - every:
            why[day] = f"not read again since {instant(pulled_at):%Y-%m-%d %H:%M} UTC"
        else:
            good[day] = row
    start = max(rows[0][0], newest[8], last - timedelta(days=window_days - 1))
    due = [start + timedelta(days=n) for n in range(max((last - start).days + 1, 0))]
    off = [day for day in due if day not in good]
    if off:
        named = ", ".join(str(day) for day in off[-3:])
        detail = f"{len(off)} day(s) not usable, the last {named}: {why.get(off[-1], 'never pulled')}"
        return _result(account_id, Status.FAIL, len(due) - len(off), len(due), detail)
    older = sorted(day for day in why if day < start)
    if older:
        detail = (
            f"{len(older)} older day(s) not usable, the last {older[-1]}: {why[older[-1]]}. Until "
            f"`decision --since {older[0]}` has pulled them, nothing that needs the whole history is known"
        )
        return _result(account_id, Status.WARN, len(due), len(due), detail)
    clicks, seen = (sum(int(row[n]) for day, row in good.items() if day >= start) for n in (4, 5))
    if clicks and not seen:  # a name nobody reports reads as an ad that never converts
        detail = (
            f"{clicks} link clicks since {start} and no conversion of {event!r}: check the name of the event"
        )
        return _result(account_id, Status.WARN, len(due), len(due), detail)
    return _result(account_id, Status.PASS, len(due), len(due), f"every day since {start} is whole")


def _text(value: str) -> str:
    return "'" + value.replace("\\", "\\\\").replace("'", "\\'") + "'"
