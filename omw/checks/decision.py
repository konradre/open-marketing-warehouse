"""The decision data of an ad account must be whole for every day Meta still restates: a day that is not is
unknown to whoever decides on its ads, and they go unjudged until it is pulled again."""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from datetime import UTC, date, datetime, timedelta
from typing import Any
from zoneinfo import ZoneInfo

from omw.checks.results import CheckResult, Status, Warehouse
from omw.pipelines.instants import instant
from omw.sources.meta_ads.cadences import CADENCES
from omw.sources.meta_ads.decision import configured_events, last_whole_day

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
    ((pulls, first, created, timezone, other),) = client.query(
        f"SELECT count(), min(date), max(account_created), argMax(timezone, pulled_at), "
        f"countIf(event != {_text(event)}) FROM {VIEW} WHERE {mine}"
    ).result_rows
    if not pulls:
        return _result(account_id, Status.FAIL, 0, 0, "no decision data was ever pulled")
    deadline = now.astimezone(UTC) - timedelta(hours=budget_hours)
    last = last_whole_day(ZoneInfo(timezone), deadline)
    start = max(first, created, last - timedelta(days=window_days - 1))
    rows = client.query(
        f"SELECT date, whole, reason, event, link_clicks, conversions, pulled_at FROM {VIEW} "
        f"WHERE {mine} AND date BETWEEN '{start}' AND '{max(last, start)}'"
    ).result_rows
    # Every daily run reads the last days again. One it did not reach keeps old figures and still looks whole.
    again_from = last - timedelta(days=CADENCES["daily"] - 1)
    read_since = deadline - timedelta(days=1)
    good: dict[date, Any] = {}
    why: dict[date, str] = {}
    for row in rows:
        day, is_whole, reason, counted, _, _, pulled_at = row
        if not is_whole:
            why[day] = reason
        elif counted != event:
            why[day] = f"counted for {counted}, not {event}"
        elif day >= again_from and instant(pulled_at) < read_since:
            why[day] = f"not read again since {instant(pulled_at):%Y-%m-%d %H:%M} UTC"
        else:
            good[day] = row
    due = [start + timedelta(days=n) for n in range(max((last - start).days + 1, 0))]
    off = [day for day in due if day not in good]
    if off:
        named = ", ".join(str(day) for day in off[-3:])
        detail = f"{len(off)} day(s) not usable, the last {named}: {why.get(off[-1], 'never pulled')}"
        return _result(account_id, Status.FAIL, len(due) - len(off), len(due), detail)
    if other:
        detail = (
            f"{other} older day(s) are counted for another event than {event!r}: nothing that needs the "
            f"whole history can be decided until `decision --since {first}` has pulled them again"
        )
        return _result(account_id, Status.WARN, len(due), len(due), detail)
    clicks, seen = (sum(int(row[n]) for row in good.values()) for n in (4, 5))
    if clicks and not seen:  # a name nobody reports reads as an ad that never converts
        detail = (
            f"{clicks} link clicks since {start} and no conversion of {event!r}: check the name of the event"
        )
        return _result(account_id, Status.WARN, len(due), len(due), detail)
    return _result(account_id, Status.PASS, len(due), len(due), f"every day since {start} is whole")


def _text(value: str) -> str:
    return "'" + value.replace("\\", "\\\\").replace("'", "\\'") + "'"
