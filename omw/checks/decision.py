"""The decision data of an ad account must be whole for every day Meta still restates: a day that is not is
unknown to whoever decides on its ads, and they go unjudged until it is pulled again."""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from datetime import UTC, date, datetime, timedelta
from zoneinfo import ZoneInfo

import dlt

from omw.checks.results import CheckResult, Status, Warehouse
from omw.pipelines.instants import instant
from omw.sources.ids import id_list
from omw.sources.meta_ads.decision import decision_events, last_whole_day

VIEW = "marts.meta_ads_decision_days"
SOURCE = "meta_ads"
WINDOW_DAYS = 28


def configured_events(sources: Iterable[str]) -> dict[str, str]:
    """The accounts with decision data, when Meta is among ``sources``. No account, no check."""
    if SOURCE not in set(sources):
        return {}
    events = dlt.config.get("sources.meta_ads.decision_events", dict)
    return decision_events(events, id_list(dlt.config.get("sources.meta_ads.account_ids"))) if events else {}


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
    mine = "account_id = '" + account_id.replace("\\", "\\\\").replace("'", "\\'") + "'"
    ((pulls, first, created, timezone),) = client.query(
        f"SELECT count(), min(date), max(account_created), argMax(timezone, pulled_at) "
        f"FROM {VIEW} WHERE {mine}"
    ).result_rows
    if not pulls:
        return _result(account_id, Status.FAIL, 0, 0, "no decision data was ever pulled")
    last = last_whole_day(ZoneInfo(timezone), now.astimezone(UTC) - timedelta(hours=budget_hours))
    start = max(first, created, last - timedelta(days=window_days - 1))
    rows = client.query(
        f"SELECT date, whole, reason, event, link_clicks, conversions FROM {VIEW} "
        f"WHERE {mine} AND date BETWEEN '{start}' AND '{max(last, start)}'"
    ).result_rows
    whole = {row[0]: row for row in rows if row[1] and row[3] == event}
    why: dict[date, str] = {
        row[0]: row[2] if not row[1] else f"counted for {row[3]}, not {event}"
        for row in rows
        if row[0] not in whole
    }
    due = [start + timedelta(days=n) for n in range(max((last - start).days + 1, 0))]
    off = [day for day in due if day not in whole]
    if off:
        named = ", ".join(str(day) for day in off[-3:])
        detail = f"{len(off)} day(s) not whole, the last {named}: {why.get(off[-1], 'never pulled')}"
        return _result(account_id, Status.FAIL, len(due) - len(off), len(due), detail)
    clicks, seen = (sum(int(row[n]) for row in whole.values()) for n in (4, 5))
    if clicks and not seen:  # a name nobody reports reads as an ad that never converts
        detail = f"{clicks} link clicks and never a conversion of {event!r}: check the event's name"
        return _result(account_id, Status.WARN, len(due), len(due), detail)
    return _result(account_id, Status.PASS, len(due), len(due), f"every day since {start} is whole")
