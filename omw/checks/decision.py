"""The decision data of an ad account must be whole for every day Meta still restates: a day that is not is
unknown to whoever decides on its ads, and they go unjudged until it is pulled again."""

from __future__ import annotations

from datetime import date, timedelta

from omw.checks.results import CheckResult, Status, Warehouse

VIEW = "marts.meta_ads_decision_days"
SOURCE = "meta_ads"
WINDOW_DAYS = 28


def decision_checks(
    client: Warehouse, today: date, existing_views: set[str], window_days: int = WINDOW_DAYS
) -> list[CheckResult]:
    """One result per account that has decision data: the days of the window that are not whole, a day never
    pulled among them. A day counted for another event than
    the newest is not whole. Days before the account was made, or before its first pull, are not expected."""
    if VIEW not in existing_views:
        return []
    start, end = today - timedelta(days=window_days), today - timedelta(days=1)
    inside = f"date BETWEEN '{start}' AND '{end}'"
    rows = client.query(
        f"WITH newest AS (SELECT account_id, argMax(event, (pulled_at, date)) AS event FROM {VIEW} "
        f"GROUP BY account_id) "
        f"SELECT d.account_id, greatest(min(d.date), max(d.account_created), toDate('{start}')) AS first, "
        f"groupArrayIf(d.date, d.whole AND d.event = n.event AND {inside}) AS held, "
        f"argMaxIf(if(d.whole, 'counted for ' || d.event || ', not ' || n.event, d.reason), d.date, "
        f"NOT (d.whole AND d.event = n.event) AND {inside}) AS why, "
        f"any(n.event) AS event, sum(d.conversions) AS seen, sum(d.link_clicks) AS clicks "
        f"FROM {VIEW} AS d INNER JOIN newest AS n ON n.account_id = d.account_id "
        f"GROUP BY d.account_id ORDER BY d.account_id"
    ).result_rows
    results = []
    for account_id, first, held, why, event, seen, clicks in rows:
        expected = {first + timedelta(days=n) for n in range(max((end - first).days + 1, 0))}
        off = sorted(expected - set(held))
        status, detail = Status.PASS, f"every day since {first} is whole"
        if not seen and clicks:  # a name nobody reports reads as an ad that never converts
            status = Status.WARN
            detail = f"{clicks} link clicks and never a conversion of {event!r}: check the event's name"
        if off:
            status = Status.FAIL
            named = ", ".join(str(day) for day in off[-3:])
            detail = f"{len(off)} day(s) not whole, the last {named}: {why or 'never pulled'}"
        results.append(
            CheckResult(
                SOURCE,
                "decision_data",
                str(account_id),
                status,
                float(len(expected) - len(off)),
                float(len(expected)),
                detail,
            )
        )
    return results
