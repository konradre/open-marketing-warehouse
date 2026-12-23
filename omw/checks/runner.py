"""Run every check against the warehouse, write the results, summarise."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass, field
from datetime import date, datetime
from pathlib import Path
from typing import Any

from omw.checks.decision import decision_checks
from omw.checks.expiry import DEFAULT_WARN_DAYS, expiry_checks
from omw.checks.freshness import DEFAULT_BUDGET_HOURS, freshness_checks, intraday_freshness_checks
from omw.checks.overcount import OVERCOUNT_RULES, overcount_checks
from omw.checks.results import CheckResult, Status, Warehouse, write_results
from omw.checks.rowcount import ROWCOUNT_RULES, rowcount_checks
from omw.pipelines.instants import utc_wall_clock
from omw.pipelines.marts import SQL_DIR, statements

OPS_SQL = SQL_DIR / "70_ops_checks.sql"


@dataclass
class CheckRun:
    results: list[CheckResult] = field(default_factory=list)

    @property
    def failed(self) -> list[CheckResult]:
        return [r for r in self.results if r.status is Status.FAIL]

    @property
    def warned(self) -> list[CheckResult]:
        return [r for r in self.results if r.status is Status.WARN]

    @property
    def ok(self) -> bool:
        return not self.failed

    def summary(self) -> str:
        counts = {s: sum(1 for r in self.results if r.status is s) for s in Status}
        return ", ".join(f"{counts[s]} {s}" for s in Status)


def existing_objects(client: Warehouse) -> set[str]:
    """``database.name`` of every table and view the client can see in raw, marts and ops."""
    rows = client.query(
        "SELECT database, name FROM system.tables WHERE database IN ('raw', 'marts', 'ops')"
    ).result_rows
    return {f"{database}.{name}" for database, name in rows}


def apply_ops_sql(client: Warehouse, sql_file: Path = OPS_SQL) -> int:
    stmts = statements(sql_file.read_text())
    for statement in stmts:
        client.command(statement)
    return len(stmts)


def run_checks(
    client: Warehouse,
    now: datetime | None = None,
    budgets: dict[str, float] | None = None,
    sources: set[str] | None = None,
    write: bool = True,
    today: date | None = None,
    expiries: Mapping[str, Any] | None = None,
    expiry_warn_days: int = DEFAULT_WARN_DAYS,
    intraday: dict[str, float] | None = None,
    decision_events: Mapping[str, str] | None = None,
) -> CheckRun:
    """``now`` is the wall clock freshness is judged against (an instant, or a naive UTC time); ``today``
    (default: its UTC date) anchors the over-count and row-count windows, so tests can check fixture days
    loaded at another time. ``expiries`` (source -> the day its credential ends, or ``None``) adds the
    expiry check for those sources; it is always judged against the real day. ``intraday`` (source -> hours)
    adds ``intraday_freshness`` for the sources whose hourly ``today`` job is scheduled. ``decision_events``
    (Meta account id -> its one conversion) adds ``decision_data`` for those accounts. ``sources`` limits
    every check to those sources *before* it queries anything, so a broken view of another source cannot stop
    them; ``None`` checks every source, an empty set checks nothing."""
    now = utc_wall_clock(now)
    today = today or now.date()
    existing = existing_objects(client)
    run = CheckRun()
    if sources is not None:
        budgets = {
            source: hours
            for source, hours in (DEFAULT_BUDGET_HOURS if budgets is None else budgets).items()
            if source in sources
        }
    overcount_rules = tuple(r for r in OVERCOUNT_RULES if sources is None or r.source in sources)
    rowcount_rules = tuple(r for r in ROWCOUNT_RULES if sources is None or r.source in sources)
    run.results += freshness_checks(client, now, budgets, existing)
    if intraday:
        run.results += intraday_freshness_checks(client, now, intraday, existing)
    run.results += overcount_checks(client, today, overcount_rules, existing_views=existing)
    run.results += rowcount_checks(client, today, rowcount_rules, existing_views=existing)
    if decision_events and (sources is None or "meta_ads" in sources):
        judged = now if today == now.date() else datetime.combine(today, now.time())
        hours = (budgets or DEFAULT_BUDGET_HOURS).get("meta_ads", DEFAULT_BUDGET_HOURS["meta_ads"])
        run.results += decision_checks(client, judged, decision_events, existing, hours)
    if expiries is not None:
        run.results += expiry_checks(expiries, now.date(), expiry_warn_days)
    if sources is not None:
        run.results = [r for r in run.results if r.source in sources]
    if write:
        write_results(client, run.results)
    return run
