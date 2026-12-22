"""Freshness: each source's last successful sync (the ``sync_windows`` log every pipeline writes) must be
within its budget. A missing log or a dead Meta token fails it. A run that pulled nothing, and a Meta run
the pacer ended before its window was complete, write no log row (``omw.pipelines.sync_log``), so a source
that keeps failing that way goes stale here. A backfill's rows are left out too (``BACKFILL_SOURCES``)."""

from __future__ import annotations

from datetime import datetime, timedelta
from typing import Any

from omw.checks.results import CheckResult, Status, Warehouse
from omw.pipelines.instants import utc_wall_clock

DEFAULT_BUDGET_HOURS: dict[str, float] = {
    "search_console": 48.0,  # Google lags 2-3 days anyway; one missed daily run is tolerable
    "meta_ads": 30.0,
    "google_ads": 30.0,
    "ga4": 30.0,
    "stripe": 30.0,
    "linkedin_ads": 30.0,
    "twenty": 30.0,
}

SYNC_LOG = "raw.{source}___sync_windows"
PACING_EVENTS = "ops.pacing_events"

INTRADAY_SOURCES = frozenset({"meta_ads", "google_ads", "ga4", "stripe"})
"""Sources with an hourly ``today`` job. Its runs log ``mode = 'today'``; the freshness check here leaves
them out, so a daily or weekly re-pull that keeps failing still turns the source stale while the hourly
job succeeds. ``intraday_freshness`` judges the hourly runs on their own budget."""

BACKFILL_SOURCES = frozenset({"search_console"})
"""Sources that log ``mode = 'backfill'`` rows (one per chunk, even an empty one). A backfill is no
daily sync, so freshness leaves those rows out: loading old months must not hide a failing daily re-pull."""

INTRADAY_CHECK = "intraday_freshness"
DEFAULT_INTRADAY_BUDGET_HOURS = 3.0


def last_sync_sql(source: str) -> str:
    where = ""
    if source in INTRADAY_SOURCES:
        where = " WHERE mode != 'today'"
    elif source in BACKFILL_SOURCES:
        where = " WHERE mode != 'backfill'"
    return f"SELECT max(loaded_at), count() FROM {SYNC_LOG.format(source=source)}{where}"


def last_intraday_sql(source: str) -> str:
    return f"SELECT max(loaded_at), count() FROM {SYNC_LOG.format(source=source)} WHERE mode = 'today'"


def _age_hours(now: datetime, last: Any) -> float:
    """Hours from ``last`` to ``now``. Either one, when aware, is the same instant in UTC, so it is converted
    before its zone is dropped; a naive one is already the UTC wall clock the driver returns."""
    last_at: datetime = utc_wall_clock(last) if isinstance(last, datetime) else last
    return (utc_wall_clock(now) - last_at).total_seconds() / 3600


def intraday_freshness_checks(
    client: Warehouse,
    now: datetime,
    budgets: dict[str, float],
    existing_tables: set[str] | None = None,
) -> list[CheckResult]:
    """The hourly ``today`` runs of each source in ``budgets`` (the sources whose today job is scheduled):
    the last one must be within its budget, so a broken hourly job is noticed in hours, not at the next
    daily freshness failure."""
    results: list[CheckResult] = []
    for source, budget in budgets.items():
        table = SYNC_LOG.format(source=source)
        last, runs = (None, 0)
        if existing_tables is None or table in existing_tables:
            last, runs = client.query(last_intraday_sql(source)).result_rows[0]
        if not runs or last is None:
            results.append(
                CheckResult(
                    source, INTRADAY_CHECK, "today", Status.FAIL, 0.0, budget, "no hourly sync logged yet"
                )
            )
            continue
        age = _age_hours(now, last)
        status = Status.FAIL if age > budget else Status.PASS
        detail = f"last hourly sync {age:.1f}h ago, budget {budget:g}h"
        results.append(CheckResult(source, INTRADAY_CHECK, "today", status, round(age, 2), budget, detail))
    return results


def token_events_sql(since: datetime) -> str:
    """Token-expiry events recorded at or after ``since``. An aware ``since`` is converted to the UTC wall
    clock the ``DateTime`` column holds on a UTC server, not stripped of its zone."""
    return (
        f"SELECT source, event, detail FROM {PACING_EVENTS} "
        f"WHERE event = 'token_expired' AND recorded_at >= '{utc_wall_clock(since):%Y-%m-%d %H:%M:%S}'"
    )


def freshness_checks(
    client: Warehouse,
    now: datetime,
    budgets: dict[str, float] | None = None,
    existing_tables: set[str] | None = None,
) -> list[CheckResult]:
    """``now`` is an instant (aware in any zone) or a naive UTC wall clock; both the age and the 24-hour
    token window are measured from that instant."""
    now = utc_wall_clock(now)
    budgets = DEFAULT_BUDGET_HOURS if budgets is None else budgets
    expired: dict[str, str] = {}
    if existing_tables is None or PACING_EVENTS in existing_tables:
        for source, _event, detail in client.query(token_events_sql(now - timedelta(days=1))).result_rows:
            expired[str(source)] = str(detail)
    results: list[CheckResult] = []
    for source, budget in budgets.items():
        table = SYNC_LOG.format(source=source)
        if existing_tables is not None and table not in existing_tables:
            results.append(
                CheckResult(
                    source, "freshness", "sync", Status.FAIL, 0.0, budget, "never synced: no sync log"
                )
            )
            continue
        last, runs = client.query(last_sync_sql(source)).result_rows[0]
        if not runs or last is None:
            results.append(
                CheckResult(
                    source, "freshness", "sync", Status.FAIL, 0.0, budget, "never synced: empty sync log"
                )
            )
            continue
        age_hours = _age_hours(now, last)
        if source in expired:
            status, detail = Status.FAIL, f"token expired: {expired[source]}"
        elif age_hours > budget:
            status, detail = Status.FAIL, f"last sync {age_hours:.1f}h ago, budget {budget:g}h"
        else:
            status, detail = Status.PASS, f"last sync {age_hours:.1f}h ago, budget {budget:g}h"
        results.append(CheckResult(source, "freshness", "sync", status, round(age_hours, 2), budget, detail))
    return results


def freshness_row(result: CheckResult) -> dict[str, Any]:
    return {
        "source": result.source,
        "age_hours": result.observed,
        "budget_hours": result.expected,
        "status": result.status,
    }
