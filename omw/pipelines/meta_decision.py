"""Loading the Meta decision data (``omw.sources.meta_ads.decision``): which days to pull, in which order, and
the proof that what was pulled is stored. The daily and weekly runs of ``omw.pipelines.meta_ads`` call it
after their own load, and so does the backfill (``decision --since``)."""

from __future__ import annotations

import logging
import time
from collections.abc import Callable, Collection, Iterator, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta
from typing import Any

import dlt
import requests
from dlt.destinations.adapters import clickhouse_adapter
from dlt.extract import DltResource

from omw.pacing import MetaPacer, PacerStop
from omw.pipelines.instants import instant
from omw.pipelines.marts import SQL_DIR, apply_marts
from omw.pipelines.pending import drain
from omw.sources.meta_ads.api import connect_all
from omw.sources.meta_ads.decision import (
    DECISION_TABLE,
    DayPull,
    DecisionAccount,
    Known,
    day_columns,
    describe_account,
    pull_day,
)
from omw.sources.meta_ads.helpers import DEFAULT_POLLING, JobPolling
from omw.sources.meta_ads.source import SOURCE_NAME, account_timezone

log = logging.getLogger(__name__)

DECISION_SQL = SQL_DIR / "20_meta_ads_marts_decision.sql"
RAW_DAYS = f"{SOURCE_NAME}___{DECISION_TABLE}"
RAW_CAMPAIGNS = f"{SOURCE_NAME}___insights_campaigns"
KEY = ("account_id", "date")
CHUNK_DAYS = 28
"""Account days in one load, over all accounts: what is loaded stays when a later chunk breaks off."""
REACH_MONTHS = 37
"""Meta's insights go back this far and refuse an older day (error 3018)."""


@dataclass(frozen=True)
class Held:
    """What the warehouse knows of one day before it is pulled."""

    whole: bool = False
    event: str = ""
    pulled_at: datetime | None = None
    """``None``: never pulled; only another report knows the day."""
    known: Known = Known()
    contradicted: bool = False
    """Stored as an empty day, and the campaigns report has delivery for it."""


@dataclass
class DecisionResult:
    whole: int = 0
    problems: dict[tuple[str, date], str] = field(default_factory=dict)
    """The days pulled that are not whole, and why. The check ``decision_data`` fails on them."""
    failed: dict[str, str] = field(default_factory=dict)
    """Accounts whose pull ended early for a reason of their own, and why."""
    stopped: PacerStop | None = None
    out_of_reach: dict[str, date] = field(default_factory=dict)
    """Accounts older than Meta's reports: the first day that can still be had."""

    @property
    def ok(self) -> bool:
        """A pacer stop is a clean end, and a day Meta answers badly is the check's news; an account that
        cannot be read is a failed run, so the scheduler tries it again."""
        return not self.failed


def held_days(pipeline: dlt.Pipeline, account_id: str) -> dict[date, Held]:
    """Every day the warehouse has a pull of, or a campaigns report with delivery."""
    found: dict[date, Held] = {}
    with pipeline.sql_client() as client:
        tables = client.execute_sql(
            "SELECT name FROM system.tables WHERE database = currentDatabase() AND name IN (%s, %s)",
            RAW_DAYS,
            RAW_CAMPAIGNS,
        )
        names = {row[0] for row in tables or []}
        if RAW_DAYS in names:
            rows = client.execute_sql(
                f"SELECT date, whole, event, pulled_at, delivery_seen, empty_accepted FROM {RAW_DAYS} "
                "WHERE account_id = %s ORDER BY pulled_at DESC, pull_id DESC LIMIT 1 BY date",
                account_id,
            )
            for day, whole, event, pulled_at, delivered, accepted in rows or []:
                found[day] = Held(bool(whole), event, pulled_at, Known(bool(delivered), bool(accepted)))
        if RAW_CAMPAIGNS in names:
            rows = client.execute_sql(
                f"SELECT DISTINCT date FROM {RAW_CAMPAIGNS} WHERE account_id = %s "
                "AND (impressions > 0 OR spend > 0)",
                account_id,
            )
            for (day,) in rows or []:
                held = found.get(day, Held())
                against = held.whole and not held.known.delivered and not held.known.empty_accepted
                known = Known(True, held.known.empty_accepted)
                found[day] = Held(held.whole, held.event, held.pulled_at, known, against)
    return found


@dataclass(frozen=True)
class Task:
    account: DecisionAccount
    day: date
    held: Held

    @property
    def order(self) -> tuple[int, float]:
        """Days nobody pulled yet, or whose zero is contradicted, the newest first; then the whole ones, the
        longest unread first; then the ones that failed before, so a day that always fails never stands in the
        way of the others."""
        if self.held.pulled_at is None or self.held.event != self.account.event or self.held.contradicted:
            return 0, -self.day.toordinal()
        return (1 if self.held.whole else 2), self.held.pulled_at.timestamp()


def tasks_of(
    account: DecisionAccount, held: Mapping[date, Held], first: date, last: date, again: bool
) -> list[Task]:
    """The days of ``first``..``last`` to pull, and every older one whose stored zero is contradicted.
    ``again``: the whole ones too, because Meta restates them. The days before the account was made hold
    nothing, and those before Meta's reach cannot be had: neither is asked for."""
    oldest = max(reach(last), account.created or date.min)
    first = max(first, oldest)
    days = {first + timedelta(days=n) for n in range((last - first).days + 1)}
    days |= {day for day, h in held.items() if h.contradicted and oldest <= day <= last}
    tasks = [Task(account, day, held.get(day, Held())) for day in sorted(days)]
    done = {
        t.day for t in tasks if t.held.whole and t.held.event == account.event and not t.held.contradicted
    }
    return [t for t in tasks if again or t.day not in done]


def reach(last: date) -> date:
    """The first day Meta still reports on when ``last`` is the newest whole one."""
    months = last.year * 12 + last.month - 1 - REACH_MONTHS
    return date(months // 12, months % 12 + 1, 1) + timedelta(days=min(last.day, 28))


@dlt.source(name=SOURCE_NAME, max_table_nesting=0)
def _decision_source(rows: Iterator[dict[str, Any]]) -> Iterator[DltResource]:
    yield clickhouse_adapter(
        dlt.resource(
            rows,
            name=DECISION_TABLE,
            # Every pull stays: the newest of a day counts, so of two runs at once the one that began later
            # wins whichever finishes first, and nothing is ever deleted that a reader may be reading.
            write_disposition="append",
            columns=day_columns(),
        ),
        sort=list(KEY),
    )


def _pull_chunk(
    chunk: Sequence[Task],
    pulled: list[DayPull],
    failed: dict[str, str],
    pacer: MetaPacer,
    ask: Callable[[Task], DayPull | None],
) -> Iterator[dict[str, Any]]:
    """The rows of ``chunk``, one day in memory at a time. Notes in ``pulled`` what was given out, without the
    ads, and in ``failed`` the accounts it gave up on."""
    for task in chunk:
        account_id = task.account.account_id
        if pacer.stopped is not None or account_id in failed:
            continue
        pull = ask(task)
        if pull is None:
            continue
        if pull.account_failed:
            failed[account_id] = pull.record["problem"]
        pulled.append(DayPull({k: pull.record[k] for k in ("pull_id", "whole", "problem", *KEY)}))
        yield pull.record


def _apply_views(pipeline: dlt.Pipeline) -> None:
    """Also after a run that had nothing to pull: the one before it may have died before it came to this."""
    with pipeline.sql_client() as client:
        rows = client.execute_sql(
            "SELECT count() FROM system.tables WHERE database = currentDatabase() AND name = %s", RAW_DAYS
        )
    if rows and rows[0][0]:
        apply_marts(pipeline, DECISION_SQL)


def _missing(pipeline: dlt.Pipeline, pulled: Sequence[DayPull]) -> list[tuple[str, date]]:
    """The pulls that are not in the warehouse after their load."""
    with pipeline.sql_client() as client:
        rows = client.execute_sql(
            f"SELECT pull_id FROM {RAW_DAYS} WHERE has(splitByChar(',', %s), pull_id)",
            ",".join(pull.record["pull_id"] for pull in pulled),
        )
    stored = {row[0] for row in rows or []}
    return [pull.key for pull in pulled if pull.record["pull_id"] not in stored]


def pull_decision(
    pipeline: dlt.Pipeline,
    events: Mapping[str, str],
    pacer: MetaPacer,
    *,
    days: int | None = None,
    since: date | None = None,
    accept_empty: Collection[tuple[str, date]] = (),
    accounts: Mapping[str, Any] | None = None,
    access_token: str | None = None,
    api_version: str | None = None,
    session: requests.Session | None = None,
    page_size: int = 100,
    polling: JobPolling = DEFAULT_POLLING,
    sleep: Callable[[float], None] = time.sleep,
    now: Callable[[], datetime] = instant,
) -> DecisionResult:
    """Pull the decision data of every account of ``events``: its last ``days`` whole days again, or the days
    from ``since`` on that are not whole yet. A day is an account's own, and one still running is never
    pulled. The same call goes on where a stopped one ended. ``accept_empty``: the
    account days that are known to have delivered and may be empty now, because somebody looked at Meta."""
    if (days is None) == (since is None):
        raise ValueError("pull_decision takes either days or since")
    result = DecisionResult()
    drain(pipeline)
    if accounts is None:
        accounts = connect_all(list(events), access_token, pacer, api_version, session)
    tasks: list[Task] = []
    for account_id, event in events.items():
        try:
            account = describe_account(account_id, event, accounts[account_id], account_timezone)
        except PacerStop:
            break
        except Exception as error:  # noqa: BLE001 - one account that cannot be read must not hold up the rest
            result.failed[account_id] = str(error) if isinstance(error, ValueError) else type(error).__name__
            log.error("meta_ads decision data: account %s: %s", account_id, result.failed[account_id])
            continue
        last = account.last_whole_day(now())
        first = since if since is not None else last - timedelta(days=(days or 1) - 1)
        if (account.created or date.min) < reach(last):
            result.out_of_reach[account_id] = reach(last)
        held = held_days(pipeline, account_id)
        for day in [d for a, d in accept_empty if a == account_id and first <= d <= last]:
            before = held.get(day, Held())
            held[day] = Held(False, before.event, before.pulled_at, Known(before.known.delivered, True))
        tasks += tasks_of(account, held, first, last, again=since is None)
    tasks.sort(key=lambda task: task.order)

    def ask(task: Task) -> DayPull | None:
        return pull_day(task.account, task.day, task.held.known, page_size, polling, sleep, now)

    while tasks and pacer.stopped is None:
        chunk, tasks = tasks[:CHUNK_DAYS], tasks[CHUNK_DAYS:]
        pulled: list[DayPull] = []
        pulls = _pull_chunk(chunk, pulled, result.failed, pacer, ask)
        pipeline.run(_decision_source(pulls))
        if not pulled:
            continue
        lost = _missing(pipeline, pulled)
        if lost:
            raise RuntimeError(f"meta_ads decision data was pulled and is not stored: {lost}")
        for pull in pulled:
            if pull.record["whole"]:
                result.whole += 1
            else:
                result.problems[pull.key] = pull.record["problem"]
    _apply_views(pipeline)
    result.stopped = pacer.stopped
    return result
