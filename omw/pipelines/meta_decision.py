"""Loading the Meta decision data (``omw.sources.meta_ads.decision``): which days to pull, in which order, and
the proof that what was pulled is stored. The daily and weekly runs of ``omw.pipelines.meta_ads`` call it
after their own load, and so does the backfill (``decision --since``).

The table is append-only. Which pull of a day counts, and whether it can be believed, is decided by the view
at every read, from every pull of the day that was ever stored. So nothing has to be carried from one pull to
the next, and two runs at once cannot undo each other."""

from __future__ import annotations

import logging
import time
from calendar import monthrange
from collections.abc import Callable, Collection, Iterable, Iterator, Mapping, Sequence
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
    day_columns,
    pull_day,
)
from omw.sources.meta_ads.decision_accounts import DecisionAccount, describe_account
from omw.sources.meta_ads.helpers import DEFAULT_POLLING, JobPolling
from omw.sources.meta_ads.source import SOURCE_NAME, account_timezone

log = logging.getLogger(__name__)

DECISION_SQL = SQL_DIR / "20_meta_ads_marts_decision.sql"
RAW_DAYS = f"{SOURCE_NAME}___{DECISION_TABLE}"
RAW_CAMPAIGNS = f"{SOURCE_NAME}___insights_campaigns"
VIEW = "marts.meta_ads_decision_days"
KEY = ("account_id", "date")
CHUNK_DAYS = 28
"""Account days in one load, over all accounts: what is loaded stays when a later chunk breaks off."""
RETRIES = 7
"""Older days that cannot be used and are tried again by one scheduled run, the longest untried first: a day
that Meta always answers badly must not eat the account's rate limit. A backfill tries them all."""
RESTATED_DAYS = 28
"""Meta still changes a day for this long. What was read before then is not the last word on it."""
REACH_MONTHS = 37
"""Meta's insights go back this far and refuse an older day (error 3018)."""


@dataclass(frozen=True)
class Held:
    """What the warehouse says of one day before it is pulled."""

    whole: bool
    event: str
    pulled_at: datetime

    def last_word(self, day: date) -> bool:
        """The day was read after Meta had stopped changing it."""
        return (self.pulled_at.date() - day).days > RESTATED_DAYS


@dataclass
class DecisionResult:
    whole: int = 0
    problems: dict[tuple[str, date], str] = field(default_factory=dict)
    """The days pulled that cannot be used, and why. The check ``decision_data`` fails on them."""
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


@dataclass(frozen=True)
class Task:
    account: DecisionAccount
    day: date
    held: Held | None

    @property
    def order(self) -> tuple[int, float]:
        """Days nobody pulled for this event yet, the newest first; then the usable ones, the longest unread
        first; then the ones that are not, so a day that always fails never stands in the way of the
        others."""
        if self.held is None or self.held.event != self.account.event:
            return 0, -self.day.toordinal()
        return (1 if self.held.whole else 2), self.held.pulled_at.timestamp()


def tasks_of(
    account: DecisionAccount, held: Mapping[date, Held], first: date, last: date, again: bool
) -> list[Task]:
    """The days of ``first``..``last`` to pull, and older ones that were pulled and cannot be used, or were
    last read while Meta could still change them (``RETRIES`` of each at a time). ``again``: the usable ones
    too, because Meta restates them. The days before the account was made hold nothing, and those before
    Meta's reach cannot be had: neither is asked for."""
    oldest = max(reach(last), account.created or date.min)
    first = max(first, oldest)
    days = {first + timedelta(days=n) for n in range((last - first).days + 1)}
    older = sorted((h.pulled_at, day) for day, h in held.items() if oldest <= day <= last)
    bad = [day for _, day in older if not held[day].whole and day < first]
    open_ = [
        day
        for _, day in older
        if held[day].whole and (last - day).days >= RESTATED_DAYS and not held[day].last_word(day)
    ]
    days |= {*(bad[:RETRIES] if again else bad), *(open_[:RETRIES] if again else open_)}
    tasks = [Task(account, day, held.get(day)) for day in sorted(days)]
    return [
        t
        for t in tasks
        if again or t.day in open_ or not (t.held and t.held.whole and t.held.event == account.event)
    ]


def reach(last: date) -> date:
    """The first day Meta reports on when ``last`` is the newest whole one: 37 months before the day after
    it."""
    today = last + timedelta(days=1)
    months = today.year * 12 + today.month - 1 - REACH_MONTHS
    year, month = months // 12, months % 12 + 1
    return date(year, month, min(today.day, monthrange(year, month)[1]))


@dlt.source(name=SOURCE_NAME, max_table_nesting=0)
def _decision_source(rows: Iterable[dict[str, Any]]) -> Iterator[DltResource]:
    def given() -> Iterator[Any]:
        yield dlt.mark.materialize_table_schema()  # the views read the table, also when it is empty
        yield from rows

    resource = dlt.resource(given, name=DECISION_TABLE, write_disposition="append", columns=day_columns())
    yield clickhouse_adapter(resource, sort=list(KEY))


def _tables(pipeline: dlt.Pipeline) -> set[str]:
    with pipeline.sql_client() as client:
        rows = client.execute_sql("SELECT name FROM system.tables WHERE database = currentDatabase()")
    return {row[0] for row in rows or []}


def held_days(pipeline: dlt.Pipeline, account_id: str) -> dict[date, Held]:
    """Every day of the account that was pulled, as the view judges it now."""
    with pipeline.sql_client() as client:
        rows = client.execute_sql(
            f"SELECT date, whole, event, pulled_at FROM {VIEW} WHERE account_id = %s", account_id
        )
    return {day: Held(bool(whole), event, pulled_at) for day, whole, event, pulled_at in rows or []}


def active_days(pipeline: dlt.Pipeline, account_ids: Iterable[str]) -> set[tuple[str, date]]:
    """The account days on which the ordinary report of the campaigns shows anything at all: an impression,
    spend, or any action, which a conversion on a day without an impression is too."""
    if RAW_CAMPAIGNS not in _tables(pipeline):
        return set()
    found: set[tuple[str, date]] = set()
    with pipeline.sql_client() as client:
        for account_id in account_ids:
            rows = client.execute_sql(
                f"SELECT DISTINCT date FROM {RAW_CAMPAIGNS} WHERE account_id = %s "
                "AND (impressions > 0 OR spend > 0 OR ifNull(actions, '') NOT IN ('', '[]'))",
                account_id,
            )
            found |= {(account_id, row[0]) for row in rows or []}
    return found


def confirmed_days(pipeline: dlt.Pipeline) -> set[tuple[str, date]]:
    """The account days somebody found empty, and a pull agreed. He saw what the other reports say."""
    with pipeline.sql_client() as client:
        rows = client.execute_sql(f"SELECT DISTINCT account_id, date FROM {RAW_DAYS} WHERE confirmed_empty")
    return {(account_id, day) for account_id, day in rows or []}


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
        pulled.append(DayPull({k: pull.record[k] for k in ("pull_id", *KEY)}))
        yield pull.record


def _verdicts(pipeline: dlt.Pipeline, pulled: Sequence[DayPull]) -> dict[tuple[str, date], str]:
    """What the view says of the days just pulled: the reason a day cannot be used, or nothing. A pull that is
    not in the warehouse after its load is an error."""
    ids = ",".join(pull.record["pull_id"] for pull in pulled)
    with pipeline.sql_client() as client:
        stored = client.execute_sql(
            f"SELECT pull_id FROM {RAW_DAYS} WHERE has(splitByChar(',', %s), pull_id)", ids
        )
        lost = [p.key for p in pulled if p.record["pull_id"] not in {row[0] for row in stored or []}]
        if lost:
            raise RuntimeError(f"meta_ads decision data was pulled and is not stored: {lost}")
        rows = client.execute_sql(
            f"SELECT account_id, date, reason FROM {VIEW} WHERE has(splitByChar(',', %s), pull_id)", ids
        )
    return {(account_id, day): reason for account_id, day, reason in rows or []}


def prepare(pipeline: dlt.Pipeline) -> None:
    """The table and the views over it: before anything is asked of them, and after a run that died before it
    came to this."""
    drain(pipeline)
    if RAW_DAYS not in _tables(pipeline):
        pipeline.run(_decision_source(()))
    apply_marts(pipeline, DECISION_SQL)


def pull_decision(
    pipeline: dlt.Pipeline,
    events: Mapping[str, str],
    pacer: MetaPacer,
    *,
    days: int | None = None,
    since: date | None = None,
    accept_empty: Collection[tuple[str, date]] = (),
    active_before: Collection[tuple[str, date]] = (),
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
    from ``since`` on that cannot be used yet. A day is an account's own, and one still running is never
    pulled. The same call goes on where a stopped one ended.

    ``accept_empty``: the account days somebody looked at in Meta and found empty. They are pulled again now,
    and when Meta says so too, only a pull that shows delivery later speaks against it. ``active_before``:
    what ``active_days`` said before the run replaced the ordinary reports."""
    if (days is None) == (since is None):
        raise ValueError("pull_decision takes either days or since")
    result = DecisionResult()
    prepare(pipeline)
    if pacer.stopped is not None:
        result.stopped = pacer.stopped
        return result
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
        mine = tasks_of(account, held, first, last, again=since is None)
        asked = {day for a, day in accept_empty if a == account_id and day <= last} - {t.day for t in mine}
        tasks += [*mine, *(Task(account, day, held.get(day)) for day in sorted(asked))]
    tasks.sort(key=lambda task: task.order)
    active = {*active_before, *active_days(pipeline, events)} - confirmed_days(pipeline) if tasks else set()

    def ask(task: Task) -> DayPull | None:
        if task.day < reach(task.account.last_whole_day(now())):
            return None  # a long backfill can be overtaken by the edge of what Meta still has
        key = task.account.account_id, task.day
        return pull_day(
            task.account, task.day, page_size, polling, sleep, now, key in active, key in accept_empty
        )

    while tasks and pacer.stopped is None:
        chunk, tasks = tasks[:CHUNK_DAYS], tasks[CHUNK_DAYS:]
        pulled: list[DayPull] = []
        pulls = _pull_chunk(chunk, pulled, result.failed, pacer, ask)
        pipeline.run(_decision_source(pulls))
        if not pulled:
            continue
        for key, reason in _verdicts(pipeline, pulled).items():
            if reason:
                result.problems[key] = reason
            else:
                result.whole += 1
    result.stopped = pacer.stopped
    return result
