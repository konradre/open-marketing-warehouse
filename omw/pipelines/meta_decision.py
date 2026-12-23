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
from omw.pipelines.pending import alone, drain
from omw.sources.meta_ads.api import connect_all
from omw.sources.meta_ads.decision import (
    DECISION_TABLE,
    DayPull,
    day_columns,
    pull_day,
    witness_record,
)
from omw.sources.meta_ads.decision_accounts import DecisionAccount, describe_account
from omw.sources.meta_ads.finality import RESTATED_DAYS, is_final
from omw.sources.meta_ads.helpers import DEFAULT_POLLING, JobPolling
from omw.sources.meta_ads.source import SOURCE_NAME, account_timezone

log = logging.getLogger(__name__)

DECISION_SQL = SQL_DIR / "20_meta_ads_marts_decision.sql"
RAW_DAYS = f"{SOURCE_NAME}___{DECISION_TABLE}"
RAW_CAMPAIGNS = f"{SOURCE_NAME}___insights_campaigns"
VIEW = "marts.meta_ads_decision_days"
KEY = ("account_id", "date")
CHUNK_DAYS = 28
"""Account days in one load, over all accounts: what is loaded stays when a later chunk breaks off. One load
is in memory at a time (5,000 ads make a day of about 300 KB)."""
RETRIES = 7
"""Of ONE RUN, over all its accounts, the longest untried first: older days that cannot be used and are tried
again (a day that Meta always answers badly must not eat the rate limit; a backfill tries them all), and,
counted on their own, days that are read once more for the last word (``is_final``), by a backfill too. So a
run asks at most 14 days more than its window, 42 report jobs."""
LOAD_TRIES = 3
REACH_MONTHS = 37
"""Meta's insights go back this far and refuse an older day (error 3018)."""


@dataclass(frozen=True)
class Held:
    """What the warehouse says of one day before it is pulled."""

    whole: bool
    event: str
    pulled_at: datetime
    zone: str = "UTC"

    def last_word(self, day: date) -> bool:
        """The day was read after Meta had stopped changing it, by the account's own calendar."""
        return is_final(day, self.pulled_at, self.zone)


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
    kind: str = "window"
    """``window``: a day that was asked for. ``repair``: an older one that cannot be used. ``final``: one that
    is read once more for the last word. The last two have a budget per run (``RETRIES``)."""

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
    """The days of ``first``..``last`` to pull (``window``), every older one that was pulled and cannot be
    used (``repair``), and every one that was last read while Meta could still change it (``final``).
    ``again``: the usable days of the window too, because Meta restates them. The days before the account
    was made hold nothing, and those before Meta's reach cannot be had: neither is asked for. A backfill's
    window holds the days it names that are due for their last read too: that is how a long gap is caught
    up. How many of the last two kinds one run takes is for the run to say (``within_budget``), over all
    its accounts."""
    oldest = max(reach(last), account.created or date.min)
    first = max(first, oldest)
    known = {day: h for day, h in held.items() if oldest <= day <= last}
    final = {
        day
        for day, h in known.items()
        if h.whole and (last - day).days >= RESTATED_DAYS and not h.last_word(day)
    }
    repair = {day for day, h in known.items() if not h.whole and day < first}
    window = {first + timedelta(days=n) for n in range((last - first).days + 1)}
    if (
        not again
    ):  # a backfill: what cannot be used yet, and what is due for its last read, of the days it names
        usable = {d for d in window if d in held and held[d].whole and held[d].event == account.event}
        window -= usable - final
    final -= window
    kinds = (("window", window), ("repair", repair), ("final", final))
    return [Task(account, day, held.get(day), kind) for kind, days in kinds for day in sorted(days)]


def within_budget(tasks: Sequence[Task], backfill: bool) -> list[Task]:
    """What one run pulls of ``tasks``: every day of its windows; of the older days that cannot be used the
    ``RETRIES`` that waited longest (a backfill: all); of the days due for their last read the ``RETRIES``
    that waited longest, whatever the run. Over all accounts together: the rate limit is one."""

    def longest_untried(kind: str) -> list[Task]:
        mine = [t for t in tasks if t.kind == kind]
        return sorted(mine, key=lambda t: (t.held.pulled_at if t.held else datetime.min, t.day))

    repair, final = longest_untried("repair"), longest_untried("final")
    kept = [t for t in tasks if t.kind == "window"]
    return [*kept, *(repair if backfill else repair[:RETRIES]), *final[:RETRIES]]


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


def _columns(pipeline: dlt.Pipeline) -> set[str]:
    with pipeline.sql_client() as client:
        rows = client.execute_sql(
            "SELECT name FROM system.columns WHERE database = currentDatabase() AND table = %s", RAW_DAYS
        )
    return {row[0] for row in rows or []}


def held_days(pipeline: dlt.Pipeline, account_id: str) -> dict[date, Held]:
    """Every day of the account that was pulled, as the view judges it now."""
    with pipeline.sql_client() as client:
        rows = client.execute_sql(
            f"SELECT date, whole, event, pulled_at, timezone FROM {VIEW} WHERE account_id = %s", account_id
        )
    return {day: Held(bool(whole), event, instant(at), zone) for day, whole, event, at, zone in rows or []}


def active_days(pipeline: dlt.Pipeline, events: Mapping[str, str]) -> set[tuple[str, date]]:
    """The account days on which the ordinary report of the campaigns shows what the decision data counts: an
    impression, spend, a link click, or the account's own event, which a conversion on a day without an
    impression is too. Any other action says nothing against a day of zeros."""
    if RAW_CAMPAIGNS not in _tables(pipeline):
        return set()
    found: set[tuple[str, date]] = set()
    counted = (
        "arrayExists(a -> JSONExtractString(a, 'action_type') IN (%s, 'link_click'), "
        "JSONExtractArrayRaw(ifNull(actions, '[]')))"
    )
    with pipeline.sql_client() as client:
        for account_id, event in events.items():
            rows = client.execute_sql(
                f"SELECT DISTINCT date FROM {RAW_CAMPAIGNS} WHERE account_id = %s "
                f"AND (impressions > 0 OR spend > 0 OR {counted})",
                account_id,
                event,
            )
            found |= {(account_id, row[0]) for row in rows or []}
    return found


def settled_days(pipeline: dlt.Pipeline) -> set[tuple[str, date]]:
    """The account days that need no witness: somebody found the day empty and a pull agreed (he saw what the
    other reports say), or delivery on it is on record already."""
    with pipeline.sql_client() as client:
        rows = client.execute_sql(
            f"SELECT DISTINCT account_id, date FROM {RAW_DAYS} WHERE confirmed_empty OR delivery_seen"
        )
    return {(account_id, day) for account_id, day in rows or []}


def witness_activity(pipeline: dlt.Pipeline, events: Mapping[str, str], now: Callable[[], datetime]) -> int:
    """Store what the ordinary report of the campaigns shows now: one row for each account day with activity
    that has none on record yet (``witness_record``). The daily run calls it BEFORE it replaces that report,
    so an hour's word of a conversion outlives the replacement, a failed pull and a stopped run alike; every
    decision run calls it again. From then on the view holds an empty answer for that day to be unknown,
    whenever it was stored, and the day is pulled again like any other that cannot be used. Returns how many
    it stored."""
    prepare(pipeline)
    found = sorted(active_days(pipeline, events) - settled_days(pipeline))
    if found:
        at = now()
        _load(
            pipeline, (witness_record(account_id, day, events[account_id], at) for account_id, day in found)
        )
        log.warning(
            "meta_ads decision data: the campaigns report shows activity on %d day(s) new to it", len(found)
        )
    return len(found)


def _load(pipeline: dlt.Pipeline, rows: Iterable[dict[str, Any]]) -> None:
    """One load that is known to have carried ``rows``. Another run of this source shares the pipeline's
    working folder: when it left a package there, ``pipeline.run`` loads that one and returns without reading
    what it was given. So the folder is held alone from the drain to the end of the load (``alone``; the
    ordinary load of ``omw.pipelines.meta_ads`` holds it too). Should a package be there all the same, left by
    something that does not ask, it is finished and the same rows are given again, untouched as they are until
    somebody reads them; after ``LOAD_TRIES`` the run fails loudly, never quietly without its rows."""
    read: list[bool] = []

    def given() -> Iterator[dict[str, Any]]:
        yield from rows
        read.append(True)

    mine = given()
    with alone(pipeline):
        for _ in range(LOAD_TRIES):
            drain(pipeline)
            pipeline.run(_decision_source(mine))
            if read:
                return
    raise RuntimeError(
        f"meta_ads decision data: {LOAD_TRIES} loads in a row carried another run's package, "
        "and not this one's rows"
    )


def _pull_chunk(
    chunk: Sequence[Task],
    pulled: list[DayPull],
    failed: dict[str, str],
    pacer: MetaPacer,
    ask: Callable[[Task], DayPull | None],
) -> Iterator[dict[str, Any]]:
    """The rows of ``chunk``. Notes in ``pulled`` what was given out, without the ads, and in ``failed`` the
    accounts it gave up on."""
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
    with alone(pipeline):
        drain(pipeline)
    if RAW_DAYS not in _tables(pipeline) or "witness" not in _columns(pipeline):
        _load(pipeline, ())
    apply_marts(pipeline, DECISION_SQL)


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
    from ``since`` on that cannot be used yet. A day is an account's own, and one still running is never
    pulled. The same call goes on where a stopped one ended.

    ``accept_empty``: the account days somebody looked at in Meta and found empty. They are pulled again now,
    and when Meta says so too, only a pull that shows delivery later speaks against it."""
    if (days is None) == (since is None):
        raise ValueError("pull_decision takes either days or since")
    result = DecisionResult()
    witness_activity(pipeline, events, now)  # before the days are judged: it can make one of them unknown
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
    tasks = within_budget(tasks, backfill=since is not None)
    tasks.sort(key=lambda task: task.order)

    def ask(task: Task) -> DayPull | None:
        if task.day < reach(task.account.last_whole_day(now())):
            return None  # a long backfill can be overtaken by the edge of what Meta still has
        key = task.account.account_id, task.day
        return pull_day(task.account, task.day, page_size, polling, sleep, now, key in accept_empty)

    while tasks and pacer.stopped is None:
        chunk, tasks = tasks[:CHUNK_DAYS], tasks[CHUNK_DAYS:]
        pulled: list[DayPull] = []
        # Asked of Meta first, and only then loaded: the folder is held for the load alone, not for as long
        # as Meta takes to answer, so an hourly run never waits behind a backfill that is being paced.
        _load(pipeline, list(_pull_chunk(chunk, pulled, result.failed, pacer, ask)))
        if not pulled:
            continue
        for key, reason in _verdicts(pipeline, pulled).items():
            if reason:
                result.problems[key] = reason
            else:
                result.whole += 1
    result.stopped = pacer.stopped
    return result
