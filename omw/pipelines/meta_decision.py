"""Loading the Meta decision data (``omw.sources.meta_ads.decision``): which days to pull, in which order, and
the proof that what was pulled is stored. The daily and weekly runs of ``omw.pipelines.meta_ads`` call it
after their own load, and so does the backfill (``decision --since``).

The table is append-only. Which pull of a day counts, and whether it can be believed, is decided by the view
at every read, from every pull of the day that was ever stored. So nothing has to be carried from one pull to
the next, and two runs at once cannot undo each other."""

from __future__ import annotations

import json
import logging
import time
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
from omw.pipelines.pending import alone, drain, writer, writers
from omw.sources.meta_ads.api import connect_all
from omw.sources.meta_ads.decision import (
    BEGUN,
    DECISION_TABLE,
    ENDED,
    LOADS_TABLE,
    DayPull,
    counted_action,
    day_columns,
    load_columns,
    load_record,
    pull_day,
    witness_record,
)
from omw.sources.meta_ads.decision_accounts import DecisionAccount, describe_account
from omw.sources.meta_ads.finality import RESTATED_DAYS, is_final, is_overdue, reach
from omw.sources.meta_ads.helpers import DEFAULT_POLLING, JobPolling
from omw.sources.meta_ads.source import SOURCE_NAME, account_timezone

log = logging.getLogger(__name__)

DECISION_SQL = SQL_DIR / "20_meta_ads_marts_decision.sql"
RAW_DAYS = f"{SOURCE_NAME}___{DECISION_TABLE}"
RAW_LOADS = f"{SOURCE_NAME}___{LOADS_TABLE}"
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
DISPUTED = "Meta answers that nothing was delivered, and delivery has been seen"
"""The view's reason for a day whose newest pull is empty while delivery is on record and nobody has confirmed
the day since. The only days ``--accept-empty`` is taken for."""


@dataclass(frozen=True)
class Held:
    """What the warehouse says of one day before it is pulled."""

    whole: bool
    event: str
    pulled_at: datetime
    zone: str = "UTC"
    created: date | None = None
    """The day the account was made, as the warehouse has it: the earliest any pull ever said."""
    reason: str = ""
    """Why the view cannot use the day, empty when it can."""
    pull: str = ""
    """The pull the view judged the day by."""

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
    account: DecisionAccount,
    held: Mapping[date, Held],
    first: date,
    last: date,
    again: bool,
    now: datetime | None = None,
    delivered: date | None = None,
) -> list[Task]:
    """The days of ``first``..``last`` to pull (``window``), every older one that was pulled and cannot be
    used (``repair``), and every one that was last read while Meta could still change it (``final``).
    ``again``: the usable days of the window too, because Meta restates them. The days before the account
    was made hold nothing, and those before Meta's reach cannot be had: neither is asked for. The day it was
    made is the earliest that Meta says now or the warehouse ever heard (the view judges by that one). A
    backfill's window holds the days it names that are due for their last read too, and those whose figures
    are overdue at ``now`` (``is_overdue``, the rule of the check): that is how a long gap is caught up, and
    how the command the check names repairs what the check found. How many of the last two kinds one run
    takes is for the run to say (``within_budget``), over all its accounts. ``delivered``: the first day on
    which delivery of the account is on record, by a pull or by a witness (``first_delivery``): where anybody
    knows when the account was made, that day is no later than this one, also before its first pull is
    stored (the view says the same from then on)."""
    born = [day for day in (account.created, *(h.created for h in held.values())) if day]
    born += [delivered] if born and delivered else []
    oldest = max(reach(last), min(born, default=date.min))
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
        overdue = {
            d for d in usable if now is not None and is_overdue(d, held[d].pulled_at, now, held[d].zone)
        }
        window -= usable - final - overdue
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


@dlt.source(name=SOURCE_NAME, max_table_nesting=0)
def _decision_source(
    rows: Iterable[dict[str, Any]], loads: Iterable[dict[str, Any]]
) -> Iterator[DltResource]:
    def given(items: Iterable[dict[str, Any]]) -> Iterator[Any]:
        yield dlt.mark.materialize_table_schema()  # the views read the table, also when it is empty
        yield from items

    days = dlt.resource(given(rows), name=DECISION_TABLE, write_disposition="append", columns=day_columns())
    yield clickhouse_adapter(days, sort=list(KEY))
    words = dlt.resource(given(loads), name=LOADS_TABLE, write_disposition="append", columns=load_columns())
    yield clickhouse_adapter(words, sort=["account_id", "at"])


def _tables(pipeline: dlt.Pipeline) -> set[str]:
    with pipeline.sql_client() as client:
        rows = client.execute_sql("SELECT name FROM system.tables WHERE database = currentDatabase()")
    return {row[0] for row in rows or []}


def held_days(pipeline: dlt.Pipeline, account_id: str) -> dict[date, Held]:
    """Every day of the account that was pulled, as the view judges it now."""
    with pipeline.sql_client() as client:
        rows = client.execute_sql(
            f"SELECT date, whole, event, pulled_at, timezone, account_created, reason, pull_id FROM {VIEW} "
            "WHERE account_id = %s",
            account_id,
        )
    return {
        day: Held(bool(whole), event, instant(at), zone, made if made.year > 1970 else None, reason, pull)
        for day, whole, event, at, zone, made, reason, pull in rows or []
    }


def confirmed_days(pipeline: dlt.Pipeline, account_id: str) -> set[date]:
    """The days of the account that somebody ever confirmed as empty, with a pull that agreed."""
    with pipeline.sql_client() as client:
        rows = client.execute_sql(
            f"SELECT DISTINCT date FROM {RAW_DAYS} WHERE account_id = %s AND confirmed_empty", account_id
        )
    return {row[0] for row in rows or []}


def _in_dispute(pipeline: dlt.Pipeline, account_id: str, day: date, pull: str) -> bool:
    """The day is judged by the same pull as when it was named, and its empty answer is still in dispute."""
    with pipeline.sql_client() as client:
        rows = client.execute_sql(
            f"SELECT pull_id, reason FROM {VIEW} WHERE account_id = %s AND date = %s", account_id, day
        )
    return [tuple(row) for row in rows or []] == [(pull, DISPUTED)]


def first_delivery(pipeline: dlt.Pipeline, account_id: str) -> date | None:
    """The first day on which delivery of the account is on record, by a pull or by a witness."""
    with pipeline.sql_client() as client:
        rows = client.execute_sql(
            f"SELECT min(date), count() FROM {RAW_DAYS} WHERE account_id = %s AND delivery_seen", account_id
        )
    return rows[0][0] if rows and rows[0][1] else None


def _columns_of(pipeline: dlt.Pipeline, table: str) -> set[str]:
    with pipeline.sql_client() as client:
        rows = client.execute_sql(
            "SELECT name FROM system.columns WHERE database = currentDatabase() AND table = %s", table
        )
    return {row[0] for row in rows or []}


def active_days(pipeline: dlt.Pipeline, events: Mapping[str, str]) -> set[tuple[str, date]]:
    """The account days on which the ordinary report of the campaigns shows what the decision data counts: an
    impression, spend, or a link click or the account's own event with a count above zero
    (``counted_action``, the rule a decision pull is read by), which a conversion on a day without an
    impression is too. Any other action, and one that is named with nothing counted, says nothing against a
    day of zeros."""
    if RAW_CAMPAIGNS not in _tables(pipeline):
        return set()
    found: set[tuple[str, date]] = set()
    named = (
        "arrayExists(a -> JSONExtractString(a, 'action_type') IN (%s, 'link_click'), "
        "JSONExtractArrayRaw(ifNull(actions, '[]')))"
    )
    shown = "(ifNull(impressions, 0) > 0 OR ifNull(spend, 0) > 0)"
    with pipeline.sql_client() as client:
        for account_id, event in events.items():
            rows = client.execute_sql(
                f"SELECT DISTINCT date FROM {RAW_CAMPAIGNS} WHERE account_id = %s AND {shown}", account_id
            )
            found |= {(account_id, row[0]) for row in rows or []}
            rows = client.execute_sql(
                f"SELECT date, actions FROM {RAW_CAMPAIGNS} "
                f"WHERE account_id = %s AND NOT {shown} AND {named}",
                account_id,
                event,
            )
            found |= {
                (account_id, day) for day, actions in rows or [] if counted_action(_json(actions), event)
            }
    return found


def _json(text: Any) -> Any:
    try:
        return json.loads(text) if isinstance(text, str) else text
    except ValueError:
        return None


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
    that has none on record yet (``witness_record``). Every run of the
    source calls it, the hourly one too, BEFORE it replaces that report and inside the same hold of the
    folder (``alone``), so an hour's word of a conversion outlives the replacement, a failed pull and a
    stopped run alike; every decision run calls it again. It returns only when the rows are in the warehouse:
    a load that lost them fails here, and nothing is replaced. From then on the view holds an empty answer for
    that day to be unknown, whenever it was stored, and the day is pulled again like any other that cannot be
    used. Returns how many it stored."""
    with alone(pipeline):  # the look, the rows and their proof are one step: no other run writes between them
        prepare(pipeline)
        found = sorted(active_days(pipeline, events) - settled_days(pipeline))
        if not found:
            return 0
        at = now()
        rows = [witness_record(account_id, day, events[account_id], at) for account_id, day in found]
        _load(pipeline, rows)
        _stored(pipeline, [(row["pull_id"], (row["account_id"], row["date"])) for row in rows])
    log.warning(
        "meta_ads decision data: the campaigns report shows activity on %d day(s) new to it", len(found)
    )
    return len(found)


def _stored(pipeline: dlt.Pipeline, pulls: Sequence[tuple[str, tuple[str, date]]]) -> None:
    """Every one of these rows is in the warehouse, or an error: a load can end without one and without a
    word."""
    ids = ",".join(pull_id for pull_id, _ in pulls)
    with pipeline.sql_client() as client:
        stored = client.execute_sql(
            f"SELECT pull_id FROM {RAW_DAYS} WHERE has(splitByChar(',', %s), pull_id)", ids
        )
    held = {row[0] for row in stored or []}
    lost = [key for pull_id, key in pulls if pull_id not in held]
    if lost:
        raise RuntimeError(f"meta_ads decision data was loaded and is not stored: {lost}")


def _load(
    pipeline: dlt.Pipeline, rows: Iterable[dict[str, Any]], loads: Iterable[dict[str, Any]] = ()
) -> None:
    """One load that is known to have carried ``rows`` and ``loads`` (words about a load of the campaigns
    report, ``load_record``). Another run of this source shares the pipeline's
    working folder: when it left a package there, ``pipeline.run`` loads that one and returns without reading
    what it was given. So the folder is held alone from the drain to the end of the load (``alone``; the
    ordinary load of ``omw.pipelines.meta_ads`` holds it too). Should a package be there all the same, left by
    something that does not ask, it is finished and the same rows are given again, untouched as they are until
    somebody reads them; after ``LOAD_TRIES`` the run fails loudly, never quietly without its rows. A load
    with a job that failed for good is an error too, whatever the configuration says of such jobs."""
    read: list[bool] = []

    def given(items: Iterable[dict[str, Any]]) -> Iterator[dict[str, Any]]:
        yield from items
        read.append(True)

    mine, words = given(rows), given(loads)
    with alone(pipeline):
        for _ in range(LOAD_TRIES):
            drain(pipeline)
            pipeline.run(_decision_source(mine, words)).raise_on_failed_jobs()
            if len(read) == 2:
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
    _stored(pipeline, [(pull.record["pull_id"], pull.key) for pull in pulled])
    with pipeline.sql_client() as client:
        rows = client.execute_sql(
            f"SELECT account_id, date, reason FROM {VIEW} WHERE has(splitByChar(',', %s), pull_id)", ids
        )
    return {(account_id, day): reason for account_id, day, reason in rows or []}


def prepare(pipeline: dlt.Pipeline) -> None:
    """The table and the views over it: before anything is asked of them, and after a run that died before it
    came to this."""
    with alone(pipeline):
        drain(pipeline)
    if not {RAW_DAYS, RAW_LOADS} <= _tables(pipeline) or "witness" not in _columns_of(pipeline, RAW_DAYS):
        _load(pipeline, ())
    apply_marts(pipeline, DECISION_SQL)


class LoadUnderWayError(RuntimeError):
    """Another working folder loads this warehouse: nothing is replaced from this one."""


@dataclass(frozen=True)
class OpenLoad:
    account_id: str
    load_id: str
    writer: str
    event: str
    first: date


def has_loads(pipeline: dlt.Pipeline) -> bool:
    """Loads of the campaigns report were ever put on record in this warehouse."""
    return RAW_LOADS in _tables(pipeline)


def open_loads(pipeline: dlt.Pipeline, accounts: Iterable[str]) -> list[OpenLoad]:
    """The loads of the campaigns report of these accounts that began and did not end, as the view counts
    them: a load is the word that it began, and only a word of the same folder under the same id ends it."""
    with pipeline.sql_client() as client:
        rows = client.execute_sql(
            "SELECT account_id, load_id, writer, anyIf(event, phase = 'begun'), "
            f"minIf(first_day, phase = 'begun') FROM {RAW_LOADS} "
            "WHERE has(splitByChar(',', %s), account_id) GROUP BY account_id, load_id, writer "
            "HAVING countIf(phase = 'begun') > 0 AND countIf(phase = 'ended') = 0 "
            "ORDER BY account_id, load_id, writer",
            ",".join(sorted(accounts)),
        )
    return [OpenLoad(*row) for row in rows or []]


def _say(pipeline: dlt.Pipeline, words: Sequence[dict[str, Any]]) -> None:
    """Store these words about loads, and return only when every one is in the warehouse, the phase with the
    id: the word that a load has ended is not there because the word that it began is."""
    if not words:
        return
    _load(pipeline, (), words)
    ids = ",".join(sorted({word["load_id"] for word in words}))
    with pipeline.sql_client() as client:
        stored = client.execute_sql(
            f"SELECT load_id, phase FROM {RAW_LOADS} WHERE has(splitByChar(',', %s), load_id)", ids
        )
    there = {(row[0], row[1]) for row in stored or []}
    lost = sorted({word["phase"] for word in words if (word["load_id"], word["phase"]) not in there})
    if lost:
        raise RuntimeError(f"meta_ads decision data: the word that a load has {lost[0]} is not stored")


def _alone_here(pipeline: dlt.Pipeline, mine: Collection[str]) -> None:
    """One warehouse takes the Meta reports from ONE working folder. A word of another folder, about any
    account, begun or ended, says that another one loads here: this one replaces nothing. ``mine``: the names
    of this folder (``pending.writers``), its own and those of the folders it follows."""
    with pipeline.sql_client() as client:
        rows = client.execute_sql(f"SELECT DISTINCT writer FROM {RAW_LOADS}")
    others = sorted({row[0] for row in rows or []} - set(mine))
    if others:
        raise LoadUnderWayError(
            f"meta_ads: this warehouse is loaded from another working folder ({', '.join(others)}), and one "
            "warehouse takes the Meta reports from one folder only: two would replace each other's reports "
            "unseen. Nothing is replaced from here. Run from that folder; or, when it is gone for good, add "
            "its name to this one's (docs/design/ads-decision-data.md)."
        )


def begin_load(
    pipeline: dlt.Pipeline,
    events: Mapping[str, str],
    first: date,
    now: Callable[[], datetime],
    accounts: Iterable[str] = (),
) -> dict[str, str]:
    """Say that a load of the campaigns report begins, for every account of ``events``, and return account
    id -> the id of its load, for ``report_load`` to end it by. ``omw.pipelines.meta_ads.run`` calls it
    inside its hold of the folder, before it replaces anything. ``accounts``: every account whose report the
    run can replace, also one that is no part of ``events`` any more.

    First, what this folder left: a load of its own that began and did not end, for any of those accounts, is
    dead, because this run holds the folder. What the report shows is looked at for the conversion that load
    counted, which need not be today's and need not be configured any more, and then the load is ended. Then
    the one-folder rule (``_alone_here``): a word of another folder in the warehouse, and this run ends with
    ``LoadUnderWayError``, having replaced nothing. Then the word that the load began, the rule once more
    (another folder that began in the same moment is seen now by one of the two at least; whoever sees the
    other takes its own word back and replaces nothing; when both do, both stay refused until a person says
    which folder goes on, ``pending.writers``), and a look at the report as it stands, for today's
    conversions: after this nothing but this run changes it."""
    with alone(pipeline):
        prepare(pipeline)
        mine = writers(pipeline)
        dead = [load for load in open_loads(pipeline, {*events, *accounts}) if load.writer in mine]
        for event in sorted({load.event for load in dead}):
            witness_activity(pipeline, {load.account_id: event for load in dead if load.event == event}, now)
        at = now()
        _say(
            pipeline,
            [load_record(d.account_id, ENDED, d.first, at, d.writer, d.event, d.load_id) for d in dead],
        )
        _alone_here(pipeline, mine)
        begun = report_load(pipeline, events, BEGUN, first, now)
        try:
            _alone_here(pipeline, mine)
        except LoadUnderWayError:
            report_load(pipeline, events, ENDED, first, now, begun)  # nothing was replaced under it
            raise
        if events:
            witness_activity(pipeline, events, now)
    return begun


def report_load(
    pipeline: dlt.Pipeline,
    events: Mapping[str, str],
    phase: str,
    first: date,
    now: Callable[[], datetime],
    begun: Mapping[str, str] | None = None,
) -> dict[str, str]:
    """Put on record, for every account of ``events``, that a load of the campaigns report has begun or has
    ended (``load_record``). ``omw.pipelines.meta_ads.run`` says ``BEGUN`` before it replaces the report
    (``begin_load``) and ``ENDED`` after it has looked at what the report shows then (``witness_activity``),
    all in one hold of the folder; ``begun``: what the first call returned, account id -> the id of its load,
    which the second hands back, for every account: an end that names no beginning is a ``ValueError``. A
    process that dies between the two leaves the load begun: from then on the view believes no empty answer
    for a day from ``first`` on, until the next run of this folder has looked and ended that very load. Only
    a word of the folder that began a load ends it: the view matches the two by id AND by folder. It returns
    only when the words are in the warehouse."""
    if phase == ENDED and set(begun or ()) != set(events):
        raise ValueError("the word that a load has ended names the load that began, for every account")
    with alone(pipeline):
        prepare(pipeline)
        at, me = now(), writer(pipeline)
        words = [
            load_record(a, phase, first, at, me, events[a], (begun or {}).get(a)) for a in sorted(events)
        ]
        _say(pipeline, words)
    return {word["account_id"]: word["load_id"] for word in words}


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
    and when Meta says so too, only a pull that shows delivery later speaks against it. It is taken only for
    a day whose empty answer is in dispute (``DISPUTED``: delivery is on record, and Meta's newest answer
    shows none), that is over by the account's calendar of now and that Meta still reports on. Any other day
    that is named, any account that is not one of ``events``, and any account that cannot be read now, is a
    ``ValueError`` before anything is pulled: a day that is whole is never pulled again by hand, and a day
    that is unknown for another reason is asked for again by itself. One exception, so that a command that
    was stopped half way can be given again as it was: a named day that is whole and was confirmed before is
    done, and is passed over. **A confirmation is of the answer that was looked at:** right before the day is
    asked for, the view must still judge it by the same pull and still call it disputed; when a pull arrived
    in between, the day is not asked for, and is reported as a problem to look at again.

    What is named there is no part of any budget of the run."""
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
    refused = sorted((a, day) for a, day in accept_empty if a not in events)
    read: set[str] = set()
    disputed: dict[tuple[str, date], str] = {}
    for account_id, event in events.items():
        try:
            account = describe_account(account_id, event, accounts[account_id], account_timezone)
        except PacerStop:
            break
        except Exception as error:  # noqa: BLE001 - one account that cannot be read must not hold up the rest
            result.failed[account_id] = str(error) if isinstance(error, ValueError) else type(error).__name__
            log.error("meta_ads decision data: account %s: %s", account_id, result.failed[account_id])
            continue
        read.add(account_id)
        last = account.last_whole_day(now())
        first = since if since is not None else last - timedelta(days=(days or 1) - 1)
        if (account.created or date.min) < reach(last):
            result.out_of_reach[account_id] = reach(last)
        held = held_days(pipeline, account_id)
        seen = first_delivery(pipeline, account_id)
        mine = tasks_of(account, held, first, last, again=since is None, now=now(), delivered=seen)
        named = {day for a, day in accept_empty if a == account_id}
        if named:  # what an earlier run of the same command confirmed is done: it is not asked for again
            done = confirmed_days(pipeline, account_id)
            named = {day for day in named if not (day in held and held[day].whole and day in done)}
        refused += [
            (account_id, day)
            for day in sorted(named)
            if not (day in held and held[day].reason == DISPUTED and reach(last) <= day <= last)
        ]
        disputed |= {(account_id, day): held[day].pull for day in named if day in held}
        # What somebody named is a day of the window, whatever else it is due for: no budget cuts it.
        tasks += [t for t in mine if t.day not in named]
        tasks += [Task(account, day, held.get(day)) for day in sorted(named)]
    refused += sorted((a, day) for a, day in accept_empty if a in events and a not in read)
    if refused:
        days_named = ", ".join(f"{account_id}:{day}" for account_id, day in sorted(set(refused)))
        raise ValueError(
            "--accept-empty is for a day whose empty answer is in dispute, on an account that can be read "
            f"now, and these are not: {days_named}"
        )
    tasks = within_budget(tasks, backfill=since is not None)
    tasks.sort(key=lambda task: task.order)

    def ask(task: Task) -> DayPull | None:
        last = task.account.last_whole_day(now())
        if task.day < reach(last):
            return None  # a long backfill can be overtaken by the edge of what Meta still has
        key = task.account.account_id, task.day
        if key not in disputed:
            return pull_day(task.account, task.day, page_size, polling, sleep, now)
        began = now()  # before the look below: a pull that is stored after that look began after this
        if task.day > last or not _in_dispute(pipeline, *key, disputed[key]):
            result.problems[key] = (
                "a pull of the day arrived after it was named as empty: look at it again, and name it again "
                "when Meta is still right"
            )
            log.error("meta_ads decision data for %s on %s: %s", *key, result.problems[key])
            return None
        return pull_day(task.account, task.day, page_size, polling, sleep, now, True, began)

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
