"""The Meta decision data on ClickHouse, continued: what an hourly run brings in, the days a backfill reads
again, the day an account was made, the history the check asks for, and totals that add up to the unit."""

from __future__ import annotations

from datetime import UTC, date, datetime, timedelta

import dlt
import pytest
from clickhouse_connect.driver.client import Client

from omw.checks.results import Status
from omw.pacing import MetaPacer
from omw.pipelines import meta_decision
from omw.pipelines.meta_ads import run
from tests.integration.test_meta_decision import (
    DAYS,
    DOUBT,
    MADE,
    NOON,
    RAW,
    Clock,
    _check,
    _copies,
    _daily,
    _fill,
    _read,
    _reads_and_stores_nothing,
    _rows,
    _state,
    clock,
    pipeline,
)
from tests.unit.meta_ads.decision_world import ACCOUNT_ID, D1, D2, D3, EVENT, WORLD, AdDay, Graph, connected

pytestmark = pytest.mark.integration
__all__ = ["clock", "pipeline"]  # the fixtures of the first file


def test_what_an_hourly_run_brings_in_stands_against_a_known_zero_at_once(
    pipeline: dlt.Pipeline, clock: Clock, agent_client: Client
) -> None:
    """Yesterday is whole and zero. The hourly run, which pulls no decision data, loads a conversion for it:
    whoever reads the day right after that run must not get the zero."""
    _daily(pipeline, clock, Graph(WORLD))
    assert _state(agent_client)[D3] == (1, "")
    _hourly(pipeline, clock, Graph([*WORLD, AdDay(D3, "c1", "s1", "a1", 0.0, 0, 0, clicked=1)]))
    assert _state(agent_client)[D3] == (0, DOUBT)
    assert _state(agent_client)[D2] == (1, "")


LOADING = "the report of the campaigns is being loaded, and nobody has looked yet at what it shows now"
LOADS = RAW.replace("decision_days", "decision_loads")


def _hourly(pipeline: dlt.Pipeline, clock: Clock, graph: Graph) -> None:
    pacer = MetaPacer(sleep=lambda _: None)
    run(
        pipeline,
        "today",
        [ACCOUNT_ID],
        today=date(2026, 10, 4),
        pacer=pacer,
        accounts=connected(pacer, graph),
        entities=(),
        events={ACCOUNT_ID: EVENT},
        sleep=lambda _: None,
        now=clock,
    )


def test_no_empty_answer_is_believed_while_a_load_of_the_report_began_and_did_not_end(
    pipeline: dlt.Pipeline, clock: Clock, admin_client: Client, agent_client: Client
) -> None:
    """The word that a load began stands until a load that began no earlier has ended. It speaks only against
    empty answers, from the first day of that load on, and not against a day somebody confirmed."""
    _daily(pipeline, clock, Graph(WORLD))
    events, ask = {ACCOUNT_ID: EVENT}, meta_decision.report_load
    phases = lambda: _rows(admin_client, f"SELECT phase, count() FROM {LOADS} GROUP BY phase ORDER BY phase")  # noqa: E731
    assert phases() == [("begun", 1), ("ended", 1)] and _state(agent_client)[D3] == (
        1,
        "",
    )  # the daily run's own
    ask(pipeline, events, "begun", D3 + timedelta(days=1), clock)
    assert _state(agent_client)[D3] == (1, "")  # a load reaches no day before its first
    open_ = ask(pipeline, events, "begun", D1, clock)
    ask(pipeline, events, "begun", D1, clock)  # and one after it that nobody ever ends
    state = _state(agent_client)
    assert state[D3] == (0, LOADING) and state[D1] == state[D2] == (
        1,
        "",
    )  # days that delivered are no empty answers
    assert _check(agent_client, admin_client).status is Status.FAIL
    other = ask(pipeline, events, "begun", D3, clock)
    ask(pipeline, events, "ended", D3, clock, {ACCOUNT_ID: "no-such-load"})
    assert _state(agent_client)[D3] == (0, LOADING)  # an end that names no load that began ends none
    ask(pipeline, events, "ended", D1, clock, open_)
    assert _state(agent_client)[D3] == (0, LOADING)  # the ones that began after it are still open
    ask(pipeline, events, "ended", D3, clock, other)
    # the newest that began has ended: it looked at everything the ones before it left, ended or not
    assert _state(agent_client)[D3] == (1, "")
    assert _check(agent_client, admin_client).status is not Status.FAIL
    twin = f"SELECT account_id, 'begun', 'twin', first_day, at FROM {LOADS} WHERE phase = 'begun' "
    columns = "(account_id, phase, load_id, first_day, at)"
    admin_client.command(f"INSERT INTO {LOADS} {columns} {twin} AND load_id = '{other[ACCOUNT_ID]}'")
    assert _state(agent_client)[D3] == (0, LOADING)  # of two that began in one moment the open one counts
    ask(pipeline, events, "ended", D3, clock, {ACCOUNT_ID: "twin"})
    assert _state(agent_client)[D3] == (1, "")
    # one that began before the last look and never ended: that look saw everything since
    admin_client.command(
        f"INSERT INTO {LOADS} (account_id, phase, load_id, first_day, at) "
        f"VALUES ('{ACCOUNT_ID}', 'begun', 'old', '{D1}', '2026-01-01 00:00:00')"
    )
    assert _state(agent_client)[D3] == (1, "")
    # two that are open: the earlier one still reaches its days, though the later one begins after them
    ask(pipeline, events, "begun", D1, clock)
    newer = ask(pipeline, events, "begun", D3 + timedelta(days=1), clock)
    assert _state(agent_client)[D3] == (0, LOADING)
    ask(
        pipeline, events, "ended", D3 + timedelta(days=1), clock, newer
    )  # and the later one's look covers both
    assert _state(agent_client)[D3] == (1, "")
    # and somebody who looked at the day and found it empty is believed through a load
    _fill(pipeline, clock, Graph(WORLD), since=D3, accept_empty=[(ACCOUNT_ID, D3)])
    ask(pipeline, events, "begun", D1, clock)
    assert _state(agent_client)[D3] == (1, "")


def test_the_first_load_of_an_account_holds_like_any_other_and_its_word_must_arrive(
    pipeline: dlt.Pipeline, clock: Clock, agent_client: Client, monkeypatch: pytest.MonkeyPatch
) -> None:
    """No load of the account has ever ended: one that began is open all the same. And a word that the load
    carried nowhere is an error, before anything is replaced on the strength of it."""
    _fill(pipeline, clock, since=D1)  # decision data only: no report was ever loaded
    assert _state(agent_client)[D3] == (1, "")
    meta_decision.report_load(pipeline, {ACCOUNT_ID: EVENT}, "begun", D1, clock)
    assert _state(agent_client)[D3] == (0, LOADING)
    monkeypatch.setattr(type(pipeline), "run", _reads_and_stores_nothing)
    for phase in ("begun", "ended"):
        with pytest.raises(RuntimeError, match=f"a load has {phase} is not stored"):
            meta_decision.report_load(pipeline, {ACCOUNT_ID: EVENT}, phase, D1, clock)


def test_a_run_that_dies_after_its_load_leaves_no_zero_standing(
    pipeline: dlt.Pipeline, clock: Clock, agent_client: Client, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The hourly run loads a conversion for yesterday, which is whole and zero, and is gone before it has
    looked at what it loaded. Nobody may read the zero meanwhile; the next run looks first, and then the
    conversion itself stands against the day."""
    _daily(pipeline, clock, Graph(WORLD))
    late = Graph([*WORLD, AdDay(D3, "c1", "s1", "a1", 0.0, 0, 0, clicked=1)])
    looks, real = [], meta_decision.witness_activity

    def dies_at_the_second(*args: object) -> int:
        looks.append(1)
        if len(looks) == 2:
            raise KeyboardInterrupt  # the process is gone: nothing after the load runs
        return real(*args)  # type: ignore[arg-type]

    monkeypatch.setattr("omw.pipelines.meta_ads.witness_activity", dies_at_the_second)
    with pytest.raises(KeyboardInterrupt):
        _hourly(pipeline, clock, late)
    assert _state(agent_client)[D3] == (0, LOADING)
    monkeypatch.setattr("omw.pipelines.meta_ads.witness_activity", real)
    _hourly(pipeline, clock, late)
    assert _state(agent_client)[D3] == (0, DOUBT)


def test_a_load_that_fails_is_looked_at_and_ended_all_the_same(
    pipeline: dlt.Pipeline, clock: Clock, agent_client: Client, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Whatever the load did before it failed is in the report now, and nothing else changes it in this hold:
    the run looks, says that the load has ended, and fails with the load's own error."""
    _daily(pipeline, clock, Graph(WORLD))

    def fails(*_: object, **__: object) -> None:
        raise RuntimeError("the load broke")

    monkeypatch.setattr("omw.pipelines.meta_ads.run_then_log", fails)
    with pytest.raises(RuntimeError, match="the load broke"):
        _hourly(pipeline, clock, Graph(WORLD))
    assert _state(agent_client)[D3] == (1, "")


def test_a_backfill_reads_again_the_whole_days_whose_figures_are_overdue(
    pipeline: dlt.Pipeline, clock: Clock, agent_client: Client
) -> None:
    """Whole, counted for the same event, and not read for sixteen days while Meta could still change them:
    the command the check names takes them. Read a moment ago, it leaves them."""
    _fill(pipeline, clock)
    fresh = Graph(WORLD)
    _fill(pipeline, clock, fresh)
    assert fresh.calls == []
    stale = Graph(WORLD)
    _fill(pipeline, Clock(NOON + timedelta(days=16)), stale, since=D1)
    asked = {day for _, day in stale.calls}
    assert {D1.isoformat(), D2.isoformat(), D3.isoformat()} <= asked
    assert [grain for grain, day in stale.calls if day == D1.isoformat()] == ["account", "campaign", "ad"]


def test_delivery_that_was_seen_before_the_day_an_account_says_it_was_made_is_not_excused(
    pipeline: dlt.Pipeline, clock: Clock, admin_client: Client, agent_client: Client
) -> None:
    """A pull of 1 October saw a conversion and did not learn when the account was made. A later pull says:
    on the 2nd. The 1st delivered, so the account is as old as the 1st, and the history starts there."""
    _fill(pipeline, clock, Graph(WORLD, facts={"created_time": None}))
    later = Graph(WORLD, facts={"created_time": "2026-10-02T09:00:00-0400"})
    _daily(pipeline, clock, later)  # the daily run reads its last days again
    assert D3.isoformat() in {day for _, day in later.calls}
    assert {row[0] for row in _rows(agent_client, f"SELECT account_created FROM {DAYS}")} == {D1}
    assert _read(agent_client).account_created == D1
    # a witness of an earlier day counts the same: the report of the campaigns showed it
    _copies(
        admin_client,
        "REPLACE ('w0' AS pull_id, toDate('2026-09-30') AS date, true AS witness, true AS delivery_seen, "
        "false AS whole, toDate('1970-01-01') AS account_created)",
    )
    assert _read(agent_client).account_created == date(2026, 9, 30)
    # and where nobody ever said when it was made, seen delivery does not make the day up
    admin_client.command(
        f"ALTER TABLE {RAW} UPDATE account_created = '1970-01-01' WHERE 1 SETTINGS mutations_sync = 2"
    )
    assert _read(agent_client).account_created is None


def test_the_check_names_the_history_nobody_pulled(
    pipeline: dlt.Pipeline, clock: Clock, admin_client: Client, agent_client: Client
) -> None:
    """The account was made on 28 September and its first pull began at 1 October: three days are missing,
    and they are no day of the window's. The check passed over them before."""
    _fill(pipeline, clock)
    warned = _check(agent_client, admin_client)
    assert warned.status is Status.WARN and "3 of them never pulled" in warned.detail
    assert f"decision --since {MADE}" in warned.detail
    _fill(pipeline, clock, since=MADE)
    assert _check(agent_client, admin_client).status is Status.PASS


def test_the_history_the_check_asks_for_begins_where_meta_still_reports(
    pipeline: dlt.Pipeline, clock: Clock, admin_client: Client, agent_client: Client
) -> None:
    """An account of 2020: Meta has 37 months. The days before that cannot be had, and are counted apart from
    those that can and were never pulled."""
    _fill(pipeline, clock, Graph(WORLD, facts={"created_time": "2020-01-01T09:00:00-0500"}))
    first = date(2023, 9, 4)  # 37 months before the day after the last whole one, 3 October 2026
    warned = _check(agent_client, admin_client)
    assert warned.status is Status.WARN and f"{(D1 - first).days} of them never pulled" in warned.detail
    assert f"decision --since {first}" in warned.detail
    assert f"{(first - date(2020, 1, 1)).days} day(s) of its history are older than Meta's" in warned.detail


def test_the_check_says_so_when_nobody_knows_when_the_account_was_made(
    pipeline: dlt.Pipeline, clock: Clock, admin_client: Client, agent_client: Client
) -> None:
    _fill(pipeline, clock, Graph(WORLD, facts={"created_time": None}))
    warned = _check(agent_client, admin_client)
    assert warned.status is Status.WARN and "when the account was made" in warned.detail


def test_a_day_that_is_a_cent_off_is_unknown_and_is_pulled_until_it_adds_up(
    pipeline: dlt.Pipeline, clock: Clock, admin_client: Client, agent_client: Client
) -> None:
    """The account says 185.51 and the campaigns add up to 185.50: whoever decides on this data decides on
    exact totals, so the day is one nobody can use. The check fails for it, and every run asks again."""
    off = Graph(WORLD, patch={("account", D1.isoformat()): {"spend": "185.51"}})
    _fill(pipeline, clock, off, since=MADE)
    state = _state(agent_client)
    assert state[D1] == (0, "the campaigns do not add up to the account") and state[D2] == state[D3] == (
        1,
        "",
    )
    failed = _check(agent_client, admin_client)
    assert failed.status is Status.FAIL and "do not add up" in failed.detail
    sound = Graph(WORLD)  # Meta's figures add up now
    _fill(pipeline, clock, sound, since=MADE)
    assert {day for _, day in sound.calls} == {D1.isoformat()} and _state(agent_client)[D1] == (1, "")
    assert _check(agent_client, admin_client).status is not Status.FAIL


def test_a_whole_day_that_had_its_last_read_is_not_pulled_again(pipeline: dlt.Pipeline, clock: Clock) -> None:
    """Meta has had its last word on the three days: no backfill asks for them once more."""
    _fill(pipeline, clock, since=MADE)
    at, end = Clock(datetime(2026, 12, 1, 16)), date(2026, 11, 30)
    _fill(pipeline, at, Graph(WORLD), since=end)  # their last reads, and the last day of November
    idle = Graph(WORLD)
    _fill(pipeline, at, idle, since=end)
    assert idle.calls == []


def test_a_day_somebody_found_empty_is_no_part_of_the_budget_for_last_reads(
    pipeline: dlt.Pipeline, clock: Clock, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Three whole days wait for their last read, and this run may take none of them: the one that was named
    is asked all the same."""
    _fill(pipeline, clock, since=MADE)
    monkeypatch.setattr(meta_decision, "RETRIES", 0)
    graph, end = Graph(WORLD), date(2026, 11, 30)
    at = Clock(datetime(2026, 12, 1, 16, tzinfo=UTC))
    _fill(pipeline, at, graph, since=end, accept_empty=[(ACCOUNT_ID, D3)])
    waiting = {day.isoformat() for day in (D1, D2, D3)}  # the last day of November comes too
    assert waiting & {day for _, day in graph.calls} == {D3.isoformat()}


def test_delivery_the_campaigns_report_showed_is_asked_for_by_the_first_backfill(
    pipeline: dlt.Pipeline, clock: Clock, agent_client: Client
) -> None:
    """No decision pull yet. The ordinary report shows 1 October, and Meta says the account is of the 2nd:
    the backfill that was asked from the 1st takes the 1st."""
    _daily(pipeline, clock, Graph(WORLD), decision=False)
    young = Graph(WORLD, facts={"created_time": "2026-10-02T09:00:00-0400"})
    _fill(pipeline, clock, young, since=D1)
    assert D1.isoformat() in {day for _, day in young.calls} and _state(agent_client)[D1] == (1, "")
