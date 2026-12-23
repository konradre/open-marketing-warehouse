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
    late = Graph([*WORLD, AdDay(D3, "c1", "s1", "a1", 0.0, 0, 0, clicked=1)])
    pacer = MetaPacer(sleep=lambda _: None)
    run(
        pipeline,
        "today",
        [ACCOUNT_ID],
        today=date(2026, 10, 4),
        pacer=pacer,
        accounts=connected(pacer, late),
        entities=(),
        events={ACCOUNT_ID: EVENT},
        sleep=lambda _: None,
        now=clock,
    )
    assert _state(agent_client)[D3] == (0, DOUBT)
    assert _state(agent_client)[D2] == (1, "")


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
    _fill(pipeline, clock, later, since=D3, again=[(ACCOUNT_ID, D3)])
    assert {day for _, day in later.calls} == {D3.isoformat()}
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


def test_a_day_that_is_a_cent_off_is_whole_and_not_exact_and_can_be_asked_for_again(
    pipeline: dlt.Pipeline, clock: Clock, admin_client: Client, agent_client: Client
) -> None:
    """The account says 185.50 and the campaigns add up to 185.49: within what a whole day allows. Who needs
    exact totals reads ``exact``; the check names the day and the command, with every other warning."""
    off = Graph(WORLD, patch={("account", D1.isoformat()): {"spend": "185.51"}})
    _fill(pipeline, clock, off, since=MADE, event="offsite_conversion.custom.typo")
    exact = dict(_rows(agent_client, f"SELECT date, exact FROM {DAYS} WHERE whole"))
    assert exact[D1] == 0 and exact[D2] == 1 and exact[D3] == 1 and _state(agent_client)[D1] == (1, "")
    warned = _check(agent_client, admin_client, event="offsite_conversion.custom.typo")
    assert warned.status is Status.WARN and f"--since {D1} --inexact" in warned.detail
    assert "check the name of the event" in warned.detail  # one warning does not hide another
    # a whole day is not pulled by a backfill; named, it is, though Meta has had its last word on it
    at, end = Clock(datetime(2026, 12, 1, 16)), date(2026, 11, 30)
    last_word = Graph(WORLD, patch=off.patch)
    _fill(pipeline, at, last_word, since=end, event="offsite_conversion.custom.typo")
    assert D1.isoformat() in {day for _, day in last_word.calls}  # read once more, and a cent off for good
    idle, named = Graph(WORLD), Graph(WORLD)
    _fill(pipeline, at, idle, since=end, event="offsite_conversion.custom.typo")
    assert idle.calls == []
    _fill(pipeline, at, named, since=end, event="offsite_conversion.custom.typo", again=[(ACCOUNT_ID, D2)])
    assert {day for _, day in named.calls} == {D2.isoformat()}
    every = Graph(WORLD)  # and every day that is not exact, without naming one
    _fill(pipeline, at, every, since=MADE, event="offsite_conversion.custom.typo", inexact=True)
    three = {day.isoformat() for day in (D1, D2, D3)}  # the days between were never pulled, and come too
    assert three & {day for _, day in every.calls} == {D1.isoformat()}
    assert dict(_rows(agent_client, f"SELECT date, exact FROM {DAYS} WHERE date = '{D1}'")) == {D1: 1}


def test_a_day_that_is_asked_again_is_unknown_until_an_answer_is_stored(
    pipeline: dlt.Pipeline, clock: Clock, agent_client: Client
) -> None:
    """Somebody doubts a whole day and asks again; Meta gives no answer that time. The old figures do not
    stand meanwhile, and the next ordinary run asks without anybody naming the day once more."""
    _fill(pipeline, clock, since=MADE)
    _fill(pipeline, clock, Graph(WORLD, limited_on=(D1, "account")), since=D3, again=[(ACCOUNT_ID, D1)])
    assert _state(agent_client)[D1] == (0, "asked again, and not answered yet")
    later = Graph(WORLD)
    _fill(pipeline, clock, later, since=D3)
    assert {day for _, day in later.calls} == {D1.isoformat()} and _state(agent_client)[D1] == (1, "")
    # a day Meta no longer reports on cannot be answered, and is not made unknown for asking
    old = date(2020, 1, 1)
    _fill(pipeline, clock, Graph(WORLD), since=D3, again=[(ACCOUNT_ID, old)])
    assert old not in _state(agent_client)


def test_a_named_day_is_no_part_of_the_budget_for_last_reads(
    pipeline: dlt.Pipeline, clock: Clock, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Three whole days wait for their last read, and this run may take none of them: the one that was named
    is asked all the same."""
    _fill(pipeline, clock, since=MADE)
    monkeypatch.setattr(meta_decision, "RETRIES", 0)
    graph, end = Graph(WORLD), date(2026, 11, 30)
    _fill(pipeline, Clock(datetime(2026, 12, 1, 16, tzinfo=UTC)), graph, since=end, again=[(ACCOUNT_ID, D2)])
    waiting = {
        day.isoformat() for day in (D1, D2, D3)
    }  # the last day of November was never pulled, and comes too
    assert waiting & {day for _, day in graph.calls} == {D2.isoformat()}


def test_delivery_the_campaigns_report_showed_is_asked_for_by_the_first_backfill(
    pipeline: dlt.Pipeline, clock: Clock, agent_client: Client
) -> None:
    """No decision pull yet. The ordinary report shows 1 October, and Meta says the account is of the 2nd:
    the backfill that was asked from the 1st takes the 1st."""
    _daily(pipeline, clock, Graph(WORLD), decision=False)
    young = Graph(WORLD, facts={"created_time": "2026-10-02T09:00:00-0400"})
    _fill(pipeline, clock, young, since=D1)
    assert D1.isoformat() in {day for _, day in young.calls} and _state(agent_client)[D1] == (1, "")
