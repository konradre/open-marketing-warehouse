"""The Meta decision data on ClickHouse, continued: what an hourly run brings in, the days a backfill reads
again, the day an account was made, the history the check asks for, and totals that add up to the unit."""

from __future__ import annotations

from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Any

import dlt
import pytest
from clickhouse_connect.driver.client import Client

from omw.checks.results import Status
from omw.pacing import MetaPacer
from omw.pipelines import meta_ads as meta_ads_pipeline
from omw.pipelines import meta_decision, pending
from omw.pipelines.meta_ads import run
from tests.integration.test_meta_decision import (
    DATASET,
    DAYS,
    DOUBT,
    MADE,
    NOON,
    OTHER,
    RAW,
    Clock,
    _campaign_says,
    _check,
    _copies,
    _daily,
    _fill,
    _pipeline,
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


def _hourly(
    pipeline: dlt.Pipeline,
    clock: Clock,
    *graphs: Graph,
    event: str = EVENT,
    only: tuple[str, ...] | None = None,
) -> None:
    """``only``: the accounts that still have decision data configured; the run loads the reports of all."""
    pacer = MetaPacer(sleep=lambda _: None)
    run(
        pipeline,
        "today",
        [g.account_id for g in graphs],
        today=date(2026, 10, 4),
        pacer=pacer,
        accounts=connected(pacer, *graphs),
        entities=(),
        events={g.account_id: event for g in graphs if only is None or g.account_id in only},
        sleep=lambda _: None,
        now=clock,
    )


def _late(account_id: str = ACCOUNT_ID) -> Graph:
    """Yesterday has a conversion after all, with no impression, no spend and no click on a link."""
    return Graph([*WORLD, AdDay(D3, "c1", "s1", "a1", 0.0, 0, 0, clicked=1)], account_id=account_id)


def _open(pipeline: dlt.Pipeline, *accounts: str) -> list[tuple[str, str]]:
    return [(load.account_id, load.load_id) for load in meta_decision.open_loads(pipeline, accounts)]


def _read_with(admin: Client, day: date, account: str = ACCOUNT_ID) -> list[tuple[int, str]]:
    """The day as the view judges it under either way ClickHouse can fill a join that found no row."""
    asked = f"SELECT whole, reason FROM {DAYS} WHERE account_id = '{account}' AND date = '{day}'"
    return [_rows(admin, f"{asked} SETTINGS join_use_nulls = {n}")[0] for n in (0, 1)]


def test_no_empty_answer_is_believed_while_a_load_of_the_report_began_and_did_not_end(
    pipeline: dlt.Pipeline, clock: Clock, admin_client: Client, agent_client: Client
) -> None:
    """Nothing but its own second word ends a load: no load that began later, and no clock. It speaks only
    against empty answers, from the first day of that load on, and not against a day somebody confirmed."""
    _daily(pipeline, clock, Graph(WORLD))
    events, ask = {ACCOUNT_ID: EVENT}, meta_decision.report_load
    phases = lambda: _rows(admin_client, f"SELECT phase, count() FROM {LOADS} GROUP BY phase ORDER BY phase")  # noqa: E731
    assert phases() == [("begun", 1), ("ended", 1)]  # the daily run's own
    assert _state(agent_client)[D3] == (1, "") and _open(pipeline, ACCOUNT_ID) == []
    after = ask(pipeline, events, "begun", D3 + timedelta(days=1), clock)
    assert _state(agent_client)[D3] == (1, "")  # a load reaches no day before its first
    open_ = ask(pipeline, events, "begun", D1, clock)
    state = _state(agent_client)
    assert state[D3] == (0, LOADING) and state[D1] == state[D2] == (
        1,
        "",
    )  # days that delivered are no empty answers
    assert _read_with(admin_client, D3) == [(0, LOADING)] * 2
    assert _check(agent_client, admin_client).status is Status.FAIL
    ask(pipeline, events, "ended", D3, clock, {ACCOUNT_ID: "no-such-load"})
    assert _state(agent_client)[D3] == (0, LOADING)  # an end that names no load that began ends none
    # A load that began later, and ended, says nothing of this one: it may still be running somewhere.
    later = ask(pipeline, events, "begun", D1, clock)
    ask(pipeline, events, "ended", D1, clock, later)
    ask(pipeline, events, "ended", D3 + timedelta(days=1), clock, after)
    assert _state(agent_client)[D3] == (0, LOADING)
    assert _open(pipeline, ACCOUNT_ID, OTHER) == [(ACCOUNT_ID, open_[ACCOUNT_ID])]
    ask(pipeline, events, "ended", D1, clock, open_)
    assert _state(agent_client)[D3] == (1, "")
    assert _check(agent_client, admin_client).status is not Status.FAIL
    # Nor does the clock: one that begins, by a clock that was set back, before every load that has ended.
    back = ask(pipeline, events, "begun", D1, Clock(NOON - timedelta(days=1)))
    assert _state(agent_client)[D3] == (0, LOADING)
    ask(pipeline, events, "ended", D1, clock, back)
    assert _read_with(admin_client, D3) == [(1, "")] * 2
    # and somebody who looked at the day and found it empty is believed through a load
    _campaign_says(admin_client, D3)
    _fill(pipeline, clock, Graph(WORLD), since=D3, accept_empty=[(ACCOUNT_ID, D3)])
    ask(pipeline, events, "begun", D1, clock)
    assert _state(agent_client)[D3] == (1, "")


def test_the_first_load_of_an_account_holds_like_any_other_and_its_words_must_arrive(
    pipeline: dlt.Pipeline,
    clock: Clock,
    admin_client: Client,
    agent_client: Client,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """No load of the account has ever ended, and before this one there was no word of any: one that began is
    open all the same. And a word that the load carried nowhere is an error, before anything is replaced on
    the strength of it; the word that a load has ended is not there because the word that it began is."""
    _fill(pipeline, clock, since=D1)  # decision data only: no report was ever loaded
    assert _read_with(admin_client, D3) == [(1, "")] * 2
    events = {ACCOUNT_ID: EVENT}
    begun = meta_decision.report_load(pipeline, events, "begun", D1, clock)
    assert _read_with(admin_client, D3) == [(0, LOADING)] * 2
    monkeypatch.setattr(type(pipeline), "run", _reads_and_stores_nothing)
    with pytest.raises(RuntimeError, match="a load has begun is not stored"):
        meta_decision.report_load(pipeline, events, "begun", D1, clock)
    with pytest.raises(RuntimeError, match="a load has ended is not stored"):
        meta_decision.report_load(pipeline, events, "ended", D1, clock, begun)
    monkeypatch.undo()
    for nameless in (None, {}, {OTHER: begun[ACCOUNT_ID]}):  # an end names the beginning, for every account
        with pytest.raises(ValueError, match="names the load that began"):
            meta_decision.report_load(pipeline, events, "ended", D1, clock, nameless)
    assert _state(agent_client)[D3] == (0, LOADING) and _open(pipeline, ACCOUNT_ID) == [
        (ACCOUNT_ID, begun[ACCOUNT_ID])
    ]


def _dies_at_the_second_look(monkeypatch: pytest.MonkeyPatch) -> None:
    looks, real = [], meta_decision.witness_activity

    def dies_at_the_second(*args: object) -> int:
        looks.append(1)
        if len(looks) == 2:
            raise KeyboardInterrupt  # the process is gone: nothing after the load runs
        return real(*args)  # type: ignore[arg-type]

    monkeypatch.setattr("omw.pipelines.meta_ads.witness_activity", dies_at_the_second)


def test_a_run_that_dies_after_its_load_leaves_no_zero_standing(
    pipeline: dlt.Pipeline, clock: Clock, agent_client: Client, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The hourly run loads a conversion for yesterday, which is whole and zero, and is gone before it has
    looked at what it loaded. Nobody may read the zero meanwhile, in either account of the run; the next run
    of the folder looks first, ends what the dead one began, and then the conversion itself stands against
    the day."""
    _daily(pipeline, clock, Graph(WORLD), Graph(WORLD, account_id=OTHER))
    _dies_at_the_second_look(monkeypatch)
    with pytest.raises(KeyboardInterrupt):
        _hourly(pipeline, clock, _late(), _late(OTHER))
    assert sorted(account for account, _ in _open(pipeline, ACCOUNT_ID, OTHER)) == [ACCOUNT_ID, OTHER]
    for account in (ACCOUNT_ID, OTHER):
        assert _state(agent_client, account)[D3] == (0, LOADING)
    monkeypatch.undo()
    _hourly(pipeline, clock, _late(), _late(OTHER))
    assert _open(pipeline, ACCOUNT_ID, OTHER) == []
    for account in (ACCOUNT_ID, OTHER):
        assert _state(agent_client, account)[D3] == (0, DOUBT)


def test_what_a_dead_load_brought_in_is_looked_for_under_the_event_it_counted(
    pipeline: dlt.Pipeline, clock: Clock, agent_client: Client, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The load that died counted purchases and brought one in. The next run counts another event, and Meta
    shows nothing of the purchase any more: the purchase is put on record before the report is replaced, and
    the load is ended only then."""
    _daily(pipeline, clock, Graph(WORLD))
    _dies_at_the_second_look(monkeypatch)
    with pytest.raises(KeyboardInterrupt):
        _hourly(pipeline, clock, _late())
    monkeypatch.undo()
    _hourly(pipeline, clock, Graph(WORLD), event="lead")
    assert _open(pipeline, ACCOUNT_ID) == [] and _state(agent_client)[D3] == (0, DOUBT)


@pytest.mark.parametrize("still", [(OTHER,), ()], ids=["one-account-left-the-setting", "both-left-it"])
def test_a_dead_load_of_an_account_that_left_the_setting_is_looked_at_before_its_report_is_replaced(
    pipeline: dlt.Pipeline,
    clock: Clock,
    agent_client: Client,
    monkeypatch: pytest.MonkeyPatch,
    still: tuple[str, ...],
) -> None:
    """The load of two accounts died after it brought a conversion in. The next run still loads both reports
    and has decision data configured for one of them only: the other's dead load is found all the same, its
    report is looked at for the conversion it counted, and only then replaced."""
    _daily(pipeline, clock, Graph(WORLD), Graph(WORLD, account_id=OTHER))
    _dies_at_the_second_look(monkeypatch)
    with pytest.raises(KeyboardInterrupt):
        _hourly(pipeline, clock, _late(), _late(OTHER))
    monkeypatch.undo()
    _hourly(pipeline, clock, Graph(WORLD), Graph(WORLD, account_id=OTHER), only=still)
    assert _open(pipeline, ACCOUNT_ID, OTHER) == []
    assert _state(agent_client)[D3] == (0, DOUBT) == _state(agent_client, OTHER)[D3]


def _names(folder: dlt.Pipeline) -> Path:
    return Path(folder.working_dir).parent / f".{folder.pipeline_name}.writer"


def test_one_warehouse_takes_the_meta_reports_from_one_working_folder(
    pipeline: dlt.Pipeline, clock: Clock, admin_client: Client, agent_client: Client, tmp_path: Path
) -> None:
    """A second folder is refused outright, whatever account it would load and whether or not the first one
    is at work: it writes no word and replaces nothing. And a word of another folder ends no load."""
    _daily(pipeline, clock, Graph(WORLD))
    events, elsewhere = {ACCOUNT_ID: EVENT}, _pipeline(tmp_path / "elsewhere")
    report = f"SELECT count(), max(_dlt_load_id) FROM raw.{DATASET}___insights_campaigns"
    words = f"SELECT count() FROM {LOADS}"
    before = _rows(admin_client, report), _rows(admin_client, words)
    with pytest.raises(meta_decision.LoadUnderWayError, match=pending.writer(pipeline)):
        _hourly(elsewhere, clock, _late())
    with pytest.raises(meta_decision.LoadUnderWayError):
        _hourly(elsewhere, clock, Graph(WORLD, account_id=OTHER))  # another account is no other warehouse
    assert (_rows(admin_client, report), _rows(admin_client, words)) == before
    mine = meta_decision.report_load(pipeline, events, "begun", D1, clock)
    with pytest.raises(meta_decision.LoadUnderWayError):
        _hourly(elsewhere, clock, _late())  # nor does it end what the first one has open
    assert _open(pipeline, ACCOUNT_ID) == [(ACCOUNT_ID, mine[ACCOUNT_ID])]
    meta_decision.report_load(elsewhere, events, "ended", D1, clock, mine)  # its id, and not its folder
    assert _state(agent_client)[D3] == (0, LOADING)
    assert _open(pipeline, ACCOUNT_ID) == [(ACCOUNT_ID, mine[ACCOUNT_ID])]


def test_the_report_is_looked_at_once_more_after_the_load_was_said_to_begin(
    pipeline: dlt.Pipeline,
    clock: Clock,
    admin_client: Client,
    agent_client: Client,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Something brings a conversion into the report after this run's first look and before its word that the
    load begins. The run looks again after that word, when nothing but itself changes the report any more:
    the conversion is on record before the load replaces it with an answer that shows none."""
    _daily(pipeline, clock, Graph(WORLD))
    real = meta_decision.report_load

    def late_arrival(folder: dlt.Pipeline, events: Any, phase: str, *rest: Any) -> dict[str, str]:
        if phase == "begun":
            _campaign_says(admin_client, D3)
        return real(folder, events, phase, *rest)

    load = meta_ads_pipeline.run_then_log

    def replaces(*asked: Any, **how: Any) -> Any:
        gone = f"ALTER TABLE raw.{DATASET}___insights_campaigns DELETE WHERE date = '{D3}'"
        admin_client.command(f"{gone} SETTINGS mutations_sync = 1")  # Meta's answer of now shows none
        return load(*asked, **how)

    monkeypatch.setattr(meta_decision, "report_load", late_arrival)
    monkeypatch.setattr(meta_ads_pipeline, "run_then_log", replaces)
    _hourly(pipeline, clock, Graph(WORLD))
    assert _state(agent_client)[D3] == (0, DOUBT)


def test_two_folders_that_begin_in_one_moment_both_replace_nothing(
    pipeline: dlt.Pipeline,
    clock: Clock,
    admin_client: Client,
    agent_client: Client,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Neither saw a word of the other before its own. Whoever sees the other's after that takes its own
    back, and from then on each is refused for the other's words, until a person says which one goes on:
    that folder is given the other's name, finds what both left, and loads."""
    _fill(pipeline, clock, since=D1)  # decision data, and no load of the report on record yet
    events, elsewhere = {ACCOUNT_ID: EVENT}, _pipeline(tmp_path / "elsewhere")
    real, met = meta_decision.report_load, {}

    def at_once(folder: dlt.Pipeline, *asked: Any) -> dict[str, str]:
        if folder is elsewhere and asked[1] == "begun":
            met.update(real(pipeline, *asked))
        return real(folder, *asked)

    monkeypatch.setattr(meta_decision, "report_load", at_once)
    with pytest.raises(meta_decision.LoadUnderWayError, match=pending.writer(pipeline)):
        meta_decision.begin_load(elsewhere, events, D1, clock)
    monkeypatch.undo()
    assert _open(pipeline, ACCOUNT_ID) == [(ACCOUNT_ID, met[ACCOUNT_ID])]  # its own word it took back
    with pytest.raises(meta_decision.LoadUnderWayError, match=pending.writer(elsewhere)):
        _daily(pipeline, clock, _late())
    loaded = f"SELECT count() FROM system.tables WHERE name = '{DATASET}___insights_campaigns'"
    assert _rows(admin_client, loaded) == [(0,)]  # nothing was replaced, nor loaded
    with open(_names(pipeline), "a") as kept:
        kept.write(pending.writer(elsewhere) + "\n")
    _daily(pipeline, clock, _late())
    assert _open(pipeline, ACCOUNT_ID) == [] and _rows(admin_client, loaded) == [(1,)]


def test_a_folder_that_is_lost_is_followed_by_the_one_that_is_given_its_name(
    pipeline: dlt.Pipeline, clock: Clock, agent_client: Client, tmp_path: Path
) -> None:
    """The folder that loaded this warehouse is gone for good, with a load it began, and somebody knows it:
    its name, which the error says, is added to the file of the folder that goes on, and that folder's next
    run looks at what the lost one left, ends it under the lost one's name, and loads."""
    lost = _pipeline(tmp_path / "lost")
    _daily(lost, clock, Graph(WORLD))
    meta_decision.begin_load(lost, {ACCOUNT_ID: EVENT}, D1, clock)
    with pytest.raises(meta_decision.LoadUnderWayError, match=pending.writer(lost)):
        _hourly(pipeline, clock, _late())
    assert pending.writer(pipeline) != pending.writer(lost)
    with open(_names(pipeline), "a") as kept:
        kept.write(pending.writer(lost) + "\n")
    _hourly(pipeline, clock, _late())
    assert _open(pipeline, ACCOUNT_ID) == [] and _state(agent_client)[D3] == (0, DOUBT)
    with pytest.raises(meta_decision.LoadUnderWayError, match=pending.writer(pipeline)):
        _hourly(lost, clock, _late())  # and should it come back after all, it is the one that is refused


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


def test_a_day_somebody_found_empty_is_no_part_of_any_budget_of_the_run(
    pipeline: dlt.Pipeline, clock: Clock, admin_client: Client, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Two whole days wait for their last read and one, older than the window, has an empty answer in
    dispute. This run may take none of the three: the one that was named is asked all the same."""
    _fill(pipeline, clock, since=MADE)
    admin_client.command(
        f"INSERT INTO {RAW} SELECT * REPLACE ('seen' AS pull_id, true AS delivery_seen, true AS witness) "
        f"FROM {RAW} WHERE date = '{D3}'"
    )
    monkeypatch.setattr(meta_decision, "RETRIES", 0)
    at = Clock(datetime(2026, 12, 1, 16, tzinfo=UTC))
    waiting = {day.isoformat() for day in (D1, D2, D3)}  # the last day of November comes too

    def asked(named: list[tuple[str, date]]) -> set[str]:
        graph, pacer = Graph(WORLD), MetaPacer(sleep=lambda _: None)
        meta_decision.pull_decision(
            pipeline,
            {ACCOUNT_ID: EVENT},
            pacer,
            days=1,
            accept_empty=named,
            accounts=connected(pacer, graph),
            sleep=lambda _: None,
            now=at,
        )
        return waiting & {day for _, day in graph.calls}

    assert asked([]) == set()
    assert asked([(ACCOUNT_ID, D3)]) == {D3.isoformat()}


def test_delivery_the_campaigns_report_showed_is_asked_for_by_the_first_backfill(
    pipeline: dlt.Pipeline, clock: Clock, agent_client: Client
) -> None:
    """No decision pull yet. The ordinary report shows 1 October, and Meta says the account is of the 2nd:
    the backfill that was asked from the 1st takes the 1st."""
    _daily(pipeline, clock, Graph(WORLD), decision=False)
    young = Graph(WORLD, facts={"created_time": "2026-10-02T09:00:00-0400"})
    _fill(pipeline, clock, young, since=D1)
    assert D1.isoformat() in {day for _, day in young.calls} and _state(agent_client)[D1] == (1, "")
