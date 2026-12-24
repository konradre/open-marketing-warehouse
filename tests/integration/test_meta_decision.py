"""The Meta decision data on ClickHouse: planted numbers come back exactly, and a day that is not whole never
reads as zero. Loaded as `pipeline`, read as `agent`."""

from __future__ import annotations

from collections.abc import Iterator, Sequence
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import dlt
import pytest
from clickhouse_connect.driver.client import Client

from omw import decision_data
from omw.checks.decision import checked_events, decision_checks
from omw.checks.results import CheckResult, Status
from omw.checks.runner import existing_objects, run_checks
from omw.decision_data import (
    ChangedWhileReadError,
    DecisionData,
    Measured,
    read_decision_data,
    read_pulls,
    verify_parts,
)
from omw.pacing import Decision, MetaPacer, PacerStop, StopReason
from omw.pipelines import meta_decision
from omw.pipelines.meta_ads import RunResult, backfill_decision, run
from omw.pipelines.meta_decision import DecisionResult, Task
from tests.integration.test_meta_ads_load import DATASET, _destination, _drop_everything
from tests.unit.meta_ads.decision_world import (
    ACCOUNT_ID,
    D1,
    D2,
    D3,
    EVENT,
    WORLD,
    AdDay,
    Graph,
    connected,
)

pytestmark = pytest.mark.integration

NOON = datetime(2026, 10, 4, 16, tzinfo=UTC)
DAYS = f"marts.{DATASET}_decision_days"
ADS = f"marts.{DATASET}_decision_ads"
CAMPAIGNS = f"marts.{DATASET}_decision_campaigns"
RAW = f"raw.{DATASET}___decision_days"
OTHER = "300000000000002"
MADE = date(2026, 9, 28)
"""The day the test account says it was made. A check that is to pass needs its days from there on."""


@pytest.fixture
def pipeline(admin_client: Client, tmp_path: Path) -> Iterator[dlt.Pipeline]:
    _drop_everything(admin_client)
    yield _pipeline(tmp_path)
    _drop_everything(admin_client)


def _pipeline(directory: Path) -> dlt.Pipeline:
    return dlt.pipeline(
        pipeline_name="meta_decision_it",
        destination=_destination(),
        dataset_name=DATASET,
        pipelines_dir=str(directory),
    )


class Clock:
    """Every pull a minute after the one before it: the newest pull of a day is the one that counts."""

    def __init__(self, start: datetime = NOON) -> None:
        self.at = start

    def __call__(self) -> datetime:
        self.at += timedelta(minutes=1)
        return self.at


@pytest.fixture
def clock() -> Clock:
    return Clock()


def _fill(
    pipeline: dlt.Pipeline,
    clock: Clock,
    *graphs: Graph,
    since: date = D1,
    event: str = EVENT,
    **kwargs: Any,
) -> DecisionResult:
    graphs = graphs or (Graph(WORLD),)
    pacer = MetaPacer(sleep=lambda _: None)
    return backfill_decision(
        pipeline,
        {g.account_id: event for g in graphs},
        since,
        pacer=pacer,
        accounts=connected(pacer, *graphs),
        sleep=lambda _: None,
        now=clock,
        **kwargs,
    )


def _stopped() -> MetaPacer:
    """A pacer whose limit is used up: nothing may be asked of Meta any more."""
    pacer = MetaPacer(sleep=lambda _: None)
    with pytest.raises(PacerStop):
        pacer.apply(Decision(96.0, "x", 0.0, StopReason.UTILISATION, "simulated"))
    return pacer


def _daily(pipeline: dlt.Pipeline, clock: Clock, *graphs: Graph, decision: bool = True) -> RunResult:
    """The daily run as scheduled, without the reports that are not tested here. ``decision``: with the
    decision data; without, it loads the ordinary reports and nothing else, like a run before any event was
    configured."""
    pacer = MetaPacer(sleep=lambda _: None)
    return run(
        pipeline,
        "daily",
        [g.account_id for g in graphs],
        today=date(2026, 10, 4),
        pacer=pacer,
        accounts=connected(pacer, *graphs),
        entities=(),
        events={g.account_id: EVENT for g in graphs} if decision else None,
        sleep=lambda _: None,
        now=clock,
    )


def _rows(client: Client, sql: str) -> list[tuple[Any, ...]]:
    return [tuple(row) for row in client.query(sql).result_rows]


def _state(client: Client, account: str = ACCOUNT_ID) -> dict[date, tuple[int, str]]:
    rows = _rows(client, f"SELECT date, whole, reason FROM {DAYS} WHERE account_id = '{account}'")
    return {d: (whole, why) for d, whole, why in rows}


def _check(client: Client, admin: Client, now: datetime = NOON, event: str = EVENT) -> CheckResult:
    (found,) = decision_checks(client, now, {ACCOUNT_ID: event}, existing_objects(admin), 6.0)
    return found


def _read(client: Client, page: int = 5000, event: str = EVENT, account: str = ACCOUNT_ID) -> DecisionData:
    return read_decision_data(client, account, event, D1, D3, page)


def test_every_planted_number_comes_back(pipeline: dlt.Pipeline, clock: Clock, agent_client: Client) -> None:
    result = _fill(pipeline, clock)
    assert (result.whole, result.problems, result.ok) == (3, {}, True)
    assert _state(agent_client) == {D1: (1, ""), D2: (1, ""), D3: (1, "")}
    got = _rows(agent_client, f"SELECT ad_id, date, spend, impressions, link_clicks, conversions FROM {ADS}")
    want = [
        (r.ad, r.day, Decimal(str(r.spend)), r.impressions, r.inline_link_clicks, r.clicked + r.viewed)
        for r in WORLD
    ]
    assert sorted(got) == sorted(want)
    totals = _rows(
        agent_client,
        f"SELECT date, spend, conversions, event, account_created, campaign_rows, ad_rows, timezone "
        f"FROM {DAYS} ORDER BY date",
    )
    made, zone = date(2026, 9, 28), "America/New_York"
    assert totals == [
        (D1, Decimal("185.5"), 3, EVENT, made, 2, 4, zone),
        (D2, Decimal("200"), 1, EVENT, made, 1, 1, zone),
        (D3, Decimal("0"), 0, EVENT, made, 0, 0, zone),
    ]
    by_campaign = f"SELECT campaign_id, sum(spend) FROM {CAMPAIGNS} GROUP BY ALL ORDER BY ALL"
    assert _rows(agent_client, by_campaign) == [("c1", Decimal("375.5")), ("c2", Decimal("10"))]


def test_large_and_fine_amounts_survive_the_packing(
    pipeline: dlt.Pipeline, clock: Clock, agent_client: Client
) -> None:
    amount = "12345678901234.123456789"
    patch = {(grain, D2.isoformat()): {"spend": amount} for grain in ("account", "campaign", "ad")}
    _fill(pipeline, clock, Graph(WORLD, patch=patch))
    for view in (DAYS, ADS, CAMPAIGNS):
        assert _rows(agent_client, f"SELECT spend FROM {view} WHERE date = '{D2}'") == [(Decimal(amount),)]


def test_a_day_that_is_not_whole_keeps_no_number(
    pipeline: dlt.Pipeline, clock: Clock, agent_client: Client
) -> None:
    result = _fill(pipeline, clock, Graph(WORLD, lose=("a1",)))
    assert result.whole == 1 and set(result.problems) == {(ACCOUNT_ID, D1), (ACCOUNT_ID, D2)}
    state = _state(agent_client)
    assert state[D1] == state[D2] == (0, "the ads of campaign c1 do not add up to it")
    nothing = f"SELECT spend, impressions, link_clicks, conversions FROM {DAYS} WHERE NOT whole"
    assert _rows(agent_client, nothing) == [(0, 0, 0, 0)] * 2
    assert _rows(agent_client, f"SELECT count() FROM {ADS}") == [(0,)]


def test_a_failed_pull_takes_the_place_of_the_earlier_one(
    pipeline: dlt.Pipeline, clock: Clock, agent_client: Client
) -> None:
    """Meta corrected the day, and the pull that saw the correction broke off: the old zero is not true."""
    _fill(pipeline, clock)
    result = _daily(pipeline, clock, Graph(WORLD, failed_on=(D2, "ad")))
    assert result.decision is not None and result.decision.ok and result.ok
    state = _state(agent_client)
    assert state[D2][0] == 0 and "Job Failed" in state[D2][1] and state[D1] == state[D3] == (1, "")
    assert _rows(agent_client, f"SELECT count() FROM {ADS} WHERE date = '{D2}'") == [(0,)]
    assert _rows(agent_client, f"SELECT count() FROM {DAYS} WHERE date = '{D2}'") == [(1,)]
    assert _read(agent_client).unknown.keys() == {D2}


def test_a_rate_limit_keeps_what_it_did_not_contradict(
    pipeline: dlt.Pipeline, clock: Clock, admin_client: Client, agent_client: Client
) -> None:
    _fill(pipeline, clock)
    before = _rows(agent_client, f"SELECT date, pull_id FROM {DAYS} ORDER BY ALL")
    unread = _daily(pipeline, clock, Graph(WORLD, limited_on=(D3, "account"), facts={"created_time": None}))
    assert unread.ok and unread.stopped is not None
    after = dict(_rows(agent_client, f"SELECT date, pull_id FROM {DAYS} ORDER BY ALL"))
    assert after[D3] == dict(before)[D3]
    _daily(pipeline, clock, Graph(WORLD, limited_on=(D3, "ad")))
    assert "was stopped" in _state(agent_client)[D3][1]
    stops = "SELECT count() FROM ops.pacing_events WHERE source = 'meta_ads' AND event = 'stopped'"
    assert _rows(admin_client, stops)[0][0] >= 2


def test_a_backfill_leaves_its_stop_in_ops(
    pipeline: dlt.Pipeline, clock: Clock, admin_client: Client
) -> None:
    logged = "SELECT count() FROM ops.pacing_events WHERE mode = 'decision' AND event = 'stopped'"
    _fill(pipeline, clock)
    before = _rows(admin_client, logged)[0][0]
    stopped = _fill(pipeline, clock, Graph(WORLD, limited_on=(D3, "account")), event="lead")
    assert stopped.stopped is not None and stopped.whole == 0
    assert _rows(admin_client, logged)[0][0] == before + 1


DOUBT = "Meta answers that nothing was delivered, and delivery has been seen"


def test_silence_does_not_erase_a_day_that_delivered(
    pipeline: dlt.Pipeline, clock: Clock, agent_client: Client
) -> None:
    _fill(pipeline, clock)
    for _ in range(2):
        result = _daily(pipeline, clock, Graph(WORLD, silent=[D1, D2, D3])).decision
        assert result is not None and set(result.problems.values()) == {DOUBT}
        state = _state(agent_client)
        assert state[D1] == state[D2] == (0, DOUBT) and state[D3] == (1, "")
    _daily(pipeline, clock, Graph(WORLD))
    assert _state(agent_client)[D1] == (1, "")


def test_somebody_who_looked_settles_one_day_until_delivery_is_seen_again(
    pipeline: dlt.Pipeline, clock: Clock, agent_client: Client
) -> None:
    _fill(pipeline, clock)
    _daily(pipeline, clock, Graph(WORLD, silent=[D1, D2]))
    silent = Graph(WORLD, silent=[D1, D2])
    _fill(pipeline, clock, silent, accept_empty=[(ACCOUNT_ID, D1)])
    assert _state(agent_client)[D1] == (1, "") and _state(agent_client)[D2] == (0, DOUBT)
    _daily(pipeline, clock, Graph(WORLD, silent=[D1, D2], failed_on=(D1, "account")))
    assert "Job Failed" in _state(agent_client)[D1][1]
    _daily(pipeline, clock, Graph(WORLD, silent=[D1, D2]))
    assert _state(agent_client)[D1] == (1, "") and _state(agent_client)[D2] == (0, DOUBT)
    _daily(pipeline, clock, Graph(WORLD))
    _daily(pipeline, clock, Graph(WORLD, silent=[D1]))
    assert _state(agent_client)[D1][0] == 0


def test_a_confirmation_that_was_stopped_half_way_is_given_again_as_it_was(
    pipeline: dlt.Pipeline, clock: Clock, agent_client: Client
) -> None:
    """Two days were named and the run ended after the first. The same command once more: what it confirmed
    is done and is passed over, the other day is asked."""
    _fill(pipeline, clock)
    _daily(pipeline, clock, Graph(WORLD, silent=[D1, D2]))
    _fill(pipeline, clock, Graph(WORLD, silent=[D1, D2]), accept_empty=[(ACCOUNT_ID, D1)])
    again = Graph(WORLD, silent=[D1, D2])
    _fill(pipeline, clock, again, accept_empty=[(ACCOUNT_ID, D1), (ACCOUNT_ID, D2)])
    assert {day for _, day in again.calls} == {D2.isoformat()}
    assert _state(agent_client)[D1] == _state(agent_client)[D2] == (1, "")


def test_who_looked_is_asked_again_when_meta_shows_something_after_all(
    pipeline: dlt.Pipeline,
    clock: Clock,
    admin_client: Client,
    agent_client: Client,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The confirmation is a pull of its own: it counts when that pull is empty too, and not against another
    one that was still being read when it began."""
    _fill(pipeline, clock)
    idle = Graph(WORLD)
    with pytest.raises(ValueError, match=f"{ACCOUNT_ID}:{D1}"):  # whole already: never pulled again by hand
        _fill(pipeline, clock, idle, accept_empty=[(ACCOUNT_ID, D1)])
    assert idle.calls == []
    assert _rows(agent_client, f"SELECT whole, spend FROM {DAYS} WHERE date = '{D1}'") == [
        (1, Decimal("185.5"))
    ]
    _daily(pipeline, clock, Graph(WORLD, silent=[D1]))
    assert _state(agent_client)[D1] == (0, DOUBT)
    years_on, idle = Clock(datetime(2030, 6, 1, 16, tzinfo=UTC)), Graph(WORLD, silent=[D1])
    with pytest.raises(ValueError, match=f"{ACCOUNT_ID}:{D1}"):  # Meta has no report of the day any more
        _fill(pipeline, years_on, idle, since=date(2030, 5, 30), accept_empty=[(ACCOUNT_ID, D1)])
    with pytest.raises(
        ValueError, match=f"{ACCOUNT_ID}:{D1}"
    ):  # nor is a day named that is not over by the clock
        _fill(pipeline, Clock(datetime(2026, 10, 1, 16, tzinfo=UTC)), idle, accept_empty=[(ACCOUNT_ID, D1)])
    nowhere = Graph(WORLD, account_id=OTHER, facts={"timezone_name": None})
    with pytest.raises(
        ValueError, match=f"{OTHER}:{D2}"
    ):  # nor while an account that is named cannot be read
        _fill(pipeline, clock, idle, nowhere, accept_empty=[(ACCOUNT_ID, D1), (OTHER, D2)])
    assert idle.calls == [] and nowhere.calls == []
    # A pull of the day arrives between the naming and the asking: what was looked at is gone.
    real = meta_decision.within_budget

    def meanwhile(*planned: Any, **how: Any) -> Any:
        newer = "'newer' AS pull_id, pulled_at + 3600 AS pulled_at, finished_at + 3600 AS finished_at"
        admin_client.command(
            f"INSERT INTO {RAW} SELECT * REPLACE ({newer}) FROM {RAW} "
            f"WHERE date = '{D1}' AND NOT ifNull(witness, false) ORDER BY pulled_at DESC LIMIT 1"
        )
        return real(*planned, **how)

    monkeypatch.setattr(meta_decision, "within_budget", meanwhile)
    overtaken = _fill(pipeline, clock, idle, accept_empty=[(ACCOUNT_ID, D1)])
    monkeypatch.undo()
    assert idle.calls == [] and "arrived after it was named" in overtaken.problems[(ACCOUNT_ID, D1)]
    assert _state(agent_client)[D1] == (0, DOUBT)
    pull, how = meta_decision.pull_day, []
    monkeypatch.setattr(meta_decision, "pull_day", lambda *asked: how.append(asked[6:]) or pull(*asked))
    before = clock.at
    _fill(pipeline, clock, Graph(WORLD, silent=[D1]), accept_empty=[(ACCOUNT_ID, D1)])
    monkeypatch.undo()
    assert _state(agent_client)[D1] == (1, "")
    # The confirming pull is handed the moment that was taken before the day was looked at once more.
    (confirming,) = [given for given in how if given]
    assert confirming[0] is True and before < confirming[1] <= clock.at
    stored = _rows(admin_client, f"SELECT pulled_at FROM {RAW} WHERE confirmed_empty AND date = '{D1}'")
    assert [at.replace(tzinfo=UTC) for (at,) in stored] == [confirming[1]]
    began = f"(SELECT max(pulled_at) FROM {RAW} WHERE confirmed_empty)"
    _copies(
        admin_client,
        f"REPLACE ('slow' AS pull_id, {began} - 3600 AS pulled_at, {began} AS finished_at, "
        "true AS delivery_seen, false AS confirmed_empty)",
    )
    assert _state(agent_client)[D1] == (0, DOUBT)


def test_a_slower_run_that_saw_nothing_does_not_hide_what_another_saw(
    pipeline: dlt.Pipeline, clock: Clock, agent_client: Client
) -> None:
    """Both began when nothing was known of the days. The one that began later got three empty answers."""
    _fill(pipeline, Clock(NOON + timedelta(minutes=30)), Graph(WORLD, silent=[D1, D2]))
    assert _state(agent_client)[D1] == (1, "")
    _fill(pipeline, Clock(NOON), since=D1, event="lead")  # the earlier one, loaded last
    assert _state(agent_client)[D1] == (0, DOUBT)


def test_the_campaigns_report_alone_is_enough_to_doubt_a_zero(
    pipeline: dlt.Pipeline, clock: Clock, admin_client: Client, agent_client: Client
) -> None:
    """The first pull ever: only the ordinary report of the same run says that the day delivered."""

    class Forgetful(Graph):
        def _start(self, params: dict[str, Any]) -> Any:
            decision = "inline_link_clicks" in params["fields"]
            self.silent = [D1] if decision else ()
            return super()._start(params)

    _daily(pipeline, clock, Forgetful(WORLD))
    assert _rows(admin_client, f"SELECT count() FROM raw.{DATASET}___insights_campaigns")[0][0] == 3
    assert "delivery has been seen" in _state(agent_client)[D1][1]  # by the witness of that report
    assert _state(agent_client)[D2] == (1, "")
    for _ in range(2):  # that report forgets it too
        _daily(pipeline, clock, Graph(WORLD, silent=[D1]))
        assert _state(agent_client)[D1][0] == 0
    _fill(pipeline, clock, Graph(WORLD, silent=[D1]), accept_empty=[(ACCOUNT_ID, D1)])
    _daily(pipeline, clock, Forgetful(WORLD))  # somebody looked, whatever that report still says
    assert _state(agent_client)[D1] == (1, "")
    # A witness that is written down after that is still no pull that saw delivery.
    late = "REPLACE ('late' AS pull_id, pulled_at + 864000 AS pulled_at, finished_at + 864000 AS finished_at)"
    admin_client.command(
        f"INSERT INTO {RAW} SELECT * {late} FROM {RAW} WHERE witness AND date = '{D1}' LIMIT 1"
    )
    assert _rows(admin_client, f"SELECT count() FROM {RAW} WHERE pull_id = 'late'") == [(1,)]
    assert _state(agent_client)[D1] == (1, "")


def test_what_the_reports_showed_before_the_run_replaced_them_counts(
    pipeline: dlt.Pipeline, clock: Clock, admin_client: Client, agent_client: Client
) -> None:
    """An hourly run saw a conversion on a day without an impression. The daily one no longer gets it."""
    _daily(pipeline, clock, Graph(WORLD))
    actions = f'[{{"action_type":"{EVENT}","value":"1"}}]'
    admin_client.command(
        f"INSERT INTO raw.{DATASET}___insights_campaigns SELECT * REPLACE ('{D3}' AS date, 0 AS impressions, "
        f"0 AS spend, '{actions}' AS actions) FROM raw.{DATASET}___insights_campaigns "
        f"WHERE date = '{D2}' LIMIT 1"
    )
    assert _state(agent_client)[D3] == (1, "")
    _daily(pipeline, clock, Graph([*WORLD, AdDay(D3, "c9", "s9", "a9", 1.0, 1, 0)], silent=[D3]))
    assert "delivery has been seen" in _state(agent_client)[D3][1]  # the witness was stored before the load


def _campaign_says(admin: Client, day: date, action: str = EVENT, value: str = "1") -> None:
    """The ordinary report of the campaigns shows one action on ``day``, and no impression."""
    actions = f'[{{"action_type":"{action}","value":"{value}","action_target_id":"700000000000001"}}]'
    admin.command(
        f"INSERT INTO raw.{DATASET}___insights_campaigns SELECT * REPLACE ('{day}' AS date, "
        f"0 AS impressions, 0 AS spend, '{actions}' AS actions) FROM raw.{DATASET}___insights_campaigns "
        f"WHERE date = '{D2}' LIMIT 1"
    )


def test_an_event_that_is_named_and_counts_nothing_is_no_word_of_delivery(
    pipeline: dlt.Pipeline, clock: Clock, admin_client: Client, agent_client: Client
) -> None:
    """A row of the event with a count of zero, and the id of what it was aimed at, which is a number too."""
    _daily(pipeline, clock, Graph(WORLD))
    for value, found in (("0", 0), ("1", 1)):
        _campaign_says(admin_client, D3, EVENT, value)
        assert meta_decision.witness_activity(pipeline, {ACCOUNT_ID: EVENT}, clock) == found
    assert "delivery has been seen" in _state(agent_client)[D3][1]


def test_a_zero_that_was_stored_long_ago_is_doubted_as_soon_as_the_campaigns_show_the_day(
    pipeline: dlt.Pipeline, clock: Clock, admin_client: Client, agent_client: Client
) -> None:
    """The day is outside every window, its pull is the last word, and no pull
    of it comes: the word of the campaigns report is stored before anything else, and the view doubts the
    zero."""
    _daily(pipeline, clock, Graph(WORLD))
    old = D1 - timedelta(days=3)
    _fill(pipeline, clock, Graph(WORLD), since=old)
    assert _state(agent_client)[old] == (1, "")
    _campaign_says(admin_client, old, "page_engagement")
    assert (
        meta_decision.witness_activity(pipeline, {ACCOUNT_ID: EVENT}, clock) == 0
    )  # nothing that is counted
    _campaign_says(admin_client, old)
    stopped = _stopped()
    result = meta_decision.pull_decision(pipeline, {ACCOUNT_ID: EVENT}, stopped, days=1, now=clock)
    assert result.stopped is not None and _state(agent_client)[old] == (0, DOUBT)
    assert meta_decision.witness_activity(pipeline, {ACCOUNT_ID: EVENT}, clock) == 0  # once is enough
    seen = f"SELECT count(), max(pulls) FROM {RAW} AS r JOIN {DAYS} AS v USING (account_id, date)"
    witnesses = _rows(admin_client, f"{seen} WHERE r.witness AND r.date = '{old}'")
    assert witnesses == [(1, 2)]
    # an account job that fails leaves the doubt where it is, and three empty answers do not lift it
    _fill(pipeline, clock, Graph(WORLD, failed_on=(old, "account")), since=old)
    assert "Job Failed" in _state(agent_client)[old][1]
    _fill(pipeline, clock, Graph(WORLD), since=old)
    assert _state(agent_client)[old] == (0, DOUBT)
    _fill(pipeline, clock, Graph(WORLD), since=old, accept_empty=[(ACCOUNT_ID, old)])
    assert _state(agent_client)[old] == (1, "")  # until somebody has looked
    # a day nothing speaks against is not confirmed in advance: nobody pulls it again by hand
    older, idle = old - timedelta(days=2), Graph(WORLD)
    with pytest.raises(ValueError, match=f"{ACCOUNT_ID}:{older}"):
        _fill(pipeline, clock, idle, since=older, accept_empty=[(ACCOUNT_ID, older)])
    assert idle.calls == []


def test_a_day_only_a_witness_knows_was_never_pulled(
    pipeline: dlt.Pipeline, clock: Clock, admin_client: Client, agent_client: Client
) -> None:
    _daily(pipeline, clock, Graph(WORLD))
    never = D1 - timedelta(days=200)
    _campaign_says(admin_client, never)
    assert meta_decision.witness_activity(pipeline, {ACCOUNT_ID: EVENT}, clock) == 1
    assert never not in _state(agent_client) and never not in _read(agent_client).pulls


def test_somebody_cannot_confirm_a_day_whose_answer_shows_delivery_below_the_total(
    pipeline: dlt.Pipeline, clock: Clock, admin_client: Client, agent_client: Client
) -> None:
    """Forty cents under an account total of nothing: the day does not add up, and nobody can confirm it."""
    cents = [*WORLD, AdDay(D3 + timedelta(days=1), "c9", "s9", "a9", 0.4, 1, 0)]
    day = D3 + timedelta(days=1)
    nothing = {"spend": "0", "impressions": "0", "inline_link_clicks": None, "actions": None}
    odd = Graph(cents, patch={("account", day.isoformat()): nothing})
    late = Clock(NOON + timedelta(days=1))
    _fill(pipeline, late, Graph(WORLD))
    assert _state(agent_client)[day] == (1, "")
    admin_client.command(  # delivery on that day is on record, and its empty answer is in dispute
        f"INSERT INTO {RAW} SELECT * REPLACE ('seen' AS pull_id, true AS delivery_seen, true AS witness) "
        f"FROM {RAW} WHERE date = '{day}'"
    )
    _fill(pipeline, late, odd, accept_empty=[(ACCOUNT_ID, day)])
    whole, reason = _state(agent_client)[day]
    assert not whole and "campaigns do not add up to the account" in reason
    assert _rows(agent_client, f"SELECT count() FROM {DAYS} WHERE date = '{day}' AND whole") == [(0,)]


def test_the_day_an_account_was_made_is_known_to_every_range_and_parts_are_verified_as_one(
    pipeline: dlt.Pipeline, clock: Clock, admin_client: Client, agent_client: Client
) -> None:
    """The day of creation and the parts of a long read."""
    _fill(pipeline, clock)
    forget = (
        "REPLACE (pull_id || 'x' AS pull_id, pulled_at + 60 AS pulled_at, '1970-01-01' AS account_created)"
    )
    admin_client.command(f"INSERT INTO {RAW} SELECT * {forget} FROM {RAW} WHERE date IN ('{D1}', '{D2}')")
    one = read_decision_data(agent_client, ACCOUNT_ID, EVENT, D1, D1)
    assert one.account_created == date(2026, 9, 28)  # only the pull of the third day still says so
    rest = read_decision_data(agent_client, ACCOUNT_ID, EVENT, D2, D3)
    verify_parts(agent_client, [one, rest])
    assert one.final == set() and (one.since, one.until) == (D1, D1)
    with pytest.raises(ValueError, match="one account and event"):
        verify_parts(agent_client, [one, DecisionData(ACCOUNT_ID, EVENT)])
    euro = "REPLACE ('eur' AS pull_id, pulled_at + 3600 AS pulled_at, 'EUR' AS currency)"
    admin_client.command(f"INSERT INTO {RAW} SELECT * {euro} FROM {RAW} WHERE date = '{D3}' LIMIT 1")
    with pytest.raises(ChangedWhileReadError, match="a pull arrived"):
        verify_parts(agent_client, [one, rest])
    # The newest pull of the account says euros. The first day's own pull is the one it was read from, and the
    # day is judged anew all the same: what is the account's changed under it.
    with pytest.raises(ChangedWhileReadError, match="judged anew"):
        verify_parts(agent_client, [one])
    odd = "the day was pulled under another currency or time zone than the account has now"
    assert _state(agent_client) == {D1: (0, odd), D2: (0, odd), D3: (1, "")}
    now = read_decision_data(agent_client, ACCOUNT_ID, EVENT, D1, D3)
    assert now.currency == "EUR" and set(now.days) == {D3} and set(now.unknown) == {D1, D2}
    assert _check(agent_client, admin_client).status is Status.FAIL
    # An ordinary backfill pulls the days that cannot be used; the day that is odd after that, the next one.
    later = Clock(NOON + timedelta(hours=2))
    assert _fill(pipeline, later, Graph(WORLD)).whole == 2
    assert _state(agent_client) == {D1: (1, ""), D2: (1, ""), D3: (0, odd)}
    assert _fill(pipeline, later, Graph(WORLD)).whole == 1
    assert read_decision_data(agent_client, ACCOUNT_ID, EVENT, D1, D3).currency == "USD"
    assert {whole for whole, _ in _state(agent_client).values()} == {1}


def test_a_day_that_expires_while_it_waits_is_not_asked_for(
    pipeline: dlt.Pipeline, monkeypatch: pytest.MonkeyPatch
) -> None:
    edge = meta_decision.reach(date(2026, 10, 3))
    monkeypatch.setattr(meta_decision, "tasks_of", lambda account, *_, **__: [Task(account, edge, None)])
    for passed, asked in ((timedelta(0), 1), (timedelta(days=1), 0)):
        times = iter([NOON])
        graph = Graph(WORLD)
        found = _fill(pipeline, lambda times=times, passed=passed: next(times, NOON + passed), graph)  # type: ignore[arg-type]
        assert found.whole == asked and bool(graph.calls) is bool(asked)


def test_a_backfill_pulls_only_what_is_not_whole(
    pipeline: dlt.Pipeline, clock: Clock, agent_client: Client
) -> None:
    _fill(pipeline, clock, Graph(WORLD, lose=("a2",)))
    again = Graph(WORLD)
    assert _fill(pipeline, clock, again).whole == 1 and {day for _, day in again.calls} == {D1.isoformat()}
    assert _state(agent_client)[D1] == (1, "")
    idle = Graph(WORLD)
    # A day of an account that is no part of the run is nobody's to confirm here: nothing is pulled.
    with pytest.raises(ValueError, match=f"{OTHER}:{D1}"):
        _fill(pipeline, clock, idle, accept_empty=[(OTHER, D1)])
    assert idle.calls == []


def test_a_day_that_always_fails_does_not_hold_up_the_rest(
    pipeline: dlt.Pipeline, clock: Clock, agent_client: Client, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Loads of one day, a quota of one day per run, and the newest day can never be read."""
    monkeypatch.setattr(meta_decision, "CHUNK_DAYS", 1)
    patch = {("account", D3.isoformat()): {"spend": "-"}}
    broken = [AdDay(D3, "c1", "s1", "a1", 1.0, 1, 0), *WORLD]
    for limited in (D2, D1):
        _fill(pipeline, clock, Graph(broken, patch=patch, limited_on=(limited, "account")))
    _fill(pipeline, clock, Graph(broken, patch=patch, limited_on=(D3, "account")))
    state = _state(agent_client)
    assert state[D1] == state[D2] == (1, "") and state[D3][0] == 0


def test_another_event_is_pulled_again_from_the_start(
    pipeline: dlt.Pipeline, clock: Clock, agent_client: Client
) -> None:
    _fill(pipeline, clock)
    assert _fill(pipeline, clock, event="lead").whole == 3
    assert _rows(agent_client, f"SELECT DISTINCT event, conversions FROM {DAYS}") == [("lead", 0)]


def test_an_account_that_never_delivered_is_whole_and_zero(
    pipeline: dlt.Pipeline, clock: Clock, agent_client: Client
) -> None:
    _fill(pipeline, clock, Graph(()))
    assert _rows(agent_client, f"SELECT count(), sum(whole), sum(spend) FROM {DAYS}") == [(3, 3, Decimal(0))]


def test_one_account_that_cannot_be_read_does_not_hold_up_the_other(
    pipeline: dlt.Pipeline, clock: Clock, agent_client: Client
) -> None:
    _fill(pipeline, clock, Graph(WORLD), Graph(WORLD, account_id=OTHER))
    refused = Graph(WORLD, refused_on=(D3, "account"))
    result = _daily(pipeline, clock, refused, Graph(WORLD, account_id=OTHER))
    assert result.decision is not None and set(result.decision.failed) == {ACCOUNT_ID} and not result.ok
    # D3 was read first by the backfill, so it is the first to be read again. No other day is tried then.
    assert not {D1.isoformat(), D2.isoformat()} & {day for grain, day in refused.calls if grain == "account"}
    assert _state(agent_client)[D3] == (0, "Meta refused with error 100 (HTTP 400)")
    assert _state(agent_client)[D1] == (1, "")
    assert set(_state(agent_client, OTHER).values()) == {(1, "")}
    nowhere = Graph(WORLD, facts={"timezone_name": None})
    lost = _fill(pipeline, clock, nowhere, Graph(WORLD, account_id=OTHER), event="lead")
    assert "timezone_name" in lost.failed[ACCOUNT_ID] and nowhere.calls == [] and lost.whole == 3


def test_a_day_changes_as_a_whole(pipeline: dlt.Pipeline, clock: Clock, agent_client: Client) -> None:
    _fill(pipeline, clock)
    before = _read(agent_client)
    _daily(pipeline, clock, Graph(WORLD[1:]))  # Meta took the first ad's day back
    after = _read(agent_client)
    assert before.pulls.keys() == after.pulls.keys() and not set(before.pulls.values()) & set(
        after.pulls.values()
    )
    assert before.days[D1].spend == Decimal("185.5") and after.days[D1].spend == Decimal("85.5")
    assert (D1, "a1") in before.ads and (D1, "a1") not in after.ads
    assert _read(agent_client, 1) == _read(agent_client, 2) == after  # whatever the page


def test_the_reader_gives_what_was_planted(
    pipeline: dlt.Pipeline, clock: Clock, agent_client: Client
) -> None:
    _fill(pipeline, clock, Graph(WORLD), Graph(WORLD[:1], account_id=OTHER))
    data = _read(agent_client)
    assert (data.currency, data.timezone) == ("USD", "America/New_York") and len(
        set(data.pulls.values())
    ) == 3
    assert data.account_created == date(2026, 9, 28) and set(data.days) == {D1, D2, D3} and data.unknown == {}
    assert data.ads[(D1, "a1")] == ("c1", "s1", Measured(Decimal("100"), 5000, 60, 3))
    assert data.campaigns[(D1, "c2")].spend == Decimal("10") and len(data.ads) == len(WORLD)
    assert data.row_counts == {
        day: (sum(d == day for d, _ in data.campaigns), sum(d == day for d, _ in data.ads))
        for day in data.days
    }
    assert len(_read(agent_client, account=OTHER).ads) == 1
    other = _read(agent_client, event="lead")
    assert other.days == other.ads == other.campaigns == {} and "counted for" in other.unknown[D1]


@pytest.mark.parametrize("arrives_after", [1, 2, 3])
def test_the_reader_refuses_a_read_a_new_pull_came_into(
    pipeline: dlt.Pipeline, clock: Clock, agent_client: Client, arrives_after: int
) -> None:
    """Also when the older pull had no ads at all, so no row of it is missing."""
    _fill(pipeline, clock, Graph(()))
    asked: list[str] = []

    class Interrupted:
        def query(self, sql: str, *args: Any, **kwargs: Any) -> Any:
            found = agent_client.query(sql, *args, **kwargs)
            asked.append(sql)
            if len(asked) == arrives_after:
                _daily(pipeline, clock, Graph(WORLD))
            return found

    with pytest.raises(ChangedWhileReadError):
        read_decision_data(Interrupted(), ACCOUNT_ID, EVENT, D1, D3)  # type: ignore[arg-type]


@pytest.mark.parametrize("cut", [CAMPAIGNS, ADS])
def test_the_reader_refuses_a_result_that_was_cut_short(
    pipeline: dlt.Pipeline, clock: Clock, agent_client: Client, cut: str
) -> None:
    """A result over the row limit of the profile ends without an error, and nothing else has changed."""
    _fill(pipeline, clock)

    class Short:
        def query(self, sql: str, *args: Any, **kwargs: Any) -> Any:
            found = agent_client.query(sql, *args, **kwargs)
            return SimpleNamespace(result_rows=found.result_rows[:-1] if cut in sql else found.result_rows)

    with pytest.raises(ChangedWhileReadError, match="has not all of its"):
        read_decision_data(Short(), ACCOUNT_ID, EVENT, D1, D3)  # type: ignore[arg-type]


def test_the_reader_never_asks_more_than_it_may(
    pipeline: dlt.Pipeline, clock: Clock, agent_client: Client, monkeypatch: pytest.MonkeyPatch
) -> None:
    _fill(pipeline, clock)
    asked: list[str] = []

    class Counting:
        def query(self, sql: str, *args: Any, **kwargs: Any) -> Any:
            asked.append(sql)
            return agent_client.query(sql, *args, **kwargs)

    read_decision_data(Counting(), ACCOUNT_ID, EVENT, D1, D3, 1)  # type: ignore[arg-type]
    needed = len(asked)
    for most, works in ((needed, True), (needed - 1, False), (2, False)):
        asked.clear()
        monkeypatch.setattr(decision_data, "MOST_QUERIES", most)
        if works:
            read_decision_data(Counting(), ACCOUNT_ID, EVENT, D1, D3, 1)  # type: ignore[arg-type]
        else:
            with pytest.raises(ValueError, match="shorter ranges"):
                read_decision_data(Counting(), ACCOUNT_ID, EVENT, D1, D3, 1)  # type: ignore[arg-type]
        assert len(asked) <= most


def test_the_reader_says_what_it_cannot_read_in_one_go(
    pipeline: dlt.Pipeline, clock: Clock, admin_client: Client, agent_client: Client
) -> None:
    _fill(pipeline, clock)
    for rows in (0, -1, 10_000):
        with pytest.raises(ValueError, match="page_rows"):
            _read(agent_client, rows)
    _copies(admin_client, "REPLACE (pulled_at + 60 AS pulled_at, 'eur' AS pull_id, 'EUR' AS currency)")
    euros = _read(agent_client)  # the account is in euros now, and only the day that was pulled so is usable
    assert euros.currency == "EUR" and set(euros.days) == {D1} and "another currency" in euros.unknown[D2]
    big = "pulled_at + 120 AS pulled_at, 'big' AS pull_id, 'USD' AS currency, 1000000 AS ad_rows"
    admin_client.command(f"INSERT INTO {RAW} SELECT * REPLACE ({big}) FROM {RAW} WHERE pull_id = 'eur'")
    with pytest.raises(ValueError, match="shorter ranges"):
        _read(agent_client)


def _copies(admin: Client, change: str = "") -> None:
    admin.command(f"INSERT INTO {RAW} SELECT * {change} FROM {RAW} WHERE date = '{D1}'")


def test_a_missing_day_of_creation_is_known_from_the_other_pulls(
    pipeline: dlt.Pipeline, clock: Clock, admin_client: Client, agent_client: Client
) -> None:
    _fill(pipeline, clock)
    unknown = "pulled_at + 60 AS pulled_at, '1970-01-01' AS account_created"
    _copies(admin_client, f"REPLACE ('n1' AS pull_id, {unknown})")
    assert _read(agent_client).account_created == date(2026, 9, 28)
    # The earliest day anybody ever said counts, whoever said it and whatever was said since: a later word can
    # ask for more history and never excuse a day (two pulls of one moment cannot tie either).
    for pull, at, said in (("n2", 120, "2026-09-01"), ("n3", 180, "2026-10-02"), ("n4", 180, "1970-01-01")):
        _copies(
            admin_client,
            f"REPLACE ('{pull}' AS pull_id, pulled_at + {at} AS pulled_at, '{said}' AS account_created)",
        )
        assert _read(agent_client).account_created == date(2026, 9, 1)
    assert {row[0] for row in _rows(agent_client, f"SELECT account_created FROM {DAYS}")} == {
        date(2026, 9, 1)
    }


def test_a_day_pulled_under_another_time_zone_is_not_whole(
    pipeline: dlt.Pipeline, clock: Clock, admin_client: Client, agent_client: Client
) -> None:
    """The account's days moved: what was a day before is no day of it now."""
    _fill(pipeline, clock)
    _copies(
        admin_client, "REPLACE (pulled_at + 3600 AS pulled_at, 'zone' AS pull_id, 'Europe/Paris' AS timezone)"
    )
    state = _state(agent_client)
    assert state[D1] == (1, "") and "time zone" in state[D2][1] and "time zone" in state[D3][1]
    assert _read(agent_client).timezone == "Europe/Paris"


def test_every_view_shows_one_copy_of_the_newest_pull_of_a_day(
    pipeline: dlt.Pipeline, clock: Clock, admin_client: Client, agent_client: Client
) -> None:
    """An insert that was tried again stores its block twice, and every older pull stays in the table."""
    _fill(pipeline, clock)
    want = _read(agent_client)
    _copies(admin_client)
    assert _read(agent_client) == want  # a copy is no pull more
    _copies(admin_client, "REPLACE ('older' AS pull_id, pulled_at - 3600 AS pulled_at)")
    now = _read(agent_client)
    assert (now.days, now.ads, now.campaigns) == (want.days, want.ads, want.campaigns)
    # The same newest pull, judged from one pull more: a reader of several ranges sees that something came in.
    assert [day for day in want.pulls if now.pulls[day] != want.pulls[day]] == [D1]
    assert read_pulls(agent_client, ACCOUNT_ID, D1, D3) == now.pulls
    for view in (DAYS, CAMPAIGNS, ADS):
        assert _rows(agent_client, f"SELECT count() FROM {view} WHERE pull_id = 'older'") == [(0,)]
        doubled = f"SELECT count() - uniqExact(tuple(*)) FROM {view}"
        assert _rows(agent_client, doubled) == [(0,)]
    _copies(admin_client, "REPLACE ('newer' AS pull_id, pulled_at + 3600 AS pulled_at, false AS whole)")
    for view in (CAMPAIGNS, ADS):  # the newest pull failed: the older ones are not shown in its place
        assert _rows(agent_client, f"SELECT count() FROM {view} WHERE date = '{D1}'") == [(0,)]


def test_of_two_runs_at_once_the_one_that_began_later_counts(
    pipeline: dlt.Pipeline, agent_client: Client
) -> None:
    """A backfill has read a day; a scheduled run reads a correction and loads it; then the backfill loads."""
    corrected = [*WORLD, AdDay(D3, "c1", "s1", "a1", 5.0, 100, 2, clicked=1)]
    _daily(pipeline, Clock(NOON + timedelta(minutes=30)), Graph(corrected))
    _daily(pipeline, Clock(NOON), Graph(WORLD))
    assert _rows(agent_client, f"SELECT conversions FROM {DAYS} WHERE date = '{D3}'") == [(1,)]


def test_views_are_made_even_when_there_is_nothing_to_pull(
    pipeline: dlt.Pipeline, clock: Clock, admin_client: Client
) -> None:
    """Someone dropped them, or a run died before it came to them."""
    _fill(pipeline, clock)
    admin_client.command(f"DROP VIEW {DAYS}")
    idle = Graph(WORLD)
    _fill(pipeline, clock, idle)
    assert idle.calls == [] and DAYS in existing_objects(admin_client)


def test_of_two_pulls_that_began_at_the_same_moment_the_failed_one_counts(
    pipeline: dlt.Pipeline, clock: Clock, admin_client: Client, agent_client: Client
) -> None:
    _fill(pipeline, clock)
    for name in ("0000", "zzzz"):  # whichever id is larger
        _copies(admin_client, f"REPLACE ('{name}' AS pull_id, false AS whole, 'broke off' AS problem)")
        assert _state(agent_client)[D1] == (0, "broke off")
        admin_client.command(f"DELETE FROM {RAW} WHERE pull_id = '{name}'")


def test_a_run_that_died_before_normalizing_is_finished_first(
    pipeline: dlt.Pipeline, clock: Clock, agent_client: Client, monkeypatch: pytest.MonkeyPatch
) -> None:
    real = type(pipeline).normalize

    def die(*_: Any, **__: Any) -> None:
        raise KeyboardInterrupt

    meta_decision.prepare(pipeline)
    monkeypatch.setattr(type(pipeline), "normalize", die)
    with pytest.raises(KeyboardInterrupt):
        _fill(pipeline, clock, since=D3)
    monkeypatch.setattr(type(pipeline), "normalize", real)
    assert pipeline.has_pending_data
    assert _fill(pipeline, clock).whole == 2  # D3 came from the package that was left
    assert set(_state(agent_client)) == {D1, D2, D3} and not pipeline.has_pending_data


def test_a_pull_that_did_not_arrive_is_an_error(
    pipeline: dlt.Pipeline, clock: Clock, monkeypatch: pytest.MonkeyPatch
) -> None:
    _fill(pipeline, clock, since=D3)
    monkeypatch.setattr(type(pipeline), "run", _reads_and_stores_nothing)
    with pytest.raises(RuntimeError, match="is not stored"):
        _fill(pipeline, clock)


def _reads_and_stores_nothing(self: Any, source: Any) -> Any:
    for resource in source.resources.values():
        list(resource)
    return SimpleNamespace(raise_on_failed_jobs=lambda: None)


def test_what_a_report_showed_is_on_record_before_the_next_run_replaces_it(
    pipeline: dlt.Pipeline, clock: Clock, admin_client: Client, agent_client: Client
) -> None:
    """One run loads the campaigns report, with delivery on the second day, and pulls no decision data. The
    next gets nothing for that day from either report: three empty answers, over a report it has just
    emptied. What the first run's report showed went on record before it was replaced."""
    campaigns = f"SELECT count() FROM raw.{DATASET}___insights_campaigns WHERE date = '{D2}'"
    _daily(pipeline, clock, Graph(WORLD), decision=False)
    assert _rows(admin_client, campaigns)[0][0] > 0
    _daily(pipeline, clock, Graph(WORLD, silent=[D2]))
    assert _rows(admin_client, campaigns)[0][0] == 0
    assert (D2,) in _rows(admin_client, f"SELECT date FROM {RAW} WHERE witness")
    assert _state(agent_client)[D2] == (
        0,
        "Meta answers that nothing was delivered, and delivery has been seen",
    )


def test_nothing_is_replaced_before_what_it_showed_is_known_to_be_stored(
    pipeline: dlt.Pipeline, clock: Clock, admin_client: Client, monkeypatch: pytest.MonkeyPatch
) -> None:
    campaigns = f"SELECT count() FROM raw.{DATASET}___insights_campaigns WHERE date = '{D2}'"
    _daily(pipeline, clock, Graph(WORLD), decision=False)
    meta_decision.prepare(pipeline)  # the table is there; what the report shows is not on record yet
    held = _rows(admin_client, campaigns)[0][0]
    asked = Graph(WORLD, silent=[D2])
    with monkeypatch.context() as patch:
        patch.setattr(type(pipeline), "run", _reads_and_stores_nothing)
        with pytest.raises(RuntimeError, match="is not stored"):
            _daily(pipeline, clock, asked)
    assert held > 0 and _rows(admin_client, campaigns)[0][0] == held and asked.calls == []


def test_the_check_names_the_days_that_are_not_whole(
    pipeline: dlt.Pipeline, clock: Clock, admin_client: Client, agent_client: Client
) -> None:
    assert "ever pulled" in _check(agent_client, admin_client).detail
    _fill(pipeline, clock, since=MADE)
    good = _check(agent_client, admin_client)
    assert good.status is Status.PASS and good.expected == 6
    late = _check(agent_client, admin_client, NOON + timedelta(days=2))
    assert late.status is Status.FAIL and "8 day(s)" in late.detail and "never pulled" in late.detail
    _daily(pipeline, clock, Graph(WORLD, lose=("a2",)))
    bad = _check(agent_client, admin_client)
    assert bad.status is Status.FAIL and str(D1) in bad.detail and "do not add up" in bad.detail
    (never,) = decision_checks(agent_client, NOON, {OTHER: EVENT}, existing_objects(admin_client), 6.0)
    assert never.status is Status.WARN and never.report == OTHER and "no day was pulled yet" in never.detail


def test_a_day_is_due_by_the_account_clock_and_after_the_budget(
    pipeline: dlt.Pipeline, clock: Clock, admin_client: Client, agent_client: Client
) -> None:
    _fill(pipeline, clock, since=MADE)
    over = datetime(2026, 10, 5, 4, tzinfo=UTC)  # 4 October ends in New York
    assert _check(agent_client, admin_client, over + timedelta(hours=5, minutes=59)).status is Status.PASS
    assert "2026-10-04" in _check(agent_client, admin_client, over + timedelta(hours=6)).detail


def test_figures_that_were_not_read_again_fail_the_check(
    pipeline: dlt.Pipeline, clock: Clock, admin_client: Client, agent_client: Client
) -> None:
    """Every run since has been stopped before it came to them. The days are whole, and old. (An account
    made on the first of them: this is about the days of the window, and it has no history before them.)"""
    young = {"created_time": "2026-10-01T09:00:00-0400"}
    _fill(pipeline, clock, Graph(WORLD, facts=young))
    later = Clock(NOON + timedelta(days=2))
    # the longest unread day is D3, which the backfill read first; it is refused before anything is read
    _daily(pipeline, later, Graph(WORLD, facts=young, limited_on=(D3, "account")))
    stale = _check(agent_client, admin_client, NOON + timedelta(days=2))
    assert stale.status is Status.FAIL and "not read again since 2026-10-04" in stale.detail
    _daily(pipeline, later, Graph(WORLD, facts=young))
    assert _check(agent_client, admin_client, NOON + timedelta(days=2)).status is Status.PASS


@pytest.mark.parametrize("ids", ['["300000000000001"]', '["act_300000000000001", "300000000000002"]'])
def test_the_check_reads_the_same_configuration_as_the_loader(
    ids: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("SOURCES__META_ADS__ACCOUNT_IDS", ids)
    monkeypatch.setenv("SOURCES__META_ADS__DECISION_EVENTS", f'{{"{ACCOUNT_ID}": "{EVENT}"}}')
    assert checked_events({"meta_ads", "stripe"}) == {ACCOUNT_ID: EVENT} and checked_events({"stripe"}) == {}


def test_another_source_is_checked_without_a_look_at_meta(
    pipeline: dlt.Pipeline, clock: Clock, admin_client: Client
) -> None:
    _fill(pipeline, clock)

    class NoDecision:
        def query(self, sql: str, *args: Any, **kwargs: Any) -> Any:
            assert "decision" not in sql
            return admin_client.query(sql, *args, **kwargs)

    for sources in ({"stripe"}, set[str]()):
        run_checks(NoDecision(), NOON, {}, sources, write=False, decision_events={ACCOUNT_ID: EVENT})  # type: ignore[arg-type]


def test_the_check_warns_of_an_event_nobody_has_seen(
    pipeline: dlt.Pipeline, clock: Clock, admin_client: Client, agent_client: Client
) -> None:
    _fill(pipeline, clock, event="offsite_conversion.custom.typo")
    warned = _check(agent_client, admin_client, event="offsite_conversion.custom.typo")
    assert warned.status is Status.WARN and "typo" in warned.detail and "163 link clicks" in warned.detail


def test_older_days_that_cannot_be_used_stay_in_sight(
    pipeline: dlt.Pipeline, clock: Clock, admin_client: Client, agent_client: Client
) -> None:
    """The last 28 days are right, and the history is not: no ad's lifetime can be known."""
    at = datetime(2026, 11, 20, 16, tzinfo=UTC)
    _fill(pipeline, Clock(at - timedelta(days=1)), event="lead")
    _fill(pipeline, Clock(at), since=date(2026, 10, 20))
    warned = _check(agent_client, admin_client, at)
    # 19 days counted for another event, and the three from the day the account was made that nobody pulled
    assert warned.status is Status.WARN and "22 older day(s)" in warned.detail
    assert "3 of them never pulled" in warned.detail and f"--since {MADE}" in warned.detail


def test_a_day_nobody_read_after_its_last_change_stays_in_sight(
    pipeline: dlt.Pipeline, clock: Clock, admin_client: Client, agent_client: Client
) -> None:
    """It left the window that is read again while it was stale. The scheduled runs pick it up, once."""
    at = datetime(2026, 11, 20, 16, tzinfo=UTC)
    _fill(pipeline, clock, since=MADE)
    # everything newer comes first, and then the longest unread of the three
    _fill(pipeline, Clock(at), Graph(WORLD, limited_on=(D3, "account")), since=D3 + timedelta(days=1))
    left = _check(agent_client, admin_client, at)
    # old figures that look whole fail until a read comes, however old the day gets
    assert left.status is Status.FAIL and "Meta could still change it then" in left.detail
    three = {day.isoformat() for day in (D1, D2, D3)}
    for once in (three, set[str]()):
        graph, pacer = Graph(WORLD), MetaPacer(sleep=lambda _: None)
        meta_decision.pull_decision(
            pipeline,
            {ACCOUNT_ID: EVENT},
            pacer,
            days=7,
            accounts=connected(pacer, graph),
            now=Clock(at),
            sleep=lambda _: None,
        )
        assert three & {day for _, day in graph.calls} == once
        assert _check(agent_client, admin_client, at).status is Status.PASS


def test_a_day_the_weekly_run_did_not_reach_fails_the_check(
    pipeline: dlt.Pipeline, clock: Clock, admin_client: Client, agent_client: Client
) -> None:
    """Conversions can still arrive for it, and after 28 days nobody reads it again."""
    at = NOON + timedelta(days=16)
    _fill(pipeline, clock)
    _fill(pipeline, Clock(at), since=date(2026, 10, 4))
    stale = _check(agent_client, admin_client, at)
    assert stale.status is Status.FAIL and "3 day(s)" in stale.detail and "not read again" in stale.detail
    pacer = MetaPacer(sleep=lambda _: None)
    accounts, events = Graph(WORLD).connect(pacer), {ACCOUNT_ID: EVENT}
    meta_decision.pull_decision(
        pipeline, events, pacer, days=28, accounts=accounts, now=Clock(at), sleep=lambda _: None
    )
    assert _check(agent_client, admin_client, at).status is Status.PASS


def test_days_counted_for_an_earlier_event_fail_the_check(
    pipeline: dlt.Pipeline, clock: Clock, admin_client: Client, agent_client: Client
) -> None:
    """From the moment the setting changes, before the first pull for the new event."""
    _fill(pipeline, clock, event="lead")
    assert "3 day(s)" in _check(agent_client, admin_client).detail
    _fill(pipeline, clock, since=D3)
    mixed = _check(agent_client, admin_client)
    assert mixed.status is Status.FAIL and "2 day(s)" in mixed.detail and "counted for lead" in mixed.detail


def test_without_the_setting_nothing_is_pulled_made_or_checked(
    pipeline: dlt.Pipeline, clock: Clock, admin_client: Client
) -> None:
    pacer = MetaPacer(sleep=lambda _: None)
    graph = Graph(WORLD)
    accounts = connected(pacer, graph)
    today = date(2026, 10, 4)
    run(pipeline, "daily", [ACCOUNT_ID], today=today, pacer=pacer, accounts=accounts, entities=())
    assert {grain for grain, _ in graph.calls} == {"campaign"}
    assert not {name for name in existing_objects(admin_client) if "decision" in name}
    checked = run_checks(admin_client, NOON, {}, write=False, today=today)
    assert not [r for r in checked.results if r.check == "decision_data"]


def test_the_views_are_commented_and_raw_stays_hidden(
    pipeline: dlt.Pipeline, clock: Clock, agent_client: Client
) -> None:
    _fill(pipeline, clock)
    names = [v.removeprefix("marts.") for v in (DAYS, ADS, CAMPAIGNS)]
    listed = ", ".join(f"'{n}'" for n in names)
    bare = f"SELECT table, name FROM system.columns WHERE table IN ({listed}) AND comment = ''"
    assert _rows(agent_client, bare) == []
    for name in names:
        kind = name.removeprefix(f"{DATASET}_")
        said = f"SELECT DISTINCT source, report FROM marts.{name}"
        assert _rows(agent_client, said) == [("meta_ads", kind)]
    with pytest.raises(Exception, match="(?i)not enough privileges|access_denied|unknown"):
        agent_client.query(f"SELECT 1 FROM {RAW}")


def test_a_big_account_fits(pipeline: dlt.Pipeline, clock: Clock, agent_client: Client) -> None:
    """5,000 ads on each of three days: one row per day, read back in pages under the agent's row limit."""
    many: Sequence[AdDay] = [
        AdDay(day, f"c{n % 40}", f"s{n % 400}", f"a{n:05d}", 1.25, 100, 1)
        for day in (D1, D2, D3)
        for n in range(5000)
    ]
    assert _fill(pipeline, clock, Graph(many), page_size=5000).whole == 3
    data = _read(agent_client)
    assert len(data.ads) == 15_000 and sum(a[2].spend for a in data.ads.values()) == Decimal("18750")
