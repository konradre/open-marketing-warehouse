"""The decision data as it leaves Meta: which requests are made, what is counted, and what is refused. The SDK
runs against ``decision_world.Graph``, so paging and errors are tested where they happen."""

from __future__ import annotations

import json
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from typing import Any
from zoneinfo import ZoneInfo

import pytest

from omw.pacing import MetaPacer
from omw.pipelines.meta_ads import main
from omw.pipelines.meta_decision import Held, Task, reach, tasks_of
from omw.sources.meta_ads import decision
from omw.sources.meta_ads.decision import (
    DayPull,
    UnreadableAnswerError,
    conversions,
    pull_day,
    whole_day,
)
from omw.sources.meta_ads.decision_accounts import (
    DecisionAccount,
    created_day,
    decision_events,
    describe_account,
    last_whole_day,
)
from omw.sources.meta_ads.helpers import JobPolling
from omw.sources.meta_ads.settings import AD_STATUSES, CAMPAIGN_STATUSES
from omw.sources.meta_ads.source import account_timezone
from tests.unit.meta_ads.decision_world import (
    ACCOUNT_ID,
    D1,
    D2,
    D3,
    EVENT,
    TWIN,
    WORLD,
    AdDay,
    Graph,
    changed,
)

NOON = datetime(2026, 10, 4, 16, tzinfo=UTC)
WHOLE_NUMBER = "not a whole number"


def _account(graph: Graph, pacer: MetaPacer | None = None) -> DecisionAccount:
    pacer = pacer or MetaPacer(sleep=lambda _: None)
    return describe_account(ACCOUNT_ID, EVENT, graph.connect(pacer)[ACCOUNT_ID], account_timezone)


def _pull(graph: Graph, day: date = D1, page_size: int = 100, **known: bool) -> DayPull | None:
    account = _account(graph)
    return pull_day(account, day, page_size, JobPolling(), lambda _: None, lambda: NOON, **known)


def _record(graph: Graph, day: date = D1, **kwargs: Any) -> dict[str, Any]:
    pull = _pull(graph, day, **kwargs)
    assert pull is not None
    return pull.record


def _ads(record: dict[str, Any]) -> dict[str, list[Any]]:
    return {row[2]: row for row in json.loads(record["ads"])}


@pytest.mark.parametrize(
    ("grain", "ids", "statuses"),
    [
        ("account", [], None),
        ("campaign", ["campaign_id"], CAMPAIGN_STATUSES),
        ("ad", ["campaign_id", "adset_id", "ad_id"], AD_STATUSES),
    ],
)
def test_each_request_is_exactly_this(grain: str, ids: list[str], statuses: tuple[str, ...] | None) -> None:
    """Every status by name, of the grain itself only: an ad of a paused ad set has spent money too. And no
    ``action_report_time``, which Meta ignores."""
    graph = Graph(WORLD)
    _pull(graph)
    (sent,) = [r for r in graph.requests if r["level"] == grain]
    fields = sent.pop("fields")
    assert fields == [
        "account_id",
        *ids,
        "date_start",
        "date_stop",
        "spend",
        "impressions",
        "inline_link_clicks",
        "actions",
    ]
    where = [{"field": f"{grain}.effective_status", "operator": "IN", "value": list(statuses or ())}]
    assert sent == {
        "level": grain,
        "time_range": {"since": "2026-10-01", "until": "2026-10-01"},
        "time_increment": "1",
        "action_attribution_windows": ["1d_click", "7d_click", "1d_view"],
        "limit": "100",
        **({"filtering": where} if statuses else {}),
    } | {k: v for k, v in sent.items() if k in ("access_token", "is_async")}


def test_a_pull_is_one_row_with_every_ad_whatever_the_status_of_its_set() -> None:
    record = _record(Graph(WORLD))
    assert (record["whole"], record["problem"], record["delivery_seen"]) == (True, "", True)
    assert record["spend"] == Decimal("185.50") and record["impressions"] == 11300
    assert (record["link_clicks"], record["conversions_click"], record["conversions_view"]) == (73, 2, 1)
    assert (record["campaign_rows"], record["ad_rows"]) == (2, 4)
    assert _ads(record) == {
        "a1": ["c1", "s1", "a1", "100.00", 5000, 60, 2, 1],  # not `value`, not the twin
        "a2": ["c1", "s1", "a2", "50.50", 4000, 1, 0, 0],
        "a3": ["c1", "s2", "a3", "25.00", 1500, 12, 0, 0],
        "a4": ["c2", "s3", "a4", "10.00", 800, 0, 0, 0],
    }
    assert json.loads(record["campaigns"])[1] == ["c2", "10.00", 800, 0, 0, 0]
    assert (record["source"], record["report"]) == ("meta_ads", "decision_days")
    assert (record["timezone"], record["currency"], record["event"]) == ("America/New_York", "USD", EVENT)


def test_a_day_without_delivery_is_whole_and_zero() -> None:
    record = _record(Graph(WORLD), D3)
    assert record["whole"] and not record["delivery_seen"]
    assert (record["spend"], record["ad_rows"], record["ads"]) == (0, 0, "[]")


@pytest.mark.parametrize("broken", ["failed_on", "limited_on", "refused_on"])
def test_a_pull_that_broke_off_remembers_the_delivery_it_saw(broken: str) -> None:
    pull = _pull(Graph(WORLD, **{broken: (D1, "ad")}))
    assert pull is not None and not pull.record["whole"] and pull.record["delivery_seen"]


def test_a_day_with_conversions_alone_has_delivered_too() -> None:
    """A conversion outside Meta is dated on the day it happened, which may be a day without an impression."""
    late = [AdDay(D3, "c1", "s1", "a1", 0.0, 0, 0, clicked=1)]
    record = _record(Graph(late), D3)
    assert record["whole"] and record["delivery_seen"] and record["conversions_click"] == 1


def test_a_day_with_link_clicks_alone_has_delivered_too() -> None:
    record = _record(Graph([AdDay(D3, "c1", "s1", "a1", 0.0, 0, 1)]), D3)
    assert record["whole"] and record["delivery_seen"] and record["link_clicks"] == 1


@pytest.mark.parametrize("other", [{"account_id": "999"}, {"date_start": "2026-09-30"}, {"date_stop": None}])
def test_a_row_about_something_else_says_nothing_of_the_day(other: dict[str, Any]) -> None:
    record = _record(Graph(WORLD, patch={("account", D1.isoformat()): other}, failed_on=(D1, "campaign")))
    assert not record["whole"] and not record["delivery_seen"]


@pytest.mark.parametrize("world", [WORLD, [AdDay(D1, "c1", "s1", "a1", 0.0, 0, 0, clicked=1)]])
def test_an_answer_that_made_the_pacer_stop_is_read_all_the_same(world: list[AdDay]) -> None:
    """The headers of a good answer say the limit is close. What it says is known, and the next empty answer
    does not make a zero of it."""
    pull = _pull(Graph(world, near_limit=(D1, "account")))
    assert pull is not None and not pull.record["whole"] and "was stopped" in pull.record["problem"]
    assert pull.record["delivery_seen"]
    empty = _pull(Graph([], near_limit=(D1, "account")))
    assert empty is not None and not empty.record["whole"] and not empty.record["delivery_seen"]


def test_more_conversions_in_a_day_than_in_a_week_are_no_answer() -> None:
    """The window of seven days got lost, and the one of a day shows that it was not empty."""
    row = {"actions": [{"action_type": EVENT, "value": "1", "1d_click": "1", "1d_view": "0"}]}
    with pytest.raises(UnreadableAnswerError, match="within a day"):
        conversions(row, EVENT)
    row["actions"][0]["7d_click"] = "1"
    assert conversions(row, EVENT) == (1, 0)


def test_link_clicks_found_in_the_actions_alone_are_delivery_too() -> None:
    lost = {(g, D1.isoformat()): {"inline_link_clicks": None} for g in ("account", "campaign", "ad")}
    record = _record(Graph([AdDay(D1, "c1", "s1", "a1", 0.0, 0, 2)], patch=lost))
    assert record["whole"] and record["link_clicks"] == 2 and record["delivery_seen"]


def test_a_day_without_an_answer_is_not_empty_when_another_report_shows_activity() -> None:
    record = _record(Graph([]), elsewhere=True)
    assert not record["whole"] and record["delivery_seen"] and "campaigns shows" in record["problem"]
    assert _record(Graph(WORLD), elsewhere=True)["whole"]


def test_only_an_empty_answer_confirms_what_somebody_found_empty() -> None:
    assert _record(Graph([]), elsewhere=True, confirmed=True)["confirmed_empty"]
    for graph in (Graph(WORLD), Graph([], failed_on=(D1, "ad"))):
        assert not _record(graph, confirmed=True)["confirmed_empty"]


def test_delivery_is_remembered_from_rows_that_cannot_be_used() -> None:
    record = _record(Graph(WORLD, patch={("account", D1.isoformat()): {"spend": "?"}}))
    assert not record["whole"] and record["delivery_seen"]


@pytest.mark.parametrize("size", [1, 3])
def test_every_page_is_read(size: int) -> None:
    assert len(_ads(_record(Graph(WORLD), page_size=size))) == 4


def test_an_empty_page_that_announces_another_is_not_the_end() -> None:
    assert len(_ads(_record(Graph(WORLD, page_rows=1, empty_page_at=2)))) == 4


def test_a_cursor_that_leads_back_is_a_problem_and_not_a_loop() -> None:
    assert "next page" in _record(Graph(WORLD, page_rows=1, same_cursor=True))["problem"]


def test_a_report_that_never_ends_is_a_problem_and_not_a_loop(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(decision, "MAX_PAGES", 5)
    assert "does not end" in _record(Graph(WORLD, endless=True))["problem"]
    monkeypatch.setattr(decision, "MAX_ROWS", 3)
    assert "does not end" in _record(Graph(WORLD, page_rows=2))["problem"]


def _event(**parts: Any) -> list[dict[str, Any]]:
    return [{"action_type": "link_click", "value": "60"}, {"action_type": EVENT, **parts}]


@pytest.mark.parametrize(
    ("grain", "patch", "said"),
    [
        ("ad", {"actions": _event(**{"value": "1.5", "7d_click": "1.5"})}, WHOLE_NUMBER),
        ("ad", {"actions": _event(value="3")}, "came without its"),
        ("ad", {"actions": _event()}, "came without its"),
        ("ad", {"actions": _event(**{"value": "3", "7d_click": ""})}, "7d_click is ''"),
        ("ad", {"actions": _event(**{"7d_click": "2", "1d_view": None})}, "1d_view is None"),
        ("campaign", {"actions": _event(**{"7d_click": "1"}) * 2}, "listed 2 times"),
        ("ad", {"actions": "none"}, "actions is not a list"),
        ("account", {"spend": "-1"}, "spend is"),
        ("account", {"spend": "NaN"}, "spend is"),
        ("account", {"spend": ""}, "spend is ''"),
        ("account", {"spend": None}, "spend is None"),
        ("ad", {"spend": "0.0000000001"}, "finer than"),
        ("ad", {"impressions": None}, "impressions is None"),
        ("ad", {"inline_link_clicks": ""}, "inline_link_clicks is ''"),
        ("ad", {"date_start": "2026-10-02"}, "is dated"),
        ("ad", {"date_stop": "2026-10-02"}, "is dated"),
        ("ad", {"date_stop": None}, "is dated"),
        ("ad", {"actions": [*_event(**{"7d_click": "2"}), {"7d_click": "1"}]}, "does not say what it is"),
        ("ad", {"actions": [*_event(**{"7d_click": "2"}), {"action_type": " "}]}, "does not say what it is"),
        ("ad", {"ad_id": None}, "has no id"),
        ("ad", {"account_id": "999"}, "is of account '999'"),
        ("account", {"account_id": None}, "is of account None"),
        ("campaign", {"spend": "100.00"}, "the campaigns do not add up"),
        ("ad", {"campaign_id": "c2"}, "the ads of campaign c1 do not add up"),
        ("ad", {"campaign_id": "c9"}, "no campaign c9"),
        ("ad", {"impressions": "4000"}, "the ads of campaign c1 do not add up"),
        ("ad", {"inline_link_clicks": "50"}, "the ads of campaign c1 do not add up"),
        ("ad", {"actions": _event(**{"7d_click": "3"})}, "the ads of campaign c1 do not add up"),
        ("campaign", {"actions": _event(**{"7d_click": "3"})}, "the campaigns do not add up"),
    ],
)
def test_an_answer_that_is_not_whole_and_exact_leaves_no_number(
    grain: str, patch: dict[str, Any], said: str
) -> None:
    """The last two move a conversion from the view to the click: three stay three."""
    record = _record(Graph(WORLD, patch={(grain, D1.isoformat()): patch}))
    assert said in record["problem"] and not record["whole"]
    assert (record["spend"], record["ad_rows"], record["ads"], record["campaigns"]) == (0, 0, "[]", "[]")


@pytest.mark.parametrize("ad", ["a1", "a2", "a3", "a4"])
def test_an_ad_missing_from_the_ad_report_alone_is_noticed(ad: str) -> None:
    assert "do not add up" in _record(Graph(WORLD, lose=[ad]))["problem"]


@pytest.mark.parametrize("campaign", ["c1", "c2"])
def test_an_ad_listed_twice_is_noticed_however_small_and_in_any_campaign(campaign: str) -> None:
    small = AdDay(D1, "c1", "s1", "a5", 0.4, 1, 0)
    assert "a5 has two rows" in _record(Graph((*WORLD, small), twice={"a5": campaign}))["problem"]


def test_what_is_below_needs_what_is_above_it_however_small() -> None:
    row = {
        "account_id": ACCOUNT_ID,
        "date_start": "2026-10-01",
        "date_stop": "2026-10-01",
        "spend": "0.40",
        "impressions": "1",
    }
    campaign, ad = {**row, "campaign_id": "c9"}, {**row, "campaign_id": "c9", "adset_id": "s9", "ad_id": "a9"}
    with pytest.raises(UnreadableAnswerError, match="no account total"):
        whole_day(ACCOUNT_ID, D1, EVENT, {"account": [], "campaign": [campaign], "ad": [ad]})
    with pytest.raises(UnreadableAnswerError, match="no campaign c9"):
        whole_day(ACCOUNT_ID, D1, EVENT, {"account": [row], "campaign": [], "ad": [ad]})
    assert whole_day(ACCOUNT_ID, D1, EVENT, {"account": [row], "campaign": [campaign], "ad": [ad]}).delivered


def test_actions_missing_from_all_three_reports_are_noticed(monkeypatch: pytest.MonkeyPatch) -> None:
    """The grains agree with one another then: what tells is that there are link clicks and no such action."""
    asked = decision.decision_params
    without = lambda *a: {  # noqa: E731
        k: [f for f in v if f != "actions"] if k == "fields" else v for k, v in asked(*a).items()
    }
    monkeypatch.setattr(decision, "decision_params", without)
    assert "no actions" in _record(Graph(WORLD))["problem"]


def test_an_ad_that_lost_its_link_clicks_is_no_dead_ad() -> None:
    """Two clicks less are inside the tolerance of the campaign, and one click is what a dead ad may have."""
    rows = (AdDay(D1, "c1", "s1", "a1", 9.0, 1500, 2), AdDay(D1, "c1", "s1", "a2", 90.0, 9000, 300))
    record = _record(Graph(rows, patch={("ad", D1.isoformat()): {"inline_link_clicks": None}}))
    assert record["whole"] and _ads(record)["a1"][5] == 2


def test_link_clicks_without_a_number_for_their_window_are_not_guessed() -> None:
    vague = {"inline_link_clicks": None, "actions": [{"action_type": "link_click", "7d_click": "60"}]}
    assert "1d_click" in _record(Graph(WORLD, patch={("ad", D1.isoformat()): vague}))["problem"]


def test_rounding_and_late_impressions_are_not_a_difference() -> None:
    late = {"spend": "201.90", "impressions": "9080"}
    assert _record(Graph(WORLD, patch={("account", D2.isoformat()): late}), D2)["whole"]


def test_an_event_that_did_not_happen_is_zero_and_a_window_left_out_too() -> None:
    assert conversions({"actions": [{"action_type": TWIN, "7d_click": "4"}]}, EVENT) == (0, 0)
    assert conversions({}, EVENT) == (0, 0)
    assert conversions({"actions": [{"action_type": EVENT, "1d_view": "2"}]}, EVENT) == (0, 2)
    with pytest.raises(UnreadableAnswerError):
        conversions({"actions": [{"action_type": EVENT, "value": "1"}]}, EVENT)


def test_a_stop_after_the_first_page_leaves_the_day_unknown() -> None:
    pull = _pull(Graph(changed("a1", D1, campaign="c0"), page_rows=1, limited_page=1))
    assert pull is not None and "was stopped" in pull.record["problem"] and pull.record["delivery_seen"]


def test_a_stop_before_anything_was_read_says_nothing_about_the_day() -> None:
    assert _pull(Graph(WORLD, limited_on=(D1, "account"))) is None


@pytest.mark.parametrize("grain", ["campaign", "ad"])
def test_a_stop_after_an_answer_leaves_the_day_unknown(grain: str) -> None:
    pull = _pull(Graph(WORLD, limited_on=(D1, grain)))
    assert pull is not None and not pull.record["whole"] and "was stopped" in pull.record["problem"]
    assert not pull.account_failed


def test_a_failed_report_is_a_matter_of_that_day_and_a_refusal_of_the_account() -> None:
    failed, refused = (
        _pull(Graph(WORLD, failed_on=(D1, "ad"))),
        _pull(Graph(WORLD, refused_on=(D1, "account"))),
    )
    assert failed is not None and refused is not None
    assert "Job Failed" in failed.record["problem"] and not failed.account_failed
    assert refused.record["problem"] == "Meta refused with error 100 (HTTP 400)" and refused.account_failed


def test_what_broke_a_pull_is_told_without_the_access_token(monkeypatch: pytest.MonkeyPatch) -> None:
    account = _account(Graph(WORLD))

    def broken(*_: Any, **__: Any) -> None:
        raise ConnectionError("Max retries exceeded with url: /v25.0/act_1?access_token=SECRET")

    monkeypatch.setattr(account.api, "get_insights", broken)
    pull = pull_day(account, D1, 100, JobPolling(), lambda _: None, lambda: NOON)
    assert pull is not None and pull.record["problem"] == "the pull broke off with ConnectionError"


@pytest.mark.parametrize("name", ["currency", "timezone_name", "account_id"])
def test_an_account_that_does_not_say_who_and_where_it_is_has_no_decision_data(name: str) -> None:
    with pytest.raises(ValueError, match=f"{name}|got None"):
        _account(Graph(WORLD, facts={name: None}))


@pytest.mark.parametrize(
    ("zone", "now", "last"),
    [
        ("America/New_York", datetime(2026, 10, 4, 3, 59, tzinfo=UTC), D2),
        ("America/New_York", datetime(2026, 10, 4, 4, 0, tzinfo=UTC), D3),
        ("America/New_York", datetime(2026, 11, 2, 4, 30, tzinfo=UTC), date(2026, 10, 31)),  # 25 hours long
        ("America/New_York", datetime(2026, 11, 2, 5, 0, tzinfo=UTC), date(2026, 11, 1)),
        ("America/New_York", datetime(2027, 3, 15, 3, 59, tzinfo=UTC), date(2027, 3, 13)),  # 23 hours long
        ("America/New_York", datetime(2027, 3, 15, 4, 0, tzinfo=UTC), date(2027, 3, 14)),
        ("Pacific/Kiritimati", datetime(2026, 12, 22, 15, 0, tzinfo=UTC), date(2026, 12, 22)),
        ("Pacific/Pago_Pago", datetime(2026, 12, 22, 10, 59, tzinfo=UTC), date(2026, 12, 20)),
    ],
)
def test_a_day_is_over_when_it_is_over_in_the_account_zone(zone: str, now: datetime, last: date) -> None:
    assert last_whole_day(ZoneInfo(zone), now) == last


def test_the_account_day_of_its_creation_is_in_its_own_zone() -> None:
    tokyo = ZoneInfo("Asia/Tokyo")
    assert created_day("2026-09-27T23:00:00+0000", tokyo) == date(2026, 9, 28)
    assert created_day(None, tokyo) is None and created_day("soon", tokyo) is None


def test_the_setting_names_one_event_for_accounts_that_are_synced() -> None:
    assert decision_events({"act_1": " lead "}, ["1", "2"]) == {"1": "lead"}
    assert decision_events(None, ["1"]) == {}
    for wrong in ({"3": "lead"}, {"1": ["lead", "purchase"]}, {"1": " "}, ["lead"]):
        with pytest.raises(ValueError):
            decision_events(wrong, ["1"])


def _order(tasks: list[Task]) -> list[int]:
    return [task.day.day for task in sorted(tasks, key=lambda t: t.order)]


def test_a_day_that_always_fails_stands_behind_all_the_others() -> None:
    account = _account(Graph(WORLD))
    read = datetime(2026, 10, 9, tzinfo=UTC)
    held = {
        date(2026, 10, 1): Held(False, EVENT, read),
        date(2026, 10, 2): Held(True, EVENT, read),
        date(2026, 10, 3): Held(True, EVENT, read.replace(day=8)),
        date(2026, 10, 4): Held(True, "lead", read),
        date(2026, 9, 28): Held(False, EVENT, read.replace(day=7)),
    }
    days = (date(2026, 9, 29), date(2026, 10, 6))
    assert _order(tasks_of(account, held, *days, again=True)) == [6, 5, 4, 30, 29, 3, 2, 28, 1]
    assert _order(tasks_of(account, held, *days, again=False)) == [6, 5, 4, 30, 29, 28, 1]
    assert tasks_of(account, {}, date(2026, 10, 7), date(2026, 10, 6), again=True) == []


def test_old_days_that_cannot_be_used_are_tried_again_a_few_at_a_time() -> None:
    account = _account(Graph(WORLD, facts={"created_time": "2026-01-01T00:00:00+0000"}))
    last = date(2026, 10, 6)
    held = {
        date(2026, 3, d): Held(False, EVENT, datetime(2026, 10, 1, d, tzinfo=UTC)) for d in range(20, 0, -1)
    }
    daily = [t.day for t in tasks_of(account, held, last, last, again=True)]
    assert daily == [*(date(2026, 3, d) for d in range(1, 8)), last]  # the longest untried ones
    assert len(tasks_of(account, held, last, last, again=False)) == 21


def test_a_day_is_read_once_more_when_meta_has_stopped_changing_it() -> None:
    """28 days later. Before that the last read is not the last word, however often it was read."""
    account = _account(Graph(WORLD, facts={"created_time": "2026-01-01T00:00:00+0000"}))
    last, early = date(2026, 10, 6), datetime(2026, 9, 20, tzinfo=UTC)
    held = {date(2026, 9, d): Held(True, EVENT, early) for d in range(1, 13)}
    held[date(2026, 9, 1)] = Held(True, EVENT, datetime(2026, 9, 30, tzinfo=UTC))
    held[date(2026, 9, 2)] = Held(True, EVENT, datetime(2026, 9, 30, tzinfo=UTC))
    daily = [t.day for t in tasks_of(account, held, last, last, again=True)]
    assert daily == [*(date(2026, 9, d) for d in range(2, 9)), last]
    older = {date(2026, 8, d): Held(True, EVENT, datetime(2026, 9, 10, tzinfo=UTC)) for d in range(20, 26)}
    few = [t.day for t in tasks_of(account, {**held, **older}, last, last, again=True)]
    assert few == [*older, date(2026, 9, 3), last] and len(older) == 6  # the longest unread, seven in all
    fill = [t.day for t in tasks_of(account, held, date(2026, 9, 1), date(2026, 9, 12), again=False)]
    assert fill == []  # on 13 September none of them is old enough
    assert min(t.day for t in tasks_of(account, held, date(2026, 9, 9), last, again=False)) == date(
        2026, 9, 2
    )


@pytest.mark.parametrize(
    ("last", "first"),
    [
        (date(2026, 10, 6), date(2023, 9, 7)),
        (date(2026, 9, 30), date(2023, 9, 1)),
        (date(2027, 3, 30), date(2024, 2, 29)),
        (date(2027, 3, 31), date(2024, 3, 1)),
    ],
)
def test_no_day_is_asked_for_that_meta_no_longer_has(last: date, first: date) -> None:
    """37 months before today, and today is the day after the last whole one."""
    old = _account(Graph(WORLD, facts={"created_time": "2019-01-01T00:00:00+0000"}))
    assert min(t.day for t in tasks_of(old, {}, date(2019, 1, 1), last, again=False)) == first == reach(last)
    bad = {first - timedelta(days=1): Held(False, EVENT, datetime(2023, 10, 1, tzinfo=UTC))}
    assert [t.day for t in tasks_of(old, bad, last, last, again=True)] == [last]


@pytest.mark.parametrize(
    "argv", [["decision"], ["daily", "--since", "2026-10-01"], ["daily", "--accept-empty", "1:2026-10-01"]]
)
def test_since_and_the_backfill_go_together(argv: list[str]) -> None:
    with pytest.raises(SystemExit):
        main(argv)
