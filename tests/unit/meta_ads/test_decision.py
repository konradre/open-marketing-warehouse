"""The decision data as it leaves Meta: which requests are made, what is counted, and what is refused."""

from __future__ import annotations

from collections.abc import Sequence
from datetime import UTC, date, datetime
from decimal import Decimal
from typing import Any
from zoneinfo import ZoneInfo

import pytest

from omw.pacing import Decision, MetaPacer, PacerStop, StopReason
from omw.pipelines.meta_ads import main
from omw.sources.meta_ads import meta_ads
from omw.sources.meta_ads.decision import (
    UnreadableAnswerError,
    conversions,
    created_day,
    decision_events,
    decision_params,
    decision_resources,
)
from omw.sources.meta_ads.helpers import JobPolling
from omw.sources.meta_ads.settings import AD_STATUSES
from omw.sources.meta_ads.source import decision_facts
from omw.sources.slices import is_cleared
from omw.sources.windows import Window
from tests.unit.meta_ads.decision_world import ACCOUNT_ID, D1, D2, D3, EVENT, TWIN, WORLD, DecisionAccount

WINDOW = Window(D1, D3)
NOON = datetime(2026, 10, 4, 16, tzinfo=UTC)


def _pull(
    account: DecisionAccount,
    days: Window | dict[str, Sequence[date]] = WINDOW,
    now: datetime = NOON,
    pacer: MetaPacer | None = None,
) -> dict[str, list[dict[str, Any]]]:
    pacer = pacer or MetaPacer(sleep=lambda _: None)
    account.pacer = pacer
    resources = decision_resources(
        {ACCOUNT_ID: account},
        {ACCOUNT_ID: decision_facts(account)},
        {ACCOUNT_ID: EVENT},
        days,
        pacer,
        100,
        JobPolling(),
        lambda _: None,
        lambda: now,
    )
    return {r.name: [row for row in r if isinstance(row, dict) and not is_cleared(row)] for r in resources}


def test_every_ad_is_asked_for_whatever_the_status_of_its_set() -> None:
    (only,) = decision_params("ad", D1, 100)["filtering"]
    assert only["field"] == "ad.effective_status" and set(only["value"]) == set(AD_STATUSES)
    assert "filtering" not in decision_params("account", D1, 100)
    rows = _pull(DecisionAccount(WORLD))["decision_ads"]
    assert {r["ad_id"] for r in rows if r["date"] == D1} == {"a1", "a2", "a3", "a4"}


def test_no_request_relies_on_a_report_time_meta_ignores() -> None:
    params = decision_params("ad", D1, 100)
    assert "action_report_time" not in params and "use_unified_attribution_setting" not in params
    assert params["action_attribution_windows"] == ["7d_click", "1d_view"]


def test_one_event_is_counted_by_its_named_windows() -> None:
    first = next(r for r in _pull(DecisionAccount(WORLD))["decision_ads"] if r["ad_id"] == "a1")
    assert (first["conversions_click"], first["conversions_view"]) == (2, 1)  # not `value`, not the twin
    assert first["link_clicks"] == 60 and first["spend"] == Decimal("100.00")


def test_a_day_without_delivery_is_a_record_of_zero_and_not_a_gap() -> None:
    days = {r["date"]: r for r in _pull(DecisionAccount(WORLD))["decision_days"]}
    assert set(days) == {D1, D2, D3}
    assert (days[D3]["spend"], days[D3]["ad_rows"], days[D3]["problem"]) == (0, 0, "")
    assert (days[D1]["campaign_rows"], days[D1]["ad_rows"], days[D1]["conversions_click"]) == (2, 4, 2)


def test_every_row_carries_the_pull_of_its_day() -> None:
    got = _pull(DecisionAccount(WORLD))
    pulls = {r["date"]: r["pull_id"] for r in got["decision_days"]}
    assert len(set(pulls.values())) == 3
    for name in ("decision_ads", "decision_campaigns"):
        assert all(r["pull_id"] == pulls[r["date"]] for r in got[name])


def test_each_grain_is_fetched_once_for_the_three_tables() -> None:
    account = DecisionAccount(WORLD)
    _pull(account)
    assert len(account.calls) == len(set(account.calls)) == 9


@pytest.mark.parametrize(
    ("now", "last"),
    [
        (datetime(2026, 10, 4, 3, 59, tzinfo=UTC), D2),  # still 3 October in New York
        (datetime(2026, 10, 4, 4, 0, tzinfo=UTC), D3),
    ],
)
def test_a_day_is_pulled_only_once_it_is_over_in_the_account_zone(now: datetime, last: date) -> None:
    days = [r["date"] for r in _pull(DecisionAccount(WORLD), now=now)["decision_days"]]
    assert max(days) == last


def test_a_stop_in_the_middle_of_a_day_leaves_that_day_out_everywhere() -> None:
    account = DecisionAccount(WORLD, stop_on=(D2, "ad"))
    got = _pull(account)
    assert {r["date"] for rows in got.values() for r in rows} == {D1}
    assert ("account", D3.isoformat()) not in account.calls


@pytest.mark.parametrize(
    ("grain", "patch", "said"),
    [
        (
            "ad",
            {"actions": [{"action_type": EVENT, "value": "1.5", "7d_click": "1.5"}]},
            "not a whole number",
        ),
        ("ad", {"actions": [{"action_type": EVENT, "value": "3"}]}, "came without its"),
        ("campaign", {"actions": [{"action_type": EVENT, "7d_click": "1"}] * 2}, "listed 2 times"),
        ("account", {"spend": "-1"}, "spend is"),
        ("account", {"spend": "NaN"}, "spend is"),
        ("ad", {"date_start": "2026-10-02"}, "is dated"),
        ("ad", {"ad_id": None}, "has no id"),
    ],
)
def test_an_answer_that_cannot_be_read_exactly_gives_a_problem_and_no_rows(
    grain: str, patch: dict[str, Any], said: str
) -> None:
    got = _pull(DecisionAccount(WORLD, patch={(grain, D1.isoformat()): patch}))
    bad = next(r for r in got["decision_days"] if r["date"] == D1)
    assert said in bad["problem"] and bad["problem"].startswith(grain)
    assert D1 not in {r["date"] for r in got["decision_ads"] + got["decision_campaigns"]}
    assert D2 in {r["date"] for r in got["decision_ads"]}


def test_an_event_that_did_not_happen_is_zero() -> None:
    assert conversions({"actions": [{"action_type": TWIN, "7d_click": "4"}]}, EVENT) == (0, 0)
    assert conversions({}, EVENT) == (0, 0)
    with pytest.raises(UnreadableAnswerError):
        conversions({"actions": [{"action_type": EVENT, "value": "1"}]}, EVENT)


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


def test_without_the_setting_nothing_changes() -> None:
    account = DecisionAccount(WORLD)
    source = meta_ads(
        account_ids=[ACCOUNT_ID], accounts={ACCOUNT_ID: account}, window=Window(D1, D3), entities=()
    )
    assert set(source.resources) == {"insights_campaigns", "sync_windows"}


@pytest.mark.parametrize("argv", [["decision"], ["daily", "--since", "2026-10-01"]])
def test_since_and_the_backfill_go_together(argv: list[str]) -> None:
    with pytest.raises(SystemExit):
        main(argv)


def test_a_pacer_that_stopped_before_is_not_asked_again() -> None:
    pacer = MetaPacer(sleep=lambda _: None)
    with pytest.raises(PacerStop):
        pacer.apply(Decision(96.0, "x", 0.0, StopReason.UTILISATION, "simulated"))
    account = DecisionAccount(WORLD)
    assert _pull(account, pacer=pacer) == {"decision_campaigns": [], "decision_ads": [], "decision_days": []}
    assert account.calls == []
