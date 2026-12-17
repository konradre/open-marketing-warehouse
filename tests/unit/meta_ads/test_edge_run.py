"""Edge cases of a Meta sync run: cadence windows, token expiry boundaries, what goes to ``ops``, and an
empty window. The pipeline runs on dlt's dummy destination with fake SDK accounts; nothing leaves the box."""

from __future__ import annotations

from datetime import date
from pathlib import Path
from typing import Any

import dlt
import pytest

from omw.pacing import Decision, MetaPacer, PacerStop, StopReason
from omw.pipelines.meta_ads import live_tests, pacing_events, run
from omw.sources.meta_ads import CADENCES, cadence_window, check_token
from omw.sources.meta_ads.token import TokenExpiredError
from omw.sources.windows import Window
from tests.unit.meta_ads.conftest import ACCOUNT, FakeAccount, FakeJob


def _pipeline(tmp_path: Path) -> dlt.Pipeline:
    return dlt.pipeline(
        pipeline_name="meta_ads_edge",
        destination=dlt.destinations.dummy(completed_prob=1.0),
        dataset_name="meta_ads",
        pipelines_dir=str(tmp_path),
    )


def _run(tmp_path: Path, pacer: MetaPacer, today: date, **kwargs: Any) -> Any:
    return run(
        _pipeline(tmp_path),
        kwargs.pop("mode", "daily"),
        [ACCOUNT],
        today=today,
        pacer=pacer,
        apply_sql=False,
        record_ops=False,
        accounts={ACCOUNT: kwargs.pop("account", FakeAccount(pacer=pacer))},
        **kwargs,
    )


# ---- cadences --------------------------------------------------------------------------------------------


def test_windows_cross_month_year_and_leap_day_boundaries() -> None:
    assert cadence_window("daily", date(2028, 3, 1)) == Window(date(2028, 2, 23), date(2028, 2, 29))
    assert cadence_window("today", date(2027, 1, 1)) == Window(date(2026, 12, 31), date(2027, 1, 1))
    weekly = cadence_window("weekly", date(2027, 1, 1))
    assert weekly.end == date(2026, 12, 31) and weekly.days == CADENCES["weekly"] == 28


def test_every_cadence_spans_its_documented_days() -> None:
    for mode, days in CADENCES.items():
        assert cadence_window(mode, date(2026, 10, 4)).days == days


# ---- token expiry ----------------------------------------------------------------------------------------


def test_a_token_is_valid_through_its_expiry_day() -> None:
    today = date(2026, 10, 4)
    last_day = check_token(today, today)
    assert not last_day.expired and last_day.expiring and last_day.days_left == 0
    assert check_token("2026-10-03", today).event == "token_expired"


def test_the_warning_starts_exactly_warn_days_ahead() -> None:
    today = date(2026, 10, 4)
    assert check_token("2026-10-11", today).event == "token_expiring"  # 7 days
    assert check_token("2026-10-12", today).event is None  # 8 days
    assert check_token("", today).event is None and "not configured" in check_token("", today).detail


def test_an_expiring_token_still_syncs_and_leaves_an_event(tmp_path: Path, pacer: MetaPacer) -> None:
    result = _run(tmp_path, pacer, date(2026, 10, 4), token_expires_at="2026-10-06")
    assert result.counts["insights_campaigns"] == 6
    assert [(e.event, e.reason) for e in result.events] == [("token_expiring", "token")]


def test_an_expired_token_fails_before_any_api_call(tmp_path: Path, pacer: MetaPacer) -> None:
    account = FakeAccount(pacer=pacer)
    with pytest.raises(TokenExpiredError):
        _run(tmp_path, pacer, date(2026, 10, 4), token_expires_at="2026-10-03", account=account)
    assert account.currency_lookups == 0 and account.insight_params == [] and account.entity_calls == []


# ---- ops events ------------------------------------------------------------------------------------------


def test_a_run_that_neither_slept_nor_stopped_leaves_no_pacing_event() -> None:
    assert pacing_events("daily", [ACCOUNT], MetaPacer(sleep=lambda _: None), None) == []


def test_a_slowed_run_leaves_one_event_with_its_peak_and_sleep() -> None:
    pacer = MetaPacer(sleep=lambda _: None)
    pacer.apply(Decision(85.0, "x-app-usage:call_count", 12.0, tier="development_access"))
    pacer.apply(Decision(80.0, "x-app-usage:call_count", 3.0))
    (event,) = pacing_events("weekly", [ACCOUNT, "100000000000002"], pacer, None)
    assert event.event == "slowed" and event.utilisation == 85.0 and event.sleep_seconds == 15.0
    assert event.account_id == f"{ACCOUNT},100000000000002" and "tier development_access" in event.detail


def test_a_stop_after_sleeps_is_one_stopped_event_carrying_the_sleep() -> None:
    pacer = MetaPacer(sleep=lambda _: None)
    pacer.apply(Decision(85.0, "x-app-usage:call_count", 12.0))
    with pytest.raises(PacerStop):
        pacer.apply(Decision(97.0, "x-app-usage:call_count", 0.0, StopReason.UTILISATION, "at 97%"))
    events = pacing_events("daily", [ACCOUNT], pacer, pacer.stopped)
    assert [(e.event, e.reason, e.utilisation, e.sleep_seconds) for e in events] == [
        ("stopped", "utilisation", 97.0, 12.0)
    ]


def test_a_stop_on_the_first_day_still_reaches_ops_and_loads_no_insights(
    tmp_path: Path, pacer: MetaPacer
) -> None:
    account = FakeAccount(pacer=pacer, stop_on=date(2026, 9, 27))
    result = _run(tmp_path, pacer, date(2026, 10, 4), account=account)
    assert result.stopped is not None and result.counts.get("insights_campaigns", 0) == 0
    assert result.counts.get("sync_windows", 0) == 0
    assert [e.event for e in result.events] == ["stopped"]


def test_the_intraday_run_asks_yesterday_and_today(tmp_path: Path, pacer: MetaPacer) -> None:
    account = FakeAccount(pacer=pacer)
    result = _run(tmp_path, pacer, date(2026, 10, 3), mode="today", account=account)
    assert [p["time_range"]["since"] for p in account.insight_params] == ["2026-10-02", "2026-10-03"]
    assert result.counts["insights_campaigns"] == 4 and result.counts["sync_windows"] == 1


def test_a_daily_window_of_live_campaigns_with_no_insights_is_a_failure_not_a_sync(
    tmp_path: Path, pacer: MetaPacer
) -> None:
    """dlt-custom-source skill: a run that loads zero rows for a window that should have data is a failure,
    recorded in ``ops``; DESIGN.md §7: a silent empty pull fails the freshness check. The account has two
    ACTIVE campaigns, yet all seven days come back empty (a revoked permission, a wrong account id)."""
    result = _run(tmp_path, pacer, date(2026, 11, 8))  # 11-01..11-07: no insights fixture
    assert result.counts.get("campaigns", 0) == 2 and result.counts.get("insights_campaigns", 0) == 0
    assert result.counts.get("sync_windows", 0) == 0
    assert result.events != []


class SecondAccount(FakeAccount):
    """Another account, its campaigns live (``ACTIVE``) or all paused, with or without insights."""

    def __init__(self, account_id: str, live: bool, insights: bool, **kwargs: Any) -> None:
        super().__init__(account_id=account_id, **kwargs)
        self.live = live
        self.insights = insights

    def _entities(self, name: str, fields: Any, params: dict[str, Any]) -> Any:
        status = "ACTIVE" if self.live else "PAUSED"
        for row in super()._entities(name, fields, params):
            # Every id of this account is its own, the parent ids its rows point to as well.
            parents = {k: f"{row[k]}9" for k in ("campaign_id", "adset_id") if row.get(k)}
            yield {
                **row,
                **parents,
                "id": f"{row['id']}9",
                "account_id": self.account_id,
                "effective_status": status,
            }

    def get_insights(self, params: dict[str, Any], is_async: bool = False) -> Any:
        job = super().get_insights(params, is_async)
        return job if self.insights else FakeJob([])


IDLE = "100000000000002"


def _run_accounts(tmp_path: Path, pacer: MetaPacer, accounts: dict[str, Any], **kwargs: Any) -> Any:
    return run(
        _pipeline(tmp_path),
        "daily",
        list(accounts),
        today=date(2026, 10, 4),
        pacer=pacer,
        apply_sql=False,
        record_ops=False,
        accounts=accounts,
        **kwargs,
    )


def test_an_account_with_no_live_campaign_and_no_spend_is_still_a_sync(
    tmp_path: Path, pacer: MetaPacer
) -> None:
    """Every campaign of the account is paused: a window with no insights is the right answer, not a failed
    pull. The run is a sync, and the account cannot hold back the sync log of the others."""
    idle = SecondAccount(IDLE, live=False, insights=False, pacer=pacer)
    result = _run_accounts(tmp_path, pacer, {ACCOUNT: FakeAccount(pacer=pacer), IDLE: idle})
    assert result.ok and result.empty == []
    assert result.counts["insights_campaigns"] == 6 and result.counts["sync_windows"] == 2
    assert [e.event for e in result.events if e.event == "empty_window"] == []


def test_an_account_with_live_campaigns_and_no_insights_fails_beside_an_idle_one(
    tmp_path: Path, pacer: MetaPacer
) -> None:
    live = SecondAccount(IDLE, live=True, insights=False, pacer=pacer)
    idle = SecondAccount("100000000000003", live=False, insights=False, pacer=pacer)
    accounts = {ACCOUNT: FakeAccount(pacer=pacer), IDLE: live, idle.account_id: idle}
    result = _run_accounts(tmp_path, pacer, accounts)
    assert not result.ok and result.empty == [IDLE]
    assert result.counts.get("sync_windows", 0) == 0
    assert [(e.event, e.account_id) for e in result.events] == [("empty_window", IDLE)]


def test_without_the_campaigns_every_account_must_load_insights(tmp_path: Path, pacer: MetaPacer) -> None:
    """A run that does not pull the campaigns cannot tell an idle account from a failed pull: it fails."""
    idle = SecondAccount(IDLE, live=False, insights=False, pacer=pacer)
    accounts = {ACCOUNT: FakeAccount(pacer=pacer), IDLE: idle}
    result = _run_accounts(tmp_path, pacer, accounts, entities=["ad_sets", "ads"])
    assert not result.ok and result.empty == [IDLE] and result.counts.get("sync_windows", 0) == 0


class ScheduledAccount(SecondAccount):
    """``SecondAccount`` with every campaign and ad set ``ACTIVE`` and some of their fields set: Meta keeps
    ``effective_status`` at ``ACTIVE`` after a campaign or an ad set has run its schedule."""

    def __init__(self, account_id: str, fields: dict[str, dict[str, str]], **kwargs: Any) -> None:
        super().__init__(account_id, live=True, insights=False, **kwargs)
        self.fields = fields

    def _entities(self, name: str, fields: Any, params: dict[str, Any]) -> Any:
        for row in super()._entities(name, fields, params):
            yield {**row, **self.fields.get(name, {})}


# The daily window of 2026-10-04 is 2026-09-27..2026-10-03.
@pytest.mark.parametrize(
    "fields",
    [
        {"campaigns": {"stop_time": "2026-09-20T23:59:00+0000"}},
        {"campaigns": {"stop_time": "2026-09-26T23:00:00-0700"}},
        {"campaigns": {"start_time": "2026-10-04T00:00:00+0000"}},
        {"ad_sets": {"end_time": "2026-09-01T00:00:00+0000"}},
        {"ad_sets": {"start_time": "2026-10-04T08:00:00+0200"}},
        {"ad_sets": {"effective_status": "PAUSED"}},
        {"ads": {"effective_status": "PAUSED"}},
        {"ads": {"effective_status": "DISAPPROVED"}},
    ],
    ids=[
        "campaigns-stopped",
        "campaigns-stopped-in-own-zone",
        "campaigns-not-started",
        "ad-sets-ended",
        "ad-sets-not-started",
        "ad-sets-paused",
        "ads-paused",
        "ads-disapproved",
    ],
)
def test_an_account_that_cannot_deliver_in_the_window_is_still_a_sync(
    tmp_path: Path, pacer: MetaPacer, fields: dict[str, dict[str, str]]
) -> None:
    """Every campaign reads ``ACTIVE``, yet none could deliver in the window: the campaigns stopped before it
    or start after it, or every ad set ended before it, starts after it or is paused, or every ad is paused
    or disapproved under live parents. No insights is the right answer, and the account holds back no one's
    sync log."""
    idle = ScheduledAccount(IDLE, fields, pacer=pacer)
    result = _run_accounts(tmp_path, pacer, {ACCOUNT: FakeAccount(pacer=pacer), IDLE: idle})
    assert result.ok and result.empty == []
    assert result.counts["insights_campaigns"] == 6 and result.counts["sync_windows"] == 2
    assert [e.event for e in result.events if e.event == "empty_window"] == []


@pytest.mark.parametrize(
    "fields",
    [
        {"campaigns": {"stop_time": "2026-09-27T00:00:00+0000"}},
        {"campaigns": {"start_time": "2026-10-03T23:00:00+0000", "stop_time": "2026-12-31T00:00:00+0000"}},
        {"ad_sets": {"end_time": "2026-10-01T12:00:00+0000"}},
        {"campaigns": {"stop_time": "not a time"}},
    ],
    ids=["stopped-on-the-first-day", "started-on-the-last-day", "ad-sets-ended-in-the-window", "unreadable"],
)
def test_an_account_whose_schedule_reaches_into_the_window_must_load_insights(
    tmp_path: Path, pacer: MetaPacer, fields: dict[str, dict[str, str]]
) -> None:
    """A schedule that touches the window, or one that cannot be read, keeps the account live: its empty
    window is a failed pull."""
    live = ScheduledAccount(IDLE, fields, pacer=pacer)
    result = _run_accounts(tmp_path, pacer, {ACCOUNT: FakeAccount(pacer=pacer), IDLE: live})
    assert not result.ok and result.empty == [IDLE] and result.counts.get("sync_windows", 0) == 0


def test_without_the_ad_sets_the_campaigns_decide(tmp_path: Path, pacer: MetaPacer) -> None:
    """A run that pulls the campaigns but not the ad sets judges the campaigns alone: ad sets that ended
    are not seen, and the account must load insights."""
    ended = ScheduledAccount(IDLE, {"ad_sets": {"end_time": "2026-09-01T00:00:00+0000"}}, pacer=pacer)
    accounts = {ACCOUNT: FakeAccount(pacer=pacer), IDLE: ended}
    result = _run_accounts(tmp_path, pacer, accounts, entities=["campaigns", "ads"])
    assert not result.ok and result.empty == [IDLE] and result.counts.get("sync_windows", 0) == 0


def test_without_the_ads_the_campaigns_and_ad_sets_decide(tmp_path: Path, pacer: MetaPacer) -> None:
    """A run that pulls the campaigns and ad sets but not the ads judges those alone: paused ads are not
    seen, and the account must load insights."""
    paused = ScheduledAccount(IDLE, {"ads": {"effective_status": "PAUSED"}}, pacer=pacer)
    accounts = {ACCOUNT: FakeAccount(pacer=pacer), IDLE: paused}
    result = _run_accounts(tmp_path, pacer, accounts, entities=["campaigns", "ad_sets"])
    assert not result.ok and result.empty == [IDLE] and result.counts.get("sync_windows", 0) == 0


def test_the_ads_gate_only_a_run_that_pulls_the_campaigns_too() -> None:
    window = cadence_window("daily", date(2026, 10, 4))
    assert set(live_tests({"campaigns", "ad_sets", "ads"}, window)) == {"campaigns", "ad_sets", "ads"}
    assert set(live_tests({"campaigns", "ad_sets"}, window)) == {"campaigns", "ad_sets"}
    assert set(live_tests({"ad_sets", "ads"}, window)) == {"campaigns"}
    tests = live_tests({"campaigns", "ads"}, window)
    assert tests["ads"]({"effective_status": "ACTIVE"})
    assert not tests["ads"]({"effective_status": "ADSET_PAUSED"})
