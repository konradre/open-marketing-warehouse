"""Edge cases of a Meta sync run: cadence windows, token expiry boundaries, what goes to ``ops``, and an
empty window. The pipeline runs on dlt's dummy destination with fake SDK accounts; nothing leaves the box."""

from __future__ import annotations

from datetime import date
from pathlib import Path
from typing import Any

import dlt
import pytest

from omw.pacing import Decision, MetaPacer, PacerStop, StopReason
from omw.pipelines.meta_ads import pacing_events, run
from omw.sources.meta_ads import CADENCES, cadence_window, check_token
from omw.sources.meta_ads.token import TokenExpiredError
from omw.sources.windows import Window
from tests.unit.meta_ads.conftest import ACCOUNT, FakeAccount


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


@pytest.mark.xfail(
    strict=True,
    reason="BUG: the Meta daily run logs a sync for a window that loaded no insights row (no require_rows)",
)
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
