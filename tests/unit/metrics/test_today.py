"""An answer whose window reaches today says the day is not over; a failing hourly sync is a caveat then."""

from __future__ import annotations

from datetime import date
from typing import Any

from omw.metrics import Catalog, MetricRequest, TimeRange, compile_request
from omw.metrics.runner import verdict_caveats

TODAY = date(2026, 11, 28)


def _plan(catalog: Catalog, time_range: Any) -> Any:
    request = MetricRequest(metrics=["meta_spend"], filters={"currency": "USD"}, time_range=time_range)
    return compile_request(catalog, request, TODAY)


def test_today_is_not_over(catalog: Catalog) -> None:
    for time_range in ("today", "month_to_date", TimeRange(start=date(2026, 11, 20), end=TODAY)):
        plan = _plan(catalog, time_range)
        assert plan.reaches_today, time_range
        assert any(f"{TODAY} is not over" in caveat for caveat in plan.caveats), time_range


def test_settled_days_carry_no_today_caveat(catalog: Catalog) -> None:
    plan = _plan(catalog, "last_7_days")  # ends yesterday
    assert not plan.reaches_today
    assert not any("is not over" in caveat for caveat in plan.caveats)


def test_a_failing_hourly_sync_is_disclosed_only_for_today(catalog: Catalog) -> None:
    row = ["meta_ads", "intraday_freshness", "today", "fail", "last hourly sync 5.0h ago, budget 3h"]

    def execute(_sql: str) -> tuple[list[str], list[list[Any]]]:
        return ["source", "check", "report", "status", "detail"], [row]

    today = verdict_caveats(_plan(catalog, "today"), execute)
    assert today == [
        "meta_ads hourly sync check fail: last hourly sync 5.0h ago, budget 3h; today's numbers may be stale"
    ]
    assert verdict_caveats(_plan(catalog, "last_7_days"), execute) == []
