"""Freshness counts the daily and weekly runs; ``intraday_freshness`` judges the hourly ones."""

from __future__ import annotations

from datetime import datetime, timedelta

from omw.checks.freshness import (
    INTRADAY_SOURCES,
    intraday_freshness_checks,
    last_intraday_sql,
    last_sync_sql,
)
from tests.unit.checks.conftest import FakeWarehouse

NOW = datetime(2026, 11, 28, 12, 0)


def test_the_hourly_runs_never_keep_a_source_fresh() -> None:
    for source in INTRADAY_SOURCES:
        assert last_sync_sql(source).endswith("WHERE mode != 'today'"), source
        assert last_intraday_sql(source).endswith("WHERE mode = 'today'"), source
    assert "WHERE" not in last_sync_sql("twenty")  # one incremental job, no today mode
    assert "WHERE" not in last_sync_sql("linkedin_ads")


def test_intraday_freshness_against_its_budget() -> None:
    warehouse = FakeWarehouse({"raw.meta_ads___sync_windows", "raw.ga4___sync_windows"})
    warehouse.when("raw.meta_ads___sync_windows WHERE mode = 'today'", [[NOW - timedelta(hours=1), 30]])
    warehouse.when("raw.ga4___sync_windows WHERE mode = 'today'", [[NOW - timedelta(hours=5), 30]])
    budgets = {"meta_ads": 3.0, "ga4": 3.0, "stripe": 3.0}
    results = intraday_freshness_checks(warehouse, NOW, budgets, warehouse.objects)
    assert [(r.source, r.check, r.report, r.status) for r in results] == [
        ("meta_ads", "intraday_freshness", "today", "pass"),
        ("ga4", "intraday_freshness", "today", "fail"),
        ("stripe", "intraday_freshness", "today", "fail"),  # no sync log at all
    ]
    assert results[1].detail == "last hourly sync 5.0h ago, budget 3h"
    assert results[2].detail == "no hourly sync logged yet"
