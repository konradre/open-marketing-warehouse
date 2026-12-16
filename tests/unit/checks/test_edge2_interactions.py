"""Round-2 edge cases: how the checks meet the runner's source filter, the scheduler, the metric layer's
caveats and the ``ops`` views the agent reads. Round 1 covered each check on its own; these cover the seams.
"""

from __future__ import annotations

import re
from datetime import datetime, timedelta

import pytest

from omw.checks import OVERCOUNT_RULES, ROWCOUNT_RULES, Status, run_checks
from omw.checks.freshness import INTRADAY_CHECK, INTRADAY_SOURCES
from omw.checks.runner import OPS_SQL
from omw.metrics import runner as metrics_runner
from omw.metrics.schema import load_catalog
from omw.pipelines.marts import statements
from omw.scheduler import jobs as scheduler_jobs
from tests.unit.checks.conftest import FakeWarehouse, Result

NOW = datetime(2026, 11, 18, 6, 0)
GA4_LOG = "raw.ga4___sync_windows"
GA4_FRESH = [[NOW - timedelta(hours=2), 3]]


class BrokenViewWarehouse(FakeWarehouse):
    """A warehouse where every query naming ``broken`` raises, as ClickHouse does for a view whose
    underlying table was dropped or whose definition no longer compiles."""

    def __init__(self, objects: set[str], broken: str) -> None:
        super().__init__(objects)
        self.broken = broken

    def query(self, sql: str) -> Result:
        if self.broken in sql and "FROM system.tables" not in sql:
            self.queries.append(sql)
            raise RuntimeError(f"Code: 60. DB::Exception: Unknown table expression identifier {self.broken}")
        return super().query(sql)


# --- the source filter ------------------------------------------------------------------------------------


@pytest.mark.xfail(
    strict=True,
    reason="BUG: run_checks treats an empty `sources` set as 'no filter' (`if sources:`), so a deployment "
    "whose jobs are all off gets every loaded view checked and, without configured budgets, seven "
    "'never synced' freshness failures",
)
@pytest.mark.parametrize("budgets", [None, {}])
def test_an_empty_source_set_checks_nothing(budgets: dict[str, float] | None) -> None:
    """``checked_sources`` returns an empty set when every job is ``off``; README: "A source whose jobs are
    all off is left out of the checks". The sweep passes that set straight to ``run_checks``."""
    warehouse = FakeWarehouse({GA4_LOG, "marts.ga4_core"})
    warehouse.when(GA4_LOG, GA4_FRESH)
    warehouse.when("marts.ga4_core", [[0, 120]])  # a collapse that would fail if it were checked
    run = run_checks(warehouse, NOW, budgets, sources=set(), expiries={})
    assert run.results == [] and run.ok
    assert warehouse.inserted == []


def test_checked_sources_yields_an_empty_set_when_every_job_is_off() -> None:
    """The scheduler side of the seam above: an all-``off`` plan really does hand ``run_checks`` ``set()``."""
    budgets, sources = scheduler_jobs.checked_sources({"ga4": 30.0}, plan=[])
    assert (budgets, sources) == ({}, set())
    budgets, sources = scheduler_jobs.checked_sources(None, plan=[])
    assert (budgets, sources) == (None, set())


@pytest.mark.xfail(
    strict=True,
    reason="BUG: run_checks queries every source's views and filters by `sources` only afterwards, so one "
    "broken view of another source makes the post-sync checks of every synced source raise",
)
def test_a_broken_view_of_another_source_does_not_stop_this_sources_checks() -> None:
    """DESIGN.md §7: "the checks of a source after every sync of it". After a GA4 sync only GA4 is checked,
    so a Meta view that errors must not take GA4's verdicts down with it (``run_job`` would then record the
    GA4 sync as CHECK_FAILED and write no GA4 verdict at all, leaving ``ops.freshness`` stale)."""
    objects = {GA4_LOG, "marts.ga4_core", "marts.meta_ads_campaigns", "marts.meta_ads_ads"}
    warehouse = BrokenViewWarehouse(objects, broken="marts.meta_ads_ads")
    warehouse.when(GA4_LOG, GA4_FRESH)
    warehouse.when("marts.ga4_core", [[70, 70]])
    warehouse.when("marts.meta_ads_campaigns", [[70, 70]])
    run = run_checks(warehouse, NOW, {"ga4": 30.0}, sources={"ga4"})
    assert {(r.source, r.check) for r in run.results} == {("ga4", "freshness"), ("ga4", "rowcount")}
    assert run.ok
    ((_table, rows, _columns),) = warehouse.inserted
    assert {row[1] for row in rows} == {"ga4"}


def test_a_source_filter_keeps_every_check_kind_of_that_source() -> None:
    """One source, all five check kinds at once: the filter must not drop any of them."""
    objects = {"raw.meta_ads___sync_windows", "marts.meta_ads_campaigns", "marts.meta_ads_ads", GA4_LOG}
    warehouse = FakeWarehouse(objects)
    warehouse.when("WHERE mode = 'today'", [[NOW - timedelta(hours=1), 9]])
    warehouse.when("___sync_windows", GA4_FRESH)
    warehouse.when("marts.meta_ads_ads", [[12, 0, 0.9, 0, 0.95]])
    warehouse.when("marts.meta_ads_campaigns", [[70, 70]])
    run = run_checks(
        warehouse,
        NOW,
        {"meta_ads": 30.0, "ga4": 30.0},
        sources={"meta_ads"},
        write=False,
        expiries={"meta_ads": "2026-11-25", "ga4": "2026-11-20"},
        intraday={"meta_ads": 3.0},
    )
    assert sorted((r.check, r.report, r.status) for r in run.results) == [
        ("expiry", "token", Status.WARN),
        ("freshness", "sync", Status.PASS),
        ("intraday_freshness", "today", Status.PASS),
        ("overcount", "ads", Status.PASS),
        ("rowcount", "campaigns", Status.PASS),
    ]


def test_a_run_with_no_budgets_and_nothing_loaded_is_empty_and_writes_nothing() -> None:
    """Regression of the round-1 fix (an empty budget map is kept, not replaced by the defaults), seen
    through the runner the scheduler calls."""
    warehouse = FakeWarehouse()
    run = run_checks(warehouse, NOW, {}, expiries={})
    assert run.results == [] and run.ok and run.summary() == "0 pass, 0 warn, 0 fail"
    assert warehouse.inserted == []
    assert [q for q in warehouse.queries if "system.tables" not in q] == []


# --- verdict keys and the metric layer ------------------------------------------------------------------


def test_every_check_writes_a_distinct_verdict_key() -> None:
    """``ops.check_verdicts`` keeps one row per (source, check, report): two rules sharing a key would have
    one verdict silently hide the other."""
    keys = [(r.source, "overcount", r.report) for r in OVERCOUNT_RULES]
    keys += [(r.source, "rowcount", r.report) for r in ROWCOUNT_RULES]
    assert len(keys) == len(set(keys))


def test_every_rule_report_is_a_catalog_report_on_the_same_view() -> None:
    """The metric layer turns a verdict into a caveat only when its (source, report) is a report the plan
    used. A rule whose report name the catalog does not know would never reach an answer."""
    reports = {(r.source, r.name): r.view for r in load_catalog().reports.values()}
    for rule in OVERCOUNT_RULES:
        assert reports.get((rule.source, rule.report)) == rule.breakdown, rule
    for row_rule in ROWCOUNT_RULES:
        assert reports.get((row_rule.source, row_rule.report)) == row_rule.view, row_rule


def test_the_check_names_the_metric_layer_reads_are_the_ones_the_checks_write() -> None:
    assert metrics_runner.INTRADAY_CHECK == INTRADAY_CHECK


def test_the_intraday_sources_agree_with_the_scheduled_today_jobs() -> None:
    """Freshness leaves out ``mode = 'today'`` runs only for the sources the checks call intraday. A source
    with a scheduled today job missing here would stay fresh on its hourly runs alone."""
    assert set(scheduler_jobs.INTRADAY_SOURCES) == set(INTRADAY_SOURCES)


# --- the ops views the agent reads ----------------------------------------------------------------------


def _ops_statement(name: str) -> str:
    (statement,) = [s for s in statements(OPS_SQL.read_text()) if f"VIEW {name} (" in s]
    return statement


def test_the_agents_freshness_view_never_shows_an_hourly_verdict() -> None:
    """``ops.freshness`` is "the last successful sync within its budget"; an ``intraday_freshness`` pass
    must not stand in for a failing daily freshness verdict of the same source."""
    view = _ops_statement("ops.freshness")
    assert re.search(r"WHERE check = 'freshness'\s", view)
    assert "LIKE" not in view and "intraday" not in view.split("AS\nSELECT", 1)[1]


def test_the_verdicts_view_keeps_one_row_per_check_key() -> None:
    view = _ops_statement("ops.check_verdicts")
    assert "GROUP BY source, check, report" in view
    for column in ("status", "observed", "expected", "detail"):
        assert f"argMax({column}, checked_at)" in view, column
