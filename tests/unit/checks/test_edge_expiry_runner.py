"""Edge cases of the expiry check, the result rows, the runner and the ops SQL the agent reads."""

from __future__ import annotations

import re
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

import pytest

from omw.checks import DEFAULT_BUDGET_HOURS, Status, run_checks, write_results
from omw.checks.expiry import VERSION_WARN_DAYS, expiry_checks, read_warn_days
from omw.checks.results import CHECK_RESULTS, CheckResult
from omw.checks.runner import OPS_SQL, CheckRun, apply_ops_sql, existing_objects
from omw.pipelines.marts import statements
from tests.unit.checks.conftest import FakeWarehouse

TODAY = date(2026, 11, 18)
NOW = datetime(2026, 11, 18, 6, 0)
GA4_LOG = "raw.ga4___sync_windows"


# --- expiry ---------------------------------------------------------------------------------------------


def test_an_expiry_given_as_a_datetime_is_judged_by_its_day() -> None:
    (result,) = expiry_checks({"ga4": datetime(2026, 12, 1, 9, 30)}, TODAY)
    assert (result.status, result.observed) == (Status.WARN, 13.0)
    assert "expires on 2026-12-01 (in 13 days)" in result.detail


def test_a_datetime_expiry_late_on_its_last_day_still_warns_and_the_day_after_fails() -> None:
    (last_day,) = expiry_checks({"ga4": datetime(2026, 11, 18, 23, 59)}, TODAY)
    (gone,) = expiry_checks({"ga4": datetime(2026, 11, 17, 23, 59)}, TODAY)
    assert (last_day.status, last_day.observed) == (Status.WARN, 0.0)
    assert (gone.status, gone.observed) == (Status.FAIL, -1.0)
    assert "expired on 2026-11-17 (1 days ago)" in gone.detail


def test_an_aware_datetime_expiry_is_judged_by_its_utc_day() -> None:
    """01:00 in Perth on 2 December is 17:00 UTC on 1 December, the day the runner judges by."""
    perth = timezone(timedelta(hours=8))
    (result,) = expiry_checks({"ga4": datetime(2026, 12, 2, 1, 0, tzinfo=perth)}, TODAY)
    assert (result.status, result.observed) == (Status.WARN, 13.0)
    assert "expires on 2026-12-01 (in 13 days)" in result.detail


def test_a_datetime_today_is_judged_by_its_day_for_tokens_and_the_linkedin_version() -> None:
    def verdicts(results: list[CheckResult]) -> list[tuple[object, ...]]:
        return [(r.report, r.status, r.observed, r.expected, r.detail) for r in results]

    from_datetimes = expiry_checks(
        {"linkedin_ads": datetime(2026, 12, 1, 9, 30)}, NOW, linkedin_version="202610"
    )
    from_days = expiry_checks({"linkedin_ads": date(2026, 12, 1)}, TODAY, linkedin_version="202610")
    assert verdicts(from_datetimes) == verdicts(from_days)
    assert [r.report for r in from_datetimes] == ["token", "api_version"] and from_datetimes[
        0
    ].observed == 13.0


def test_a_padded_iso_date_is_read_and_an_iso_datetime_string_fails_loudly() -> None:
    (padded,) = expiry_checks({"stripe": "  2027-02-01\n"}, TODAY)
    assert (padded.status, padded.observed) == (Status.PASS, 75.0)
    (odd,) = expiry_checks({"stripe": "01/02/2027"}, TODAY)
    assert odd.status is Status.FAIL and "as an ISO date (YYYY-MM-DD)" in odd.detail


def test_a_source_without_a_named_credential_is_called_a_credential() -> None:
    (result,) = expiry_checks({"hubspot": "2026-11-20"}, TODAY)
    assert result.source == "hubspot" and result.status is Status.WARN
    assert result.detail.startswith("the credential expires on 2026-11-20 (in 2 days)")
    assert result.detail.endswith("update sources.hubspot.token_expires_at")


def test_a_zero_day_warning_still_warns_on_the_last_valid_day() -> None:
    (last_day,) = expiry_checks({"ga4": TODAY}, TODAY, warn_days=0)
    (tomorrow,) = expiry_checks({"ga4": TODAY + timedelta(days=1)}, TODAY, warn_days=0)
    (yesterday,) = expiry_checks({"ga4": TODAY - timedelta(days=1)}, TODAY, warn_days=0)
    assert (last_day.status, tomorrow.status, yesterday.status) == (Status.WARN, Status.PASS, Status.FAIL)


def test_a_configured_zero_warning_window_is_kept(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("CHECKS__EXPIRY_WARN_DAYS", "0")
    assert read_warn_days() == 0


def test_a_negative_warning_window_still_warns_on_the_last_valid_day(monkeypatch: pytest.MonkeyPatch) -> None:
    """DESIGN §7: a credential warns ahead of its end date. A negative window would warn on no day at all."""
    monkeypatch.setenv("CHECKS__EXPIRY_WARN_DAYS", "-1")
    assert read_warn_days() == 0


def test_the_warning_window_defaults_to_14_days(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("CHECKS__EXPIRY_WARN_DAYS", raising=False)
    assert read_warn_days() == 14


def test_linkedin_version_row_carries_its_own_warning_window() -> None:
    token, version = expiry_checks(
        {"linkedin_ads": "2027-01-01"}, TODAY, warn_days=30, linkedin_version="202610"
    )
    assert (token.expected, version.expected) == (30.0, float(VERSION_WARN_DAYS))
    assert expiry_checks({}, TODAY) == []
    assert [r.report for r in expiry_checks({"ga4": None, "linkedin_ads": ""}, TODAY)] == ["api_version"]


# --- result rows ----------------------------------------------------------------------------------------


def test_writing_no_results_inserts_nothing() -> None:
    warehouse = FakeWarehouse()
    assert write_results(warehouse, []) == 0 and warehouse.inserted == []


def test_results_go_to_ops_in_one_batch_with_the_status_as_text() -> None:
    warehouse = FakeWarehouse()
    results = [
        CheckResult("ga4", "freshness", "sync", Status.FAIL, 99.0, 30.0, "stale", NOW),
        CheckResult("ga4", "rowcount", "core", Status.WARN, 40.0, 10.0, "swing", NOW),
    ]
    assert write_results(warehouse, results) == 2
    ((table, rows, _columns),) = warehouse.inserted
    assert table == CHECK_RESULTS == "ops.check_results"
    assert [row[4] for row in rows] == ["fail", "warn"] and all(type(row[4]) is str for row in rows)
    assert [r.failed for r in results] == [True, False]


# --- runner ---------------------------------------------------------------------------------------------


def test_an_empty_run_is_ok_and_a_warning_alone_does_not_fail_it() -> None:
    assert CheckRun().ok and CheckRun().summary() == "0 pass, 0 warn, 0 fail"
    warned = CheckRun([CheckResult("ga4", "rowcount", "core", Status.WARN, 40, 10, "swing")])
    assert warned.ok and warned.failed == [] and len(warned.warned) == 1
    assert warned.summary() == "0 pass, 1 warn, 0 fail"


def test_a_run_whose_results_are_all_filtered_out_writes_nothing() -> None:
    warehouse = FakeWarehouse({GA4_LOG})
    warehouse.when(GA4_LOG, [[NOW, 1]])
    run = run_checks(warehouse, NOW, {"ga4": 30.0}, sources={"stripe"})
    assert run.results == [] and run.ok and warehouse.inserted == []


def test_a_collapse_to_zero_rows_is_written_to_ops_as_a_failure() -> None:
    """A window that should have data but loaded none is a failure recorded in ``ops``, not a quiet pass."""
    warehouse = FakeWarehouse({GA4_LOG, "marts.ga4_core"})
    warehouse.when(GA4_LOG, [[NOW - timedelta(hours=2), 3]])
    warehouse.when("marts.ga4_core", [[0, 120]])
    run = run_checks(warehouse, NOW, {"ga4": 30.0})
    assert not run.ok and [(r.check, r.report) for r in run.failed] == [("rowcount", "core")]
    ((_table, rows, _columns),) = warehouse.inserted
    assert ["ga4", "rowcount", "core", "fail", 0.0, 120.0] in [row[1:7] for row in rows]


def test_a_rerun_gives_the_same_verdicts_and_appends_one_batch_each() -> None:
    warehouse = FakeWarehouse({GA4_LOG, "marts.ga4_core", "marts.ga4_channels"})
    warehouse.when(GA4_LOG, [[NOW - timedelta(hours=2), 3]])
    warehouse.when("marts.ga4_channels", [[30, 0, 1.0, 0, 0.98]])
    warehouse.when("marts.ga4_core", [[70, 70]])

    def verdicts(run: CheckRun) -> list[tuple[object, ...]]:
        return [
            (r.source, r.check, r.report, r.status, r.observed, r.expected, r.detail) for r in run.results
        ]

    first = run_checks(warehouse, NOW, {"ga4": 30.0}, expiries={"ga4": "2027-06-01"})
    second = run_checks(warehouse, NOW, {"ga4": 30.0}, expiries={"ga4": "2027-06-01"})
    assert verdicts(first) == verdicts(second) and len(first.results) == 4
    assert [len(rows) for _table, rows, _columns in warehouse.inserted] == [4, 4]


def test_the_report_day_is_the_utc_day_of_an_aware_now() -> None:
    """01:00 in Perth on 5 October is 17:00 UTC on 4 October: the windows end on 3 October, and freshness
    is measured from the same instant."""
    warehouse = FakeWarehouse({GA4_LOG, "marts.ga4_core"})
    warehouse.when(GA4_LOG, [[datetime(2026, 10, 4, 15, 0), 1]])
    warehouse.when("marts.ga4_core", [[7, 7]])
    now = datetime(2026, 10, 5, 1, 0, tzinfo=timezone(timedelta(hours=8)))
    run = run_checks(warehouse, now, {"ga4": 30.0}, write=False)
    by_check = {r.check: r for r in run.results}
    assert by_check["freshness"].observed == 2.0
    (rowcount_sql,) = [q for q in warehouse.queries if "marts.ga4_core" in q]
    assert "countIf(date BETWEEN '2026-09-27' AND '2026-10-03') AS current_rows" in rowcount_sql


def test_the_source_filter_also_drops_other_sources_expiry_and_intraday_rows() -> None:
    warehouse = FakeWarehouse({GA4_LOG, "raw.stripe___sync_windows"})
    warehouse.when("WHERE mode = 'today'", [[NOW - timedelta(hours=1), 9]])
    warehouse.when("___sync_windows", [[NOW - timedelta(hours=2), 3]])
    run = run_checks(
        warehouse,
        NOW,
        {"ga4": 30.0, "stripe": 30.0},
        sources={"stripe"},
        write=False,
        expiries={"ga4": "2026-11-01", "stripe": "2027-06-01"},
        intraday={"ga4": 3.0, "stripe": 3.0},
    )
    assert {r.source for r in run.results} == {"stripe"}
    assert {r.check for r in run.results} == {"freshness", "intraday_freshness", "expiry"}


def test_existing_objects_and_the_ops_sql_applied_statement_by_statement(tmp_path: Path) -> None:
    warehouse = FakeWarehouse({"raw.ga4___sync_windows", "marts.ga4_core", "ops.check_results"})
    assert existing_objects(warehouse) == warehouse.objects
    assert "WHERE database IN ('raw', 'marts', 'ops')" in warehouse.queries[0]
    sql_file = tmp_path / "ops.sql"
    sql_file.write_text("-- header\nCREATE TABLE a (x UInt8) ENGINE = Memory;\n\nSELECT 1;\n")
    assert apply_ops_sql(warehouse, sql_file) == 2
    assert warehouse.commands == ["CREATE TABLE a (x UInt8) ENGINE = Memory", "SELECT 1"]


def test_the_ops_comments_name_every_value_the_checks_write() -> None:
    """The agent reads column comments to learn what a value means (clickhouse-agent-query-safety)."""
    checks = ("overcount", "freshness", "rowcount", "expiry", "intraday_freshness")
    for statement in statements(OPS_SQL.read_text()):
        comments = dict(re.findall(r"^\s+(\w+) [\w()]+ COMMENT '([^']*)'", statement, re.MULTILINE))
        if "check" in comments:
            assert all(name in comments["check"] for name in checks), comments["check"]
            assert "today" in comments["report"], comments["report"]
        if ":" in comments["source"]:  # a comment that enumerates the sources must name them all
            assert all(source in comments["source"] for source in DEFAULT_BUDGET_HOURS), comments["source"]
