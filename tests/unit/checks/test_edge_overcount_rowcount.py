"""Edge cases of the over-count and row-count checks (DESIGN.md §4, §7).

A breakdown grain may undercount ``core`` but never overcount it by more than the tolerance; the row-count
check compares two contiguous, non-overlapping windows that end yesterday.
"""

from __future__ import annotations

import re
from datetime import date, timedelta
from pathlib import Path

import pytest

from omw.checks import OVERCOUNT_RULES, ROWCOUNT_RULES, Status, overcount_checks, rowcount_checks
from omw.checks.overcount import OvercountRule, overcount_sql
from omw.checks.rowcount import MAX_RATIO, MIN_RATIO, RowcountRule, rowcount_sql
from tests.unit.checks.conftest import FakeWarehouse

TODAY = date(2027, 1, 10)
SQL_DIR = Path(__file__).resolve().parents[3] / "sql"
RULE = OvercountRule(
    "ga4",
    "marts.ga4_core",
    "marts.ga4_channels",
    "channels",
    ("property_id", "date"),
    ("sessions", "new_users"),
)
CORE = RowcountRule("ga4", "marts.ga4_core", "core")


def view_columns() -> dict[str, list[str]]:
    """``marts.<view>`` -> its declared columns, from every committed SQL file."""
    views: dict[str, list[str]] = {}
    pattern = re.compile(r"CREATE OR REPLACE VIEW (marts\.\w+) \((.*?)\n\) DEFINER", re.DOTALL)
    for sql_file in sorted(SQL_DIR.glob("*.sql")):
        for name, body in pattern.findall(sql_file.read_text()):
            views[name] = re.findall(r"^\s+(\w+) \w", body, re.MULTILINE)
    return views


def window(sql: str, alias: str) -> tuple[date, date]:
    (start, end) = re.findall(rf"BETWEEN '([\d-]+)' AND '([\d-]+)'\) AS {alias}", sql)[0]
    return date.fromisoformat(start), date.fromisoformat(end)


# --- over-count -----------------------------------------------------------------------------------------


def test_every_overcount_rule_names_columns_both_views_declare() -> None:
    """A key or measure missing from a view turns the check into a ClickHouse error at run time."""
    views = view_columns()
    for rule in OVERCOUNT_RULES:
        for view in (rule.core, rule.breakdown):
            assert view in views, view
            missing = set(rule.keys + rule.measures) - set(views[view])
            assert not missing, (view, missing)


def test_google_ads_overcount_compares_integer_micros_not_a_converted_amount() -> None:
    for rule in OVERCOUNT_RULES:
        if rule.source == "google_ads":
            assert rule.measures[0] == "cost_micros", rule.report


def test_a_custom_tolerance_reaches_the_sql_the_bound_and_the_detail(warehouse: FakeWarehouse) -> None:
    sql = overcount_sql(RULE, TODAY, tolerance=0.05)
    assert "countIf(breakdown_sessions > core_sessions * 1.05) AS violations_sessions" in sql
    assert "countIf(breakdown_new_users > core_new_users * 1.05) AS violations_new_users" in sql
    warehouse.when("marts.ga4_channels", [[10, 0, 1.04, 1, 1.2]])
    (result,) = overcount_checks(warehouse, TODAY, (RULE,), tolerance=0.05)
    assert (result.status, result.expected, result.observed) == (Status.FAIL, 1.05, 1.2)
    assert result.detail == "1 of 10 groups exceed core by more than 5% on new_users"


@pytest.mark.xfail(
    strict=True, reason="BUG: the detail rounds the tolerance to whole percent; 0.1% reads as 'more than 0%'"
)
def test_the_detail_states_a_sub_percent_tolerance_faithfully(warehouse: FakeWarehouse) -> None:
    warehouse.when("marts.ga4_channels", [[10, 2, 1.002, 0, 1.0]])
    (result,) = overcount_checks(warehouse, TODAY, (RULE,), tolerance=0.001)
    assert result.status is Status.FAIL and result.expected == 1.001
    assert result.detail == "2 of 10 groups exceed core by more than 0.1% on sessions"


def test_the_window_crosses_a_year_and_filters_both_views_alike() -> None:
    sql = overcount_sql(RULE, TODAY - timedelta(days=28))
    assert sql.count("WHERE date >= '2026-12-13'") == 2
    warehouse = FakeWarehouse()
    warehouse.when("marts.ga4_channels", [[5, 0, 1.0, 0, 1.0]])
    overcount_checks(warehouse, TODAY, (RULE,), window_days=7)
    assert warehouse.queries[0].count("WHERE date >= '2027-01-03'") == 2


def test_groups_whose_core_is_zero_have_no_ratio_and_pass_without_violations(
    warehouse: FakeWarehouse,
) -> None:
    """``nullIf(core, 0)`` leaves the ratio NULL on an all-zero day; that is neither a crash nor a fail."""
    warehouse.when("marts.ga4_channels", [[4, 0, None, 0, None]])
    (result,) = overcount_checks(warehouse, TODAY, (RULE,))
    assert (result.status, result.observed) == (Status.PASS, 0.0)


def test_a_breakdown_group_core_lacks_is_counted_from_the_breakdown_side() -> None:
    """Groups come from the breakdown joined to core, so a breakdown row with no core row is still compared
    (against a core of 0) instead of vanishing from an inner join."""
    sql = overcount_sql(RULE, TODAY)
    assert "FROM breakdown LEFT JOIN core USING (property_id, date)" in sql
    assert "INNER JOIN" not in sql and "RIGHT JOIN" not in sql


def test_one_result_per_rule_in_order_when_every_view_is_loaded() -> None:
    warehouse = FakeWarehouse()
    warehouse.when("marts.", [[3, 0, 1.0, 0, 0.9]])
    results = overcount_checks(warehouse, TODAY)
    assert [(r.source, r.report) for r in results] == [(r.source, r.report) for r in OVERCOUNT_RULES]
    assert all(r.check == "overcount" and r.status is Status.PASS for r in results)
    assert len(warehouse.queries) == len(OVERCOUNT_RULES)


def test_a_rule_with_only_its_breakdown_loaded_is_skipped(warehouse: FakeWarehouse) -> None:
    assert overcount_checks(warehouse, TODAY, (RULE,), existing_views={"marts.ga4_channels"}) == []
    assert warehouse.queries == []


# --- row-count ------------------------------------------------------------------------------------------


@pytest.mark.parametrize("window_days", [1, 7, 30])
def test_the_two_windows_are_contiguous_equal_and_end_yesterday(window_days: int) -> None:
    sql = rowcount_sql(CORE, TODAY, window_days)
    current_start, current_end = window(sql, "current_rows")
    previous_start, previous_end = window(sql, "previous_rows")
    assert current_end == TODAY - timedelta(days=1)  # today is partial: never counted
    assert previous_end == current_start - timedelta(days=1)
    assert (current_end - current_start).days + 1 == window_days
    assert (previous_end - previous_start).days + 1 == window_days


def test_the_windows_cross_a_year_boundary() -> None:
    sql = rowcount_sql(CORE, date(2027, 1, 3))
    assert window(sql, "current_rows") == (date(2026, 12, 27), date(2027, 1, 2))
    assert window(sql, "previous_rows") == (date(2026, 12, 20), date(2026, 12, 26))


@pytest.mark.parametrize(
    ("current", "previous", "status"),
    [
        (30, 10, Status.PASS),  # exactly x3: within bounds
        (31, 10, Status.WARN),  # an explosion just past x3
        (10, 30, Status.PASS),  # exactly a third
        (9, 30, Status.WARN),  # a collapse just under a third, not yet to zero
        (1, 300, Status.WARN),
        (0, 1, Status.FAIL),  # silence after any data is a failure
        (5, 0, Status.PASS),  # a new source has no previous window
    ],
)
def test_rowcount_bounds(current: int, previous: int, status: Status, warehouse: FakeWarehouse) -> None:
    warehouse.when("marts.ga4_core", [[current, previous]])
    (result,) = rowcount_checks(warehouse, TODAY, (CORE,))
    assert result.status is status, result.detail
    assert (result.observed, result.expected) == (float(current), float(previous))
    assert MIN_RATIO == 1 / 3 and MAX_RATIO == 3.0


def test_rowcount_details_name_the_numbers(warehouse: FakeWarehouse) -> None:
    warehouse.when("marts.ga4_core", [[0, 120]])
    (collapse,) = rowcount_checks(warehouse, TODAY, (CORE,))
    assert collapse.detail == "0 rows in the last 7 days after 120 before"
    warehouse.answers.clear()
    warehouse.when("marts.ga4_core", [[0, 0]])
    (empty,) = rowcount_checks(warehouse, TODAY, (CORE,), window_days=3)
    assert (empty.status, empty.detail) == (Status.WARN, "no rows in the last 6 days")
    warehouse.answers.clear()
    warehouse.when("marts.ga4_core", [[40, 10]])
    (swing,) = rowcount_checks(warehouse, TODAY, (CORE,))
    assert swing.detail == "40 rows vs 10 the window before (x4.00)"


def test_rowcount_counts_coming_back_as_unsigned_strings_are_read_as_numbers(
    warehouse: FakeWarehouse,
) -> None:
    """clickhouse-connect may hand a UInt64 back as an int-like value; the verdict does not depend on it."""
    warehouse.when("marts.ga4_core", [["0", "12"]])
    (result,) = rowcount_checks(warehouse, TODAY, (CORE,))
    assert result.status is Status.FAIL and result.expected == 12.0


def test_rowcount_skips_views_not_loaded_and_every_rule_reads_a_dated_mart() -> None:
    warehouse = FakeWarehouse()
    assert rowcount_checks(warehouse, TODAY, existing_views=set()) == [] and warehouse.queries == []
    views = view_columns()
    for rule in ROWCOUNT_RULES:
        assert rule.view in views and "date" in views[rule.view], rule.view
    assert "twenty" not in {rule.source for rule in ROWCOUNT_RULES}  # no daily grain
