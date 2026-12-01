"""GA4 round 2: hostile metric and date values, large values, and the promises the marts, the metric layer,
the checks and the job table make about what the source writes."""

from __future__ import annotations

import re
from datetime import date
from typing import Any

import pytest
import yaml

from omw.checks.overcount import OVERCOUNT_RULES
from omw.checks.rowcount import ROWCOUNT_RULES
from omw.pipelines.ga4 import MARTS_SQL
from omw.pipelines.marts import SQL_DIR, statements
from omw.scheduler.jobs import JOBS
from omw.sources.ga4 import GRAINS, METRICS, RE_PULL_DAYS, shape_row
from omw.sources.ga4.grains import INTEGER_METRICS, METRIC_COLUMNS, column_hints
from tests.unit.ga4.conftest import PROPERTY

METRICS_YAML = SQL_DIR.parent / "metrics" / "ga4.yaml"


def _api_row(dims: list[str], metrics: list[str]) -> dict[str, Any]:
    return {
        "dimensionValues": [{"value": v} for v in dims],
        "metricValues": [{"value": v} for v in metrics],
    }


def _metrics(**overrides: str) -> list[str]:
    by_name = {name: "1" for name in METRICS} | overrides
    return [by_name[name] for name in METRICS]


def _views() -> dict[str, dict[str, Any]]:
    """View name -> its raw table, its columns and their ClickHouse types."""
    views: dict[str, dict[str, Any]] = {}
    for statement in statements(MARTS_SQL.read_text()):
        name = re.search(r"CREATE OR REPLACE VIEW marts\.(\w+)", statement)
        table = re.search(r"FROM raw\.ga4___(\w+)", statement)
        assert name and table, statement[:80]
        columns = dict(re.findall(r"^\s+(\w+) ([\w()]+) COMMENT '", statement, re.MULTILINE))
        views[f"marts.{name.group(1)}"] = {"grain": table.group(1), "columns": columns}
    return views


# --- values ---------------------------------------------------------------------------------------------


@pytest.mark.xfail(
    strict=True,
    reason="BUG: integer metrics go through float(), so a count above 2**53 is rounded, not kept exact",
)
def test_a_large_integer_metric_is_kept_exact() -> None:
    big = 2**53 + 1
    row = shape_row(GRAINS["core"], PROPERTY, _api_row(["20261001"], _metrics(sessions=str(big))))
    assert row["sessions"] == big


def test_large_counts_below_two_to_the_53_are_exact_and_revenue_keeps_its_cents() -> None:
    row = shape_row(
        GRAINS["core"],
        PROPERTY,
        _api_row(
            ["20261001"], _metrics(sessions=str(2**53), screenPageViews="1e9", totalRevenue="98765432.01")
        ),
    )
    assert row["sessions"] == 2**53 and row["page_views"] == 1_000_000_000
    assert row["total_revenue"] == pytest.approx(98765432.01, abs=1e-6)


@pytest.mark.xfail(
    strict=True,
    reason=(
        "BUG: a non-finite money or event value (NaN, Infinity) is loaded as a number; one such row "
        "turns every sum over the day into NaN or inf instead of being rejected"
    ),
)
@pytest.mark.parametrize("value", ["NaN", "Infinity", "-Infinity"])
def test_a_non_finite_metric_value_is_rejected(value: str) -> None:
    with pytest.raises(ValueError):
        shape_row(GRAINS["core"], PROPERTY, _api_row(["20261001"], _metrics(totalRevenue=value)))


@pytest.mark.parametrize("value", ["NaN", "Infinity"])
def test_a_non_finite_count_is_never_loaded(value: str) -> None:
    with pytest.raises((ValueError, OverflowError)):
        shape_row(GRAINS["core"], PROPERTY, _api_row(["20261001"], _metrics(sessions=value)))


@pytest.mark.xfail(
    strict=True,
    reason="BUG: _ga4_date slices the first 8 characters, so a date with trailing characters is accepted",
)
@pytest.mark.parametrize("raw", ["202610011", "20261001 ", "20261001T00"])
def test_a_date_with_trailing_characters_is_rejected(raw: str) -> None:
    with pytest.raises(ValueError):
        shape_row(GRAINS["core"], PROPERTY, _api_row([raw], _metrics()))


def test_the_leap_day_and_the_last_day_of_each_month_shape() -> None:
    for raw, expected in [
        ("20280229", date(2028, 2, 29)),
        ("20260228", date(2026, 2, 28)),
        ("20260430", date(2026, 4, 30)),
        ("20261231", date(2026, 12, 31)),
    ]:
        assert shape_row(GRAINS["core"], PROPERTY, _api_row([raw], _metrics()))["date"] == expected
    with pytest.raises(ValueError):
        shape_row(GRAINS["core"], PROPERTY, _api_row(["20260431"], _metrics()))


def test_a_dimension_value_that_contains_other_is_not_the_other_bucket() -> None:
    row = shape_row(GRAINS["landing_pages"], PROPERTY, _api_row(["20261001", "/(other)/page"], _metrics()))
    assert row["is_other"] is False
    row = shape_row(GRAINS["campaigns"], PROPERTY, _api_row(["20261001", "(Other)", "x", "y"], _metrics()))
    assert row["is_other"] is False  # GA4's bucket is exactly "(other)"


# --- the marts views against what the source writes -----------------------------------------------------


def test_one_view_per_grain_reading_that_grains_table() -> None:
    assert sorted(v["grain"] for v in _views().values()) == sorted(GRAINS)


def test_every_view_column_is_a_column_the_source_writes_and_no_dimension_is_dropped() -> None:
    for view, spec in _views().items():
        grain = GRAINS[spec["grain"]]
        hints = column_hints(grain)
        assert set(spec["columns"]) <= set(hints), view
        # Dropping a dimension would make the view's rows look like duplicates of each other.
        assert set(grain.columns) <= set(spec["columns"]), view
        assert {"source", "report", "property_id", "date", *METRIC_COLUMNS.values()} <= set(spec["columns"])
        if grain.columns:
            assert "is_other" in spec["columns"], view


def test_view_types_follow_the_source_integer_and_float_metrics() -> None:
    for view, spec in _views().items():
        for col in METRIC_COLUMNS.values():
            expected = "UInt64" if col in INTEGER_METRICS else "Float64"
            assert spec["columns"][col] == expected, (view, col)
        assert spec["columns"]["date"] == "Date"


# --- the metric layer, the checks and the job table -----------------------------------------------------


def _metrics_yaml() -> dict[str, Any]:
    loaded: dict[str, Any] = yaml.safe_load(METRICS_YAML.read_text())
    return loaded


def test_every_metric_and_report_dimension_is_a_column_of_its_view() -> None:
    spec = _metrics_yaml()
    views = _views()
    reports = {r["name"]: r for r in spec["reports"]}
    assert set(reports) == set(GRAINS)
    for report in spec["reports"]:
        assert report["view"] in views and views[report["view"]]["grain"] == report["name"]
        assert set(report["dimensions"]) <= set(views[report["view"]]["columns"]), report["name"]
    for metric in spec["metrics"]:
        columns = views[reports[metric["report"]]["view"]]["columns"]
        assert set(metric["grains"]) <= set(columns), metric["name"]
        expr_columns = re.findall(r"\((\w+)\)", metric["expr"])
        assert expr_columns and set(expr_columns) <= set(columns), metric["name"]


def test_the_declared_restatement_days_are_inside_the_daily_re_pull() -> None:
    for report in _metrics_yaml()["reports"]:
        assert 0 < report["restatement_days"] <= RE_PULL_DAYS, report["name"]


def test_the_re_pull_days_the_docs_promise_match_the_source() -> None:
    sql = MARTS_SQL.read_text()
    promised = {int(n) for n in re.findall(r"The last (\d+) days are re-pulled daily", sql)}
    assert promised == {RE_PULL_DAYS}
    (daily,) = [job for job in JOBS if job.source == "ga4" and not job.intraday]
    assert f"last {RE_PULL_DAYS} days" in daily.summary


def test_every_breakdown_grain_is_checked_for_overcounting_core_on_columns_both_views_have() -> None:
    views = _views()
    rules = [r for r in OVERCOUNT_RULES if r.source == "ga4"]
    breakdowns = {name for name, grain in GRAINS.items() if grain.columns}
    assert {r.report for r in rules} == breakdowns
    for rule in rules:
        assert views[rule.core]["grain"] == "core" and views[rule.breakdown]["grain"] == rule.report
        for view in (rule.core, rule.breakdown):
            assert set(rule.keys) | set(rule.measures) <= set(views[view]["columns"]), (rule.report, view)
        assert set(rule.keys) == set(GRAINS["core"].sort_key)  # grouped on the merge key, nothing finer


def test_the_rowcount_check_reads_the_core_view() -> None:
    (rule,) = [r for r in ROWCOUNT_RULES if r.source == "ga4"]
    assert _views()[rule.view]["grain"] == "core" and rule.report == "core"
