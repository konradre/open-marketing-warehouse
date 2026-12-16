"""Round 2: the Google Ads marts against what feeds and reads them, and the round-1 Decimal128 fix.

The views are read from their SQL text, no ClickHouse: each declared column has a SELECT output in the same
place, every raw column a view reads is one the source loads, every column the metric catalog and the
post-sync checks name exists in its view, and the widened micros cast holds the whole Int64 range.
"""

from __future__ import annotations

import re
from decimal import Decimal
from typing import Any

import pytest
import yaml

from omw.checks.overcount import OVERCOUNT_RULES
from omw.checks.rowcount import ROWCOUNT_RULES
from omw.pipelines.marts import SQL_DIR, statements
from omw.sources.google_ads import REPORTS, shape_performance
from omw.sources.google_ads.rows import ENTITY_COLUMNS, performance_columns
from tests.unit.google_ads.conftest import CUSTOMER

SQL = (SQL_DIR / "30_google_ads_marts.sql").read_text()
METRICS = yaml.safe_load((SQL_DIR.parent / "metrics" / "google_ads.yaml").read_text())
INT64_MAX = 2**63 - 1
_VIEW = re.compile(r"CREATE OR REPLACE VIEW (marts\.\w+) \(")
_DECLARED = re.compile(r"^\s+(\w+) ([\w(), ]+?) COMMENT '", re.MULTILINE)
_FROM = re.compile(r"\bFROM raw\.google_ads___(\w+)")
_IDENT = re.compile(r"\b([a-z_][a-z0-9_]*)\b")
_SQL_WORDS = {"toUInt64", "toDecimal128", "as", "and", "or", "not"}


def _split_top_level(text: str) -> list[str]:
    parts, depth, current = [], 0, ""
    for char in text:
        if char == "(":
            depth += 1
        elif char == ")":
            depth -= 1
        if char == "," and depth == 0:
            parts.append(current.strip())
            current = ""
        else:
            current += char
    parts.append(current.strip())
    return parts


def _views() -> dict[str, dict[str, Any]]:
    views: dict[str, dict[str, Any]] = {}
    for statement in statements(SQL):
        name = _VIEW.search(statement).group(1)  # type: ignore[union-attr]
        head, body = statement.split(" SQL SECURITY DEFINER AS", 1)
        select = body.split("SELECT", 1)[1].split("FROM", 1)[0]
        outputs = []
        expressions = _split_top_level(select)
        for expression in expressions:
            alias = re.search(r"\bAS (\w+)$", expression)
            outputs.append(alias.group(1) if alias else expression)
        where = body.split("WHERE", 1)[1] if "WHERE" in body else ""
        read = set()
        for expression in [*(re.sub(r"\bAS \w+$", "", e) for e in expressions), where]:
            text = re.sub(r"'[^']*'", "", expression)
            read |= {word for word in _IDENT.findall(text) if not word.isdigit()} - _SQL_WORDS
        views[name] = {
            "declared": [(c, t.strip()) for c, t in _DECLARED.findall(head)],
            "outputs": outputs,
            "raw": _FROM.search(body).group(1),  # type: ignore[union-attr]
            "reads": read,
        }
    return views


VIEWS = _views()


def _raw_columns(table: str) -> set[str]:
    if table == "campaigns":
        return set(ENTITY_COLUMNS)
    return set(performance_columns(REPORTS[table.removeprefix("performance_")]))


@pytest.mark.parametrize("view", sorted(VIEWS))
def test_each_declared_column_has_the_select_output_of_the_same_name_in_the_same_place(view: str) -> None:
    """ClickHouse matches a view's column list to its SELECT by position. A swapped pair would label
    ``clicks`` as ``impressions`` with no error."""
    declared = [name for name, _ in VIEWS[view]["declared"]]
    assert declared == VIEWS[view]["outputs"]


@pytest.mark.parametrize("view", sorted(VIEWS))
def test_every_raw_column_a_view_reads_is_one_the_source_loads(view: str) -> None:
    raw = VIEWS[view]["raw"]
    missing = VIEWS[view]["reads"] - _raw_columns(raw)
    assert not missing, (view, raw, missing)


def test_every_performance_report_has_its_view_and_report_value() -> None:
    """``report`` in the views is the row's own value; each grain the source loads is exposed exactly once."""
    raws = {VIEWS[v]["raw"] for v in VIEWS}
    assert {f"performance_{name}" for name in REPORTS} | {"campaigns"} == raws
    for name, report in REPORTS.items():
        row = shape_performance(report, {"customer": {"id": CUSTOMER}, "segments": {"date": "2026-10-01"}})
        assert row["report"] == name
        (view,) = [v for v in VIEWS if VIEWS[v]["raw"] == f"performance_{name}"]
        assert f"Report grain, always {name}" in SQL.split(f"VIEW {view} (", 1)[1].split("\n", 2)[2]


# --- the round-1 fix: micros through Decimal128 -----------------------------------------------------------


def test_every_micros_cast_holds_the_whole_int64_range() -> None:
    """``toDecimal128(x, 6)`` holds |x| < 10^32; ``cost_micros`` and ``budget_micros`` are Int64 / bigint."""
    casts = re.findall(r"toDecimal(\d+)\((\w+_micros), (\d+)\)", SQL)
    assert len(casts) == 5
    for bits, column, scale in casts:
        assert bits == "128", column
        assert 10 ** (38 - int(scale)) > INT64_MAX, column
    for view in VIEWS.values():
        for column, kind in view["declared"]:
            if column.endswith("_micros"):
                assert kind == "Int64", column


@pytest.mark.parametrize(
    ("micros", "amount"),
    [
        (1, Decimal("0.000001")),
        (999_999, Decimal("0.999999")),
        (48_500_000, Decimal("48.5")),
        (2_500_000 * 1_000_000, Decimal("2500000")),  # one IDR campaign-day
        (999_999_999_999_999_999, Decimal("999999999999.999999")),  # the largest Decimal(18, 6)
    ],
)
def test_the_division_is_exact_at_scale_six(micros: int, amount: Decimal) -> None:
    """Micros divide into six decimals with no rounding, up to the declared ``Decimal(18, 6)``."""
    value = Decimal(micros).scaleb(-6)
    assert value == amount and value.as_tuple().exponent >= -6
    assert abs(value) < Decimal(10) ** (18 - 6)


def test_the_money_columns_keep_the_declared_decimal_and_the_currency_beside_them() -> None:
    for name, view in VIEWS.items():
        types = dict(view["declared"])
        money = [c for c in types if c in ("cost", "daily_budget")]
        assert money, name
        for column in money:
            assert types[column] == "Decimal(18, 6)", (name, column)
        assert "currency" in types, name


# --- the metric catalog and the checks read columns the views have ---------------------------------------


def _view_columns(view: str) -> set[str]:
    return {name for name, _ in VIEWS[view]["declared"]}


def test_every_dimension_grain_and_measure_of_the_catalog_is_a_view_column() -> None:
    reports = {r["name"]: r for r in METRICS["reports"]}
    for report in reports.values():
        assert report["view"] in VIEWS, report["name"]
        assert set(report["dimensions"]) <= _view_columns(report["view"]), report["name"]
    for metric in METRICS["metrics"]:
        view = reports[metric["report"]]["view"]
        assert set(metric["grains"]) - {"campaign_key"} <= _view_columns(view), metric["name"]
        used = set(_IDENT.findall(metric["expr"])) - {"sum", "nullif", "count"}
        used = {u for u in used if not u.startswith("null")}
        assert used <= _view_columns(view), (metric["name"], used)


def test_the_catalog_restatement_matches_the_re_pull() -> None:
    from omw.sources.google_ads import RE_PULL_DAYS

    for report in METRICS["reports"]:
        if not report.get("snapshot"):
            assert report["restatement_days"] == RE_PULL_DAYS, report["name"]


def test_the_google_overcount_and_rowcount_rules_name_real_grains_and_columns() -> None:
    rules = [r for r in OVERCOUNT_RULES if r.source == "google_ads"]
    assert {r.report for r in rules} == set(REPORTS) - {"campaigns"}
    for rule in rules:
        for view in (rule.core, rule.breakdown):
            assert view in VIEWS
            assert set(rule.keys) | set(rule.measures) <= _view_columns(view), (rule.report, view)
    (rowcount,) = [r for r in ROWCOUNT_RULES if r.source == "google_ads"]
    assert rowcount.view in VIEWS and rowcount.report == "campaigns"
