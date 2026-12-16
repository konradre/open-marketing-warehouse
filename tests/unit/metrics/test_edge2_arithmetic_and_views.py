"""Round 2 of the derived arithmetic and the catalog-against-views check: input shapes YAML allows that the
character scanners do not expect (a line break after ``/``, a unary sign, a comment inside a view body)."""

from __future__ import annotations

import re
from pathlib import Path

import pytest

from omw.metrics import Catalog, DerivedMetric, MetricRequest, Plan, assert_single_select
from omw.metrics.arithmetic import derived_sql, guard_divisions
from omw.metrics.ddl import View, read_views
from omw.metrics.runner import plan_request
from tests.unit.metrics.conftest import TODAY

_EMPTY_DIVISOR = re.compile(r"nullIf\(\s*,")


@pytest.mark.xfail(
    strict=True,
    reason=(
        "BUG: arithmetic.py guard_divisions skips only spaces after '/', and reads a divisor only from a "
        "name or '(': a tab, a line break or a unary sign yields `nullIf(, 0)`, SQL the warehouse rejects"
    ),
)
@pytest.mark.parametrize(
    "expression",
    ["revenue /\tad_spend", "revenue /\nad_spend", "revenue / -ad_spend", "revenue / +ad_spend"],
)
def test_every_divisor_shape_yaml_allows_is_guarded(expression: str) -> None:
    guarded = guard_divisions(expression)
    assert not _EMPTY_DIVISOR.search(guarded), guarded
    assert "ad_spend" in guarded.split("/", 1)[1].split("nullIf(", 1)[1], guarded


@pytest.mark.xfail(
    strict=True,
    reason=(
        "BUG: a derived measure written over two YAML lines (`revenue /` then `ad_spend`) loads into the "
        "catalog and compiles to `nullIf(, 0)`: arithmetic.py guard_divisions does not skip the line break"
    ),
)
def test_a_derived_measure_written_over_two_lines_compiles_to_a_guarded_division(catalog: Catalog) -> None:
    folded = DerivedMetric(
        name="roas_two_lines",
        derived="revenue /\n  ad_spend",
        unit="ratio",
        requires_common_grain=["date", "campaign_key", "currency"],
    )
    extended = Catalog(
        reports=catalog.reports, metrics=catalog.metrics, derived={**catalog.derived, folded.name: folded}
    )
    sql = derived_sql(extended, folded.name)
    assert not _EMPTY_DIVISOR.search(sql), sql
    planned = plan_request(
        extended,
        MetricRequest(
            metrics=[folded.name],
            dimensions=["date", "campaign_key", "currency"],
            time_range={"start": "2026-01-01", "end": "2026-01-31"},  # type: ignore[arg-type]
        ),
        TODAY,
    )
    assert isinstance(planned, Plan)
    assert not _EMPTY_DIVISOR.search(planned.sql)


def test_a_derived_measure_over_another_derived_one_and_its_own_base(catalog: Catalog) -> None:
    """A derived measure that names a derived operand and one of that operand's own base metrics: the one
    division stays guarded, the brackets balance, and each source's CTE is built once."""
    share = DerivedMetric(
        name="meta_share",
        derived="meta_spend / ad_spend",
        unit="ratio",
        requires_common_grain=["date", "campaign_key", "currency"],
    )
    extended = Catalog(
        reports=catalog.reports, metrics=catalog.metrics, derived={**catalog.derived, share.name: share}
    )
    sql = derived_sql(extended, share.name)
    assert sql.count("/") == sql.count("/ nullIf(") == 1, sql
    assert sql.count("(") == sql.count(")"), sql
    planned = plan_request(
        extended,
        MetricRequest(
            metrics=["meta_share", "ad_spend"],
            dimensions=["date", "campaign_key", "currency"],
            time_range={"start": "2026-01-01", "end": "2026-01-31"},  # type: ignore[arg-type]
        ),
        TODAY,
    )
    assert isinstance(planned, Plan)
    assert planned.columns == ["date", "campaign_key", "currency", "meta_share", "ad_spend"]
    assert len(planned.reports) == 3  # meta's CTE is built once, though two outputs read it
    assert_single_select(planned.sql)


@pytest.mark.xfail(
    strict=True,
    reason=(
        "BUG: ddl.py View.aggregates blanks strings but not comments: an apostrophe or a bracket in a `--` "
        "comment hides the view's own GROUP BY, so a row_level report over an aggregating view passes CI"
    ),
)
@pytest.mark.parametrize(
    "body",
    [
        pytest.param("AS SELECT a -- Stripe's own id\nFROM t GROUP BY a HAVING b != ''", id="apostrophe"),
        pytest.param("AS SELECT a -- one row per invoice (see 40_stripe\nFROM t GROUP BY a", id="bracket"),
        pytest.param("AS SELECT a /* it's ( */ FROM t GROUP BY a HAVING b != ''", id="block-comment"),
    ],
)
def test_a_comment_cannot_hide_the_views_own_group_by(body: str) -> None:
    assert View("marts.v", {}, body).aggregates


@pytest.mark.xfail(
    strict=True,
    reason="BUG: ddl.py View.aggregates reads GROUP BY inside a comment as the view's own, a false CI alarm",
)
@pytest.mark.parametrize(
    "body",
    ["AS SELECT a -- no GROUP BY here: one row per invoice\nFROM t", "AS SELECT a /* GROUP BY */ FROM t"],
)
def test_group_by_inside_a_comment_does_not_make_the_view_aggregate(body: str) -> None:
    assert not View("marts.v", {}, body).aggregates


@pytest.mark.xfail(
    strict=True,
    reason=(
        "BUG: ddl.py _VIEW ends a view body at the first ';' that ends a line, a ';' closing a comment line "
        "included, so the GROUP BY after it is never read"
    ),
)
def test_a_semicolon_at_the_end_of_a_comment_line_does_not_end_the_view(tmp_path: Path) -> None:
    (tmp_path / "10_x.sql").write_text(
        "CREATE OR REPLACE VIEW marts.v (\n"
        "    report LowCardinality(String) COMMENT 'always invoices: one row per invoice',\n"
        "    a String COMMENT 'An id'\n"
        ") DEFINER = CURRENT_USER SQL SECURITY DEFINER AS\n"
        "SELECT 'invoices' AS report, a -- one row per invoice;\n"
        "FROM t\n"
        "GROUP BY a;\n"
    )
    view = read_views(tmp_path)["marts.v"]
    assert "GROUP BY a" in view.body and view.aggregates
