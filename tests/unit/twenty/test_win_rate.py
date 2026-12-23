"""Win rate and deal size by company segment: the CRM side of a monthly segment grade."""

from __future__ import annotations

from datetime import UTC, date, datetime

import pytest

from omw.metrics.compiler import compile_request
from omw.metrics.moods import ClarifyError, RefuseError
from omw.metrics.request import MetricRequest, TimeRange
from omw.metrics.schema import load_catalog
from omw.pipelines.marts import SQL_DIR
from omw.pipelines.twenty import render_won_stages
from omw.sources.twenty.shapes import COMPANY_COLUMNS, shape_company
from omw.sources.twenty.source import updated_at_filter

Q3 = TimeRange(start=date(2026, 7, 1), end=date(2026, 9, 30))
MARTS = (SQL_DIR / "90_twenty_marts.sql").read_text()


def test_a_company_carries_its_segment_or_an_empty_one() -> None:
    shaped = shape_company({"id": "1", "segment": "SAAS", "subSegment": "BILLING"})
    assert (shaped["segment"], shaped["sub_segment"]) == ("SAAS", "BILLING")
    bare = shape_company({"id": "1", "segment": None})
    assert (bare["segment"], bare["sub_segment"]) == ("", "")
    assert set(bare) == set(COMPANY_COLUMNS)


def test_naming_the_lost_stages_turns_the_win_rate_on() -> None:
    assert "notEmpty([/*lost_stages*//*lost_stages*/]) AS lost_stages_set" in MARTS
    rendered = render_won_stages(["WON"], ["LOST"])(MARTS)
    assert "notEmpty([/*lost_stages*/'LOST'/*lost_stages*/]) AS lost_stages_set" in rendered
    assert "has([/*lost_stages*/'LOST'/*lost_stages*/], o.stage) AS is_lost" in rendered


def test_win_rate_by_segment_leaves_open_deals_out() -> None:
    request = MetricRequest(metrics=["win_rate"], dimensions=["company_segment"], time_range=Q3)
    plan = compile_request(load_catalog(), request, date(2026, 12, 1))
    assert (
        "if(any(lost_stages_set), countIf(is_won) / nullIf(countIf(is_won or is_lost), 0), NULL)" in plan.sql
    )
    assert "GROUP BY company_segment" in plan.sql
    assert any("no value until the closed-lost stages are configured" in c for c in plan.caveats)


def test_the_deal_size_is_never_averaged_across_currencies() -> None:
    catalog, today = load_catalog(), date(2026, 12, 1)
    asked = {"metrics": ["average_won_amount"], "time_range": Q3}
    with pytest.raises(ClarifyError, match="currency"):
        compile_request(catalog, MetricRequest(**asked), today)
    by_currency = MetricRequest(**asked, dimensions=["company_sub_segment", "currency"])
    assert compile_request(catalog, by_currency, today).columns[-1] == "average_won_amount"


@pytest.mark.parametrize("metric", ["win_rate", "average_won_amount", "lost_opportunities", "lost_amount"])
def test_a_closed_deal_metric_is_not_split_by_the_outcome_it_counts(metric: str) -> None:
    request = MetricRequest(metrics=[metric], dimensions=["is_lost", "currency"], time_range=Q3)
    with pytest.raises(RefuseError, match="not available at grain 'is_lost'"):
        compile_request(load_catalog(), request, date(2026, 12, 1))


def test_an_early_cursor_keeps_its_four_digit_year() -> None:
    assert updated_at_filter(datetime(1, 1, 1, tzinfo=UTC)) == 'updatedAt[gte]:"0001-01-01T00:00:00Z"'
    stamp = datetime(2026, 10, 1, 8, 30, 5, 999999, tzinfo=UTC)
    assert updated_at_filter(stamp) == 'updatedAt[gte]:"2026-10-01T08:30:05Z"'
