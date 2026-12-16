"""GA4 row shaping edge cases: dates, decimal revenue (no micros), integer metrics, (other) vs (not set)."""

from __future__ import annotations

from datetime import date
from typing import Any

import pytest

from omw.sources.ga4 import GRAINS, METRICS, OTHER, shape_row
from omw.sources.ga4.grains import METRIC_COLUMNS, column_hints
from tests.unit.ga4.conftest import PROPERTY


def _api_row(dims: list[str], metrics: list[str] | None = None) -> dict[str, Any]:
    values = metrics if metrics is not None else ["1"] * len(METRICS)
    return {
        "dimensionValues": [{"value": v} for v in dims],
        "metricValues": [{"value": v} for v in values],
    }


def _metrics(**overrides: str) -> list[str]:
    by_name = {name: "0" for name in METRICS} | overrides
    return [by_name[name] for name in METRICS]


@pytest.mark.parametrize(
    ("raw", "expected"),
    [("20261231", date(2026, 12, 31)), ("20280229", date(2028, 2, 29)), ("20270101", date(2027, 1, 1))],
)
def test_ga4_dates_become_calendar_days_without_a_timezone_shift(raw: str, expected: date) -> None:
    row = shape_row(GRAINS["core"], PROPERTY, _api_row([raw]))
    assert row["date"] == expected and type(row["date"]) is date


@pytest.mark.parametrize("raw", ["20261301", "20270229", "2026100"])
def test_an_impossible_date_is_rejected_not_loaded(raw: str) -> None:
    with pytest.raises(ValueError):
        shape_row(GRAINS["core"], PROPERTY, _api_row([raw]))


def test_revenue_is_the_decimal_currency_amount_not_micros() -> None:
    row = shape_row(GRAINS["core"], PROPERTY, _api_row(["20261001"], _metrics(totalRevenue="1250.75")))
    assert row["total_revenue"] == pytest.approx(1250.75)
    row = shape_row(GRAINS["core"], PROPERTY, _api_row(["20261001"], _metrics(totalRevenue="1.5E3")))
    assert row["total_revenue"] == pytest.approx(1500.0)


def test_negative_revenue_from_refunds_is_kept_signed() -> None:
    row = shape_row(GRAINS["core"], PROPERTY, _api_row(["20261001"], _metrics(totalRevenue="-19.99")))
    assert row["total_revenue"] == pytest.approx(-19.99)


def test_integer_metrics_are_ints_and_key_events_stay_fractional() -> None:
    row = shape_row(
        GRAINS["core"],
        PROPERTY,
        _api_row(["20261001"], _metrics(sessions="1000.0", screenPageViews="2600", keyEvents="2.5")),
    )
    assert row["sessions"] == 1000 and type(row["sessions"]) is int
    assert row["page_views"] == 2600 and type(row["page_views"]) is int
    assert row["key_events"] == pytest.approx(2.5) and type(row["key_events"]) is float


def test_every_metric_lands_in_its_own_column_in_order() -> None:
    values = [str(10 + i) for i in range(len(METRICS))]
    row = shape_row(GRAINS["core"], PROPERTY, _api_row(["20261001"], values))
    for i, name in enumerate(METRICS):
        assert row[METRIC_COLUMNS[name]] == pytest.approx(10 + i)


def test_zero_metrics_are_zero_not_missing() -> None:
    row = shape_row(GRAINS["core"], PROPERTY, _api_row(["20261001"], _metrics()))
    assert all(row[col] == 0 for col in METRIC_COLUMNS.values())


def test_not_set_is_a_real_value_and_not_flagged_as_other() -> None:
    grain = GRAINS["campaigns"]
    row = shape_row(grain, PROPERTY, _api_row(["20261001", "(not set)", "(direct)", "(none)"]))
    assert row["campaign"] == "(not set)" and row["source_name"] == "(direct)" and row["medium"] == "(none)"
    assert row["is_other"] is False


@pytest.mark.parametrize("position", [0, 1, 2])
def test_any_other_dimension_in_a_multi_dimension_grain_flags_the_row(position: int) -> None:
    dims = ["spring", "google", "cpc"]
    dims[position] = OTHER
    row = shape_row(GRAINS["campaigns"], PROPERTY, _api_row(["20261001", *dims]))
    assert row["is_other"] is True


def test_core_rows_are_never_other() -> None:
    assert shape_row(GRAINS["core"], PROPERTY, _api_row(["20261001"]))["is_other"] is False


def test_odd_text_values_are_kept_verbatim() -> None:
    page = "/über/landing?x=1&y=ä"
    row = shape_row(GRAINS["landing_pages"], PROPERTY, _api_row(["20261001", page]))
    assert row["landing_page"] == page
    row = shape_row(GRAINS["landing_pages"], PROPERTY, _api_row(["20261001", ""]))
    assert row["landing_page"] == "" and row["is_other"] is False


@pytest.mark.parametrize("name", sorted(GRAINS))
def test_a_row_with_too_few_dimensions_is_rejected(name: str) -> None:
    grain = GRAINS[name]
    dims = ["20261001", *["x"] * len(grain.dimensions)]
    with pytest.raises(ValueError, match=name):
        shape_row(grain, PROPERTY, _api_row(dims[:-1] if len(dims) > 1 else []))


def test_a_row_with_an_extra_metric_is_rejected() -> None:
    with pytest.raises(ValueError):
        shape_row(GRAINS["core"], PROPERTY, _api_row(["20261001"], ["1"] * (len(METRICS) + 1)))


@pytest.mark.parametrize("name", sorted(GRAINS))
def test_every_shaped_column_has_a_non_null_hint(name: str) -> None:
    grain = GRAINS[name]
    row = shape_row(grain, PROPERTY, _api_row(["20261001", *["x"] * len(grain.dimensions)]))
    hints = column_hints(grain)
    assert set(row) == set(hints)
    assert all(value is not None for value in row.values())
    assert hints["date"]["data_type"] == "date" and hints["is_other"]["data_type"] == "bool"
    assert hints["total_revenue"]["data_type"] == "double" and hints["sessions"]["data_type"] == "bigint"
