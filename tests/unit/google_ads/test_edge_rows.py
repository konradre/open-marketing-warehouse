"""Edge cases of the row shaping and the GAQL: omitted zero metrics, int64 micros, odd values, windows."""

from __future__ import annotations

from datetime import date
from typing import Any

import pytest

from omw.sources.google_ads import REPORTS, entities_query, performance_query, shape_entity, shape_performance
from omw.sources.google_ads.rows import ENTITY_COLUMNS, performance_columns
from omw.sources.windows import Window
from tests.unit.google_ads.conftest import CUSTOMER


def _item(metrics: dict[str, Any] | None = None, **extra: Any) -> dict[str, Any]:
    item: dict[str, Any] = {
        "customer": {"id": CUSTOMER, "currencyCode": "IDR"},
        "campaign": {
            "id": "20010001",
            "name": "Brand",
            "status": "ENABLED",
            "advertisingChannelType": "SEARCH",
        },
        "segments": {"date": "2026-10-01"},
        "metrics": metrics if metrics is not None else {},
    }
    item.update(extra)
    return item


def test_metrics_omitted_as_proto3_zero_defaults_become_typed_zeros() -> None:
    """The REST JSON leaves out fields at their default: a day with impressions and no clicks carries no
    ``clicks``, ``costMicros`` or ``conversions``. They load as typed zeros, never as missing columns."""
    row = shape_performance(REPORTS["campaigns"], _item({"impressions": "12"}))
    assert row["impressions"] == 12 and row["clicks"] == 0 and row["cost_micros"] == 0
    assert row["conversions"] == 0.0 and row["conversions_value"] == 0.0
    assert isinstance(row["clicks"], int) and isinstance(row["cost_micros"], int)
    assert isinstance(row["conversions"], float) and isinstance(row["conversions_value"], float)
    assert set(row) == set(performance_columns(REPORTS["campaigns"]))


def test_a_row_without_metrics_at_all_still_has_every_column() -> None:
    item = _item()
    del item["metrics"]
    for report in REPORTS.values():
        row = shape_performance(report, item)
        assert set(row) == set(performance_columns(report)), report.name
        assert row["cost_micros"] == 0 and row["impressions"] == 0


def test_int64_micros_beyond_float_precision_stay_exact() -> None:
    """Google sends int64 as JSON strings. A large-unit currency (IDR, VND) reaches micros past 2**53; going
    through a float would round the amount."""
    micros = "9007199254740993123"  # fits int64; a float would round it
    row = shape_performance(REPORTS["campaigns"], _item({"costMicros": micros, "clicks": "18446744"}))
    assert row["cost_micros"] == 9_007_199_254_740_993_123
    assert row["clicks"] == 18_446_744


def test_fractional_and_string_conversions_are_floats() -> None:
    row = shape_performance(
        REPORTS["campaigns"], _item({"conversions": "0.333333", "conversionsValue": 12.75})
    )
    assert row["conversions"] == pytest.approx(0.333333) and row["conversions_value"] == 12.75


def test_cost_micros_stay_raw_micro_units_of_the_account_currency() -> None:
    """``cost_micros`` is never divided in the source: the marts turn it into an amount with the currency."""
    row = shape_performance(REPORTS["ad_groups"], _item({"costMicros": "1234567"}))
    assert row["cost_micros"] == 1_234_567 and row["currency"] == "IDR"


def test_ids_stay_strings_and_names_keep_their_characters() -> None:
    item = _item(
        {"clicks": "1"},
        adGroup={"id": "30020001", "name": "Ünïcødé – 日本語 'quoted'", "status": "ENABLED"},
        searchTermView={"searchTerm": "café crème", "status": "NONE"},
    )
    item["customer"]["id"] = "0012345678"
    row = shape_performance(REPORTS["search_terms"], item)
    assert row["customer_id"] == "0012345678" and row["ad_group_id"] == "30020001"
    assert row["ad_group_name"] == "Ünïcødé – 日本語 'quoted'" and row["search_term"] == "café crème"


def test_the_day_is_a_plain_date_never_a_timestamp() -> None:
    """Report days are calendar days in the account time zone: no instant, no UTC shift."""
    row = shape_performance(REPORTS["campaigns"], _item(segments={"date": "2026-12-31"}))
    assert type(row["date"]) is date and row["date"] == date(2026, 12, 31)


@pytest.mark.parametrize("segments", [{}, {"date": ""}, {"date": "2026-13-01"}, {"date": None}])
def test_a_row_without_a_valid_day_fails_instead_of_defaulting(segments: dict[str, Any]) -> None:
    """The day is half the merge key: a guessed day would replace the wrong slice."""
    with pytest.raises((ValueError, TypeError)):
        shape_performance(REPORTS["campaigns"], _item(segments=segments))


def test_null_metric_values_are_zeros() -> None:
    row = shape_performance(
        REPORTS["campaigns"], _item({"clicks": None, "costMicros": None, "conversions": None})
    )
    assert row["clicks"] == 0 and row["cost_micros"] == 0 and row["conversions"] == 0.0


def test_an_entity_without_budget_or_end_date_defaults_without_failing() -> None:
    row = shape_entity({"customer": {"id": CUSTOMER}, "campaign": {"id": "1", "status": "REMOVED"}})
    assert row["budget_micros"] == 0 and row["end_date"] == "" and row["campaign_status"] == "REMOVED"
    assert set(row) == set(ENTITY_COLUMNS)


def test_an_entity_budget_in_micros_stays_exact() -> None:
    row = shape_entity({"campaignBudget": {"amountMicros": "2500000000000"}, "campaign": {"id": "1"}})
    assert row["budget_micros"] == 2_500_000_000_000


def test_a_one_day_window_selects_exactly_that_day() -> None:
    day = date(2026, 2, 28)
    for report in REPORTS.values():
        query = performance_query(report, Window(day, day))
        assert "WHERE segments.date BETWEEN '2026-02-28' AND '2026-02-28'" in query, report.name


def test_a_window_across_a_year_end_and_leap_day_uses_iso_days() -> None:
    query = performance_query(REPORTS["campaigns"], Window(date(2027, 12, 31), date(2028, 3, 1)))
    assert "BETWEEN '2027-12-31' AND '2028-03-01'" in query


def test_every_report_query_selects_the_fields_its_rows_read() -> None:
    """A field the shaping reads but the query does not select would load as an empty string forever."""
    window = Window(date(2026, 10, 1), date(2026, 10, 3))
    for report in REPORTS.values():
        query = performance_query(report, window)
        selected = query.split(" FROM ")[0]
        for field in (
            "customer.id",
            "customer.currency_code",
            "campaign.id",
            "campaign.name",
            "segments.date",
        ):
            assert field in selected, (report.name, field)
        for metric in ("cost_micros", "impressions", "clicks", "conversions", "conversions_value"):
            assert f"metrics.{metric}" in selected, (report.name, metric)
    assert "customer.time_zone" in entities_query() and "campaign_budget.amount_micros" in entities_query()
