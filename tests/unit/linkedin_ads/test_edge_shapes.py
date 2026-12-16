"""Edge cases of the pure parts: shapes (money, URNs, stamps), lead rows, UTC instants and the version pin."""

from __future__ import annotations

from datetime import UTC, date, datetime
from decimal import Decimal

import pytest

from omw.sources.linkedin_ads import check_version
from omw.sources.linkedin_ads.leads import epoch_ms, lead_responses_path, shape_lead_response
from omw.sources.linkedin_ads.shapes import (
    ANALYTICS_COLUMNS,
    money,
    range_date,
    shape_account,
    shape_analytics,
    shape_campaign,
    shape_campaign_group,
    shape_creative,
    stamp,
    urn_id,
)
from omw.sources.windows import Window
from tests.unit.linkedin_ads.conftest import ACCOUNT, fixture

EPOCH = datetime(1970, 1, 1, tzinfo=UTC)


# --- money: major units as LinkedIn sends them, kept exactly ---


def test_fractional_cost_keeps_every_decimal_linkedin_reports() -> None:
    rows = [
        shape_analytics(ACCOUNT, "EUR", e) for e in fixture("ad_analytics_fractional_2026-10-03")["elements"]
    ]
    assert [r["cost"] for r in rows] == [Decimal("19.91833"), Decimal("0.00467")]
    assert all(r["currency"] == "EUR" for r in rows)


def test_cost_sent_as_a_json_number_is_not_widened_to_binary_float_noise() -> None:
    row = shape_analytics(ACCOUNT, "USD", {"costInLocalCurrency": 0.1, "dateRange": {}})
    assert row["cost"] == Decimal("0.1") and str(row["cost"]) == "0.1"
    assert shape_analytics(ACCOUNT, "USD", {"costInLocalCurrency": 12})["cost"] == Decimal(12)


@pytest.mark.parametrize("cost", [None, ""])
def test_missing_cost_is_zero_not_null(cost: object) -> None:
    assert shape_analytics(ACCOUNT, "EUR", {"costInLocalCurrency": cost})["cost"] == Decimal(0)


def test_cost_is_major_units_never_rescaled_as_micros_or_cents() -> None:
    row = shape_analytics(ACCOUNT, "JPY", {"costInLocalCurrency": "1500"})
    assert row["cost"] == Decimal("1500")  # LinkedIn sends local-currency major units: no /100, no /1e6


def test_money_object_edges() -> None:
    assert money({"amount": "0.01", "currencyCode": "GBP"}) == (Decimal("0.01"), "GBP")
    assert money({"amount": None, "currencyCode": "GBP"}) == (Decimal(0), "GBP")
    assert money({"amount": "", "currencyCode": None}) == (Decimal(0), "")
    assert money({}) == (Decimal(0), "")
    assert money(None) == (Decimal(0), "")
    assert money("150") == (Decimal(0), "")  # not a money object: never guessed


def test_campaign_group_currency_falls_back_to_the_total_budget() -> None:
    group = shape_campaign_group(
        {
            "id": 7,
            "account": "urn:li:sponsoredAccount:1",
            "totalBudget": {"amount": "500", "currencyCode": "CHF"},
        }
    )
    assert group["total_budget"] == Decimal("500") and group["daily_budget"] == Decimal(0)
    assert group["currency"] == "CHF" and group["id"] == "7" and group["account_id"] == "1"


def test_campaign_currency_falls_back_to_unit_cost_and_otherwise_stays_empty() -> None:
    with_unit = shape_campaign({"id": 1, "unitCost": {"amount": "3.75", "currencyCode": "USD"}})
    assert with_unit["currency"] == "USD" and with_unit["daily_budget"] == Decimal(0)
    assert with_unit["unit_cost"] == Decimal("3.75")
    bare = shape_campaign({"id": 2})
    assert bare["currency"] == "" and bare["unit_cost"] == Decimal(0) and bare["campaign_group_id"] == ""


# --- nulls and odd values never become NULLs ---


def test_analytics_row_with_nulls_and_string_counts() -> None:
    row = shape_analytics(
        ACCOUNT,
        "EUR",
        {
            "dateRange": {"start": {"year": 2026, "month": 2, "day": 28}},
            "pivotValues": [],
            "impressions": "18000",
            "clicks": None,
            "externalWebsiteConversions": 0,
            "likes": None,
        },
    )
    assert row["date"] == date(2026, 2, 28) and row["campaign_id"] == ""
    assert row["impressions"] == 18000 and row["clicks"] == 0 and row["conversions"] == 0
    assert row["likes"] == 0 and row["shares"] == 0 and row["follows"] == 0
    assert set(row) == set(ANALYTICS_COLUMNS)  # every declared column present, nothing extra
    assert all(value is not None for value in row.values())


def test_creative_pivot_row_carries_the_creative_only() -> None:
    row = shape_analytics(ACCOUNT, "EUR", {"pivotValues": ["urn:li:sponsoredCreative:900009"]}, "CREATIVE")
    assert row["creative_id"] == "900009" and "campaign_id" not in row and row["report"] == "creatives"


def test_entity_shapes_tolerate_missing_fields() -> None:
    account = shape_account({"id": 512345678})
    assert account == {
        "source": "linkedin_ads",
        "id": "512345678",
        "name": "",
        "status": "",
        "type": "",
        "currency": "",
        "test": False,
    }
    creative = shape_creative({"id": 900001, "content": "not-a-mapping"})
    assert creative["id"] == "900001" and creative["content_reference"] == ""
    assert creative["created_at"] == EPOCH and creative["is_serving"] is False
    group = shape_campaign_group({"id": 1, "runSchedule": None, "changeAuditStamps": None})
    assert group["run_start"] == EPOCH and group["created_at"] == EPOCH


def test_urn_id_edges() -> None:
    assert urn_id("urn:li:sponsoredCreative:900001") == "900001"
    assert urn_id(0) == "" and urn_id("") == "" and urn_id(800001) == "800001"


def test_range_date_without_a_year_is_the_epoch_day() -> None:
    assert range_date(None) == date(1970, 1, 1) and range_date({}) == date(1970, 1, 1)
    assert range_date({"year": 2024, "month": 2, "day": 29}) == date(2024, 2, 29)


# --- instants are UTC ---


def test_stamps_are_utc_instants_from_epoch_milliseconds() -> None:
    assert stamp(1790812800000) == datetime(2026, 10, 1, tzinfo=UTC)
    assert stamp("1790812800000") == datetime(2026, 10, 1, tzinfo=UTC)
    assert stamp(1790812799999) == datetime(2026, 9, 30, 23, 59, 59, 999000, tzinfo=UTC)
    assert stamp(None) == EPOCH and stamp(0) == EPOCH
    assert stamp(1790812800000).utcoffset() is not None


def test_lead_window_bounds_are_utc_midnights_inclusive_to_the_last_millisecond() -> None:
    assert epoch_ms(date(2026, 10, 1)) == 1790812800000
    assert epoch_ms(date(2026, 10, 1), end=True) == 1790899199999
    one_day = lead_responses_path("1", Window(date(2026, 10, 1), date(2026, 10, 1)))
    assert "submittedAtTimeRange=(start:1790812800000,end:1790899199999)" in one_day


def test_lead_submitted_a_millisecond_before_midnight_utc_dates_to_that_day() -> None:
    lead = shape_lead_response(ACCOUNT, {"id": "urn:li:leadFormResponse:1", "submittedAt": 1790899199999})
    assert lead["date"] == date(2026, 10, 1) and lead["submitted_at"].tzinfo is not None
    after = shape_lead_response(ACCOUNT, {"id": "urn:li:leadFormResponse:2", "submittedAt": 1790899200000})
    assert after["date"] == date(2026, 10, 2)


def test_lead_with_no_entity_form_or_answers() -> None:
    lead = shape_lead_response(
        ACCOUNT,
        {
            "id": "urn:li:leadFormResponse:9",
            "submittedAt": 1790845200000,
            "associatedEntity": None,
            "formResponse": None,
            "versionedLeadGenFormUrn": None,
        },
    )
    assert lead["campaign_id"] == "" and lead["creative_id"] == "" and lead["form_id"] == ""
    assert lead["answers"] == "[]" and lead["answer_count"] == 0 and lead["lead_type"] == ""


# --- the version pin ---


def test_a_december_version_sunsets_on_the_first_of_the_next_december() -> None:
    status = check_version("202612", date(2027, 1, 1))
    assert status.released == date(2026, 12, 1) and status.sunset == date(2027, 12, 1)
    assert status.months_left == 11 and not status.expiring and not status.expired


@pytest.mark.parametrize("version", ["202600", "202613", "20261", "2026100", "abcdef", ""])
def test_malformed_versions_are_refused(version: str) -> None:
    with pytest.raises(ValueError, match="YYYYMM"):
        check_version(version, date(2026, 11, 1))


def test_the_day_before_sunset_is_expiring_and_sunset_day_is_expired() -> None:
    last = check_version("202610", date(2027, 9, 30))
    assert last.expiring and not last.expired and last.months_left == 0
    gone = check_version("202610", date(2027, 10, 1))
    assert gone.expired and not gone.expiring and gone.months_left == 0


def test_exactly_three_months_before_sunset_warns() -> None:
    assert check_version("202610", date(2027, 7, 1)).expiring


@pytest.mark.xfail(
    strict=True,
    reason="BUG: check_version floors months_left, so it warns up to ~4 months before sunset, not within 3",
)
@pytest.mark.parametrize("today", [date(2027, 6, 2), date(2027, 6, 15), date(2027, 6, 30)])
def test_more_than_three_months_before_sunset_does_not_warn(today: date) -> None:
    """version.py promises a warning "three months before sunset" (THREADS T8: "within 3 months"). On these
    days the sunset (2027-10-01) is more than three months away."""
    assert not check_version("202610", today).expiring
