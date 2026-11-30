"""Twenty edge cases in the row shapers: money in micros, timestamps and their time zones, empty, null and odd
values, the column contract (every hinted column present, never NULL) and deterministic output."""

from __future__ import annotations

import copy
import json
from collections.abc import Callable, Mapping
from datetime import UTC, datetime, timedelta, timezone
from decimal import Decimal
from typing import Any

import pytest

from omw.sources.twenty.activity import (
    NOTE_COLUMNS,
    NOTE_TARGET_COLUMNS,
    TASK_COLUMNS,
    TASK_TARGET_COLUMNS,
    shape_note,
    shape_note_target,
    shape_task,
    shape_task_target,
)
from omw.sources.twenty.shapes import (
    COMPANY_COLUMNS,
    EPOCH,
    OPPORTUNITY_COLUMNS,
    PERSON_COLUMNS,
    shape_company,
    shape_opportunity,
    shape_person,
)
from omw.sources.twenty.source import sync_windows_resource
from omw.sources.twenty.timeline import TIMELINE_ACTIVITY_COLUMNS, shape_timeline_activity
from tests.unit.twenty.conftest import fixture

SHAPERS: list[tuple[Callable[[Mapping[str, Any]], dict[str, Any]], Mapping[str, Any]]] = [
    (shape_company, COMPANY_COLUMNS),
    (shape_person, PERSON_COLUMNS),
    (shape_opportunity, OPPORTUNITY_COLUMNS),
    (shape_note, NOTE_COLUMNS),
    (shape_task, TASK_COLUMNS),
    (shape_note_target, NOTE_TARGET_COLUMNS),
    (shape_task_target, TASK_TARGET_COLUMNS),
    (shape_timeline_activity, TIMELINE_ACTIVITY_COLUMNS),
]
IDS = [shaper.__name__ for shaper, _ in SHAPERS]
NULLABLE_FIELDS = (
    "name",
    "amount",
    "annualRecurringRevenue",
    "domainName",
    "employees",
    "idealCustomerProfile",
    "accountOwnerId",
    "emails",
    "jobTitle",
    "city",
    "companyId",
    "personId",
    "opportunityId",
    "noteId",
    "taskId",
    "pointOfContactId",
    "stage",
    "closeDate",
    "title",
    "body",
    "bodyV2",
    "status",
    "dueAt",
    "assigneeId",
    "createdBy",
    "createdAt",
    "updatedAt",
    "deletedAt",
    "campaignKey",
    "utmSource",
    "utmMedium",
    "utmCampaign",
    "happensAt",
    "properties",
    "timelineActivityTypeSnapshot",
    "linkedRecordId",
    "linkedRecordCachedName",
    "workspaceMemberId",
)
"""Every optional field the shapers read, sent as an explicit JSON null."""


def _opp(amount: Any, **extra: Any) -> dict[str, Any]:
    return shape_opportunity({"id": "o1", "amount": amount, **extra})


@pytest.mark.parametrize(("shaper", "columns"), SHAPERS, ids=IDS)
def test_a_bare_record_still_fills_every_column_with_a_non_null_default(
    shaper: Callable[[Mapping[str, Any]], dict[str, Any]], columns: Mapping[str, Any]
) -> None:
    """Every column is hinted ``nullable: False``: a record with nothing but its id must not put a NULL in."""
    row = shaper({"id": "rec-1"})
    assert set(row) == set(columns)
    assert all(value is not None for value in row.values())
    assert row["id"] == "rec-1" and row["source"] == "twenty"
    assert row["created_at"] == EPOCH and row["updated_at"] == EPOCH and row["deleted_at"] == EPOCH


@pytest.mark.parametrize(("shaper", "columns"), SHAPERS, ids=IDS)
def test_explicit_nulls_everywhere_still_fill_every_column(
    shaper: Callable[[Mapping[str, Any]], dict[str, Any]], columns: Mapping[str, Any]
) -> None:
    nulls = dict.fromkeys(NULLABLE_FIELDS)
    row = shaper({"id": "rec-1", **nulls})
    assert set(row) == set(columns) and all(value is not None for value in row.values())


@pytest.mark.parametrize(("shaper", "columns"), SHAPERS, ids=IDS)
def test_the_id_is_text_even_when_the_api_sends_a_number(
    shaper: Callable[[Mapping[str, Any]], dict[str, Any]], columns: Mapping[str, Any]
) -> None:
    assert shaper({"id": 42})["id"] == "42"


def test_micros_become_exact_decimal_units() -> None:
    assert _opp({"amountMicros": 1_500_000, "currencyCode": "EUR"})["amount"] == Decimal("1.5")
    assert _opp({"amountMicros": 1, "currencyCode": "EUR"})["amount"] == Decimal("0.000001")
    assert _opp({"amountMicros": 999_999, "currencyCode": "EUR"})["amount"] == Decimal("0.999999")
    big = _opp({"amountMicros": 123_456_789_012_345_678, "currencyCode": "JPY"})
    assert big["amount"] == Decimal("123456789012.345678") and big["currency"] == "JPY"
    assert isinstance(big["amount"], Decimal)


def test_micros_sent_as_a_string_or_negative_are_read_the_same() -> None:
    assert _opp({"amountMicros": "2500000", "currencyCode": "USD"})["amount"] == Decimal("2.5")
    assert _opp({"amountMicros": -3_000_000, "currencyCode": "USD"})["amount"] == Decimal("-3")


def test_missing_or_empty_money_is_zero_with_its_currency_kept() -> None:
    assert (_opp({"amountMicros": None, "currencyCode": "EUR"})["amount"], "EUR") == (Decimal(0), "EUR")
    assert _opp({"amountMicros": "", "currencyCode": "EUR"})["amount"] == Decimal(0)
    assert _opp({"amountMicros": 0, "currencyCode": "EUR"})["currency"] == "EUR"
    assert (_opp({})["amount"], _opp({})["currency"]) == (Decimal(0), "")
    no_currency = _opp({"amountMicros": 5_000_000, "currencyCode": None})
    assert no_currency["amount"] == Decimal(5) and no_currency["currency"] == ""
    assert (_opp(None)["amount"], _opp(None)["currency"]) == (Decimal(0), "")
    assert (_opp("12.50")["amount"], _opp("12.50")["currency"]) == (Decimal(0), "")


def test_company_revenue_is_read_from_micros_like_the_opportunity_amount() -> None:
    row = shape_company(
        {"id": "c", "annualRecurringRevenue": {"amountMicros": 750_000, "currencyCode": "GBP"}}
    )
    assert row["annual_recurring_revenue"] == Decimal("0.75") and row["currency"] == "GBP"


def test_z_and_offset_timestamps_are_the_same_utc_instant() -> None:
    zulu = shape_company({"id": "c", "updatedAt": "2026-10-01T10:00:00.000Z"})["updated_at"]
    offset = shape_company({"id": "c", "updatedAt": "2026-10-01T18:00:00+08:00"})["updated_at"]
    negative = shape_company({"id": "c", "updatedAt": "2026-10-01T05:00:00-05:00"})["updated_at"]
    assert zulu == offset == negative == datetime(2026, 10, 1, 10, 0, tzinfo=UTC)
    assert all(ts.tzinfo is not None for ts in (zulu, offset, negative))


def test_a_timestamp_without_an_offset_is_taken_as_utc() -> None:
    naive = shape_company({"id": "c", "updatedAt": "2026-10-01T10:00:00"})["updated_at"]
    assert naive == datetime(2026, 10, 1, 10, 0, tzinfo=UTC) and naive.utcoffset() == timedelta(0)


def test_milliseconds_are_kept_on_the_cursor_column() -> None:
    row = shape_company({"id": "c", "updatedAt": "2026-10-01T10:00:00.789Z"})
    assert row["updated_at"] == datetime(2026, 10, 1, 10, 0, 0, 789_000, tzinfo=UTC)


def test_a_close_date_without_a_time_is_midnight_utc() -> None:
    row = _opp(None, closeDate="2026-11-15")
    assert row["close_date"] == datetime(2026, 11, 15, tzinfo=UTC)


def test_a_due_date_in_another_zone_keeps_its_instant() -> None:
    task = shape_task({"id": "t", "dueAt": "2026-10-03T00:30:00+09:30"})
    assert task["due_at"] == datetime(2026, 10, 2, 15, 0, tzinfo=UTC)
    assert task["due_at"] == datetime(2026, 10, 3, 0, 30, tzinfo=timezone(timedelta(hours=9, minutes=30)))


def test_composite_fields_in_either_form_or_missing() -> None:
    assert shape_company({"id": "c", "domainName": "legacy.example"})["domain"] == "legacy.example"
    assert shape_company({"id": "c", "domainName": {"primaryLinkUrl": None}})["domain"] == ""
    assert shape_company({"id": "c", "domainName": None})["domain"] == ""
    person = shape_person({"id": "p", "name": "Ada Lovelace", "emails": None})
    assert (person["first_name"], person["last_name"], person["email"]) == ("", "", "")
    partial = shape_person({"id": "p", "name": {"firstName": "Ada"}, "emails": {"primaryEmail": None}})
    assert (partial["first_name"], partial["last_name"], partial["email"]) == ("Ada", "", "")


def test_counts_and_flags_from_odd_values() -> None:
    assert shape_company({"id": "c", "employees": "120"})["employees"] == 120
    assert shape_company({"id": "c", "employees": None})["employees"] == 0
    assert shape_company({"id": "c", "idealCustomerProfile": None})["ideal_customer_profile"] is False


def test_attribution_values_that_are_not_text_are_carried_as_text() -> None:
    row = shape_opportunity({"id": "o", "campaignKey": 23850001, "utmSource": None, "utmMedium": ""})
    assert row["campaign_key"] == "23850001" and row["utm_source"] == "" and row["utm_medium"] == ""


def test_note_bodies_from_either_body_field() -> None:
    assert shape_note({"id": "n", "bodyV2": {"markdown": "**hi**", "blocknote": "[]"}})["body"] == "**hi**"
    assert shape_note({"id": "n", "body": "plain"})["body"] == "plain"
    assert shape_note({"id": "n", "bodyV2": {"markdown": None}})["body"] == ""
    assert shape_note({"id": "n", "createdBy": "not an actor"})["created_by"] == ""


@pytest.mark.parametrize(
    ("event", "object_name", "action", "linked"),
    [
        ("company.deleted", "company", "deleted", False),
        ("linked-task.created", "task", "created", True),
        ("myCustomObject.restored", "myCustomObject", "restored", False),
        ("custom.object.updated", "custom.object", "updated", False),
        ("calendarEvent", "", "", False),
        ("", "", "", False),
    ],
)
def test_timeline_event_names_split_into_object_and_action(
    event: str, object_name: str, action: str, linked: bool
) -> None:
    row = shape_timeline_activity({"id": "e", "name": event})
    assert (row["event"], row["object_name"], row["action"], row["is_linked"]) == (
        event,
        object_name,
        action,
        linked,
    )


def test_timeline_properties_that_are_not_an_object_are_dropped_not_fatal() -> None:
    for bad in ("{not json", "[1, 2]", "null", 7, ["diff"]):
        row = shape_timeline_activity({"id": "e", "name": "person.updated", "properties": bad})
        assert row["properties"] == "" and row["changed_fields"] == ""
    nested = shape_timeline_activity(
        {"id": "e", "properties": json.dumps({"diff": json.dumps({"stage": {"before": "A", "after": "B"}})})}
    )
    assert (nested["stage_before"], nested["stage_after"], nested["changed_fields"]) == ("A", "B", "stage")


def test_timeline_happens_at_falls_back_to_created_at_then_the_epoch() -> None:
    created = {"id": "e", "createdAt": "2026-10-02T03:00:00+02:00"}
    assert shape_timeline_activity(created)["happens_at"] == datetime(2026, 10, 2, 1, 0, tzinfo=UTC)
    assert shape_timeline_activity({"id": "e", "happensAt": ""})["happens_at"] == EPOCH


def test_timeline_targets_prefer_the_newer_field_and_read_the_older_one() -> None:
    row = shape_timeline_activity({"id": "e", "targetPersonId": "new", "personId": "old", "taskId": "t1"})
    assert row["person_id"] == "new" and row["task_id"] == "t1"
    assert row["company_id"] == row["opportunity_id"] == row["note_id"] == ""


def test_timeline_properties_serialise_the_same_whatever_the_key_order() -> None:
    one = {"diff": {"b": {"before": 1, "after": 2}, "a": {"before": "x", "after": "y"}}}
    two = {"diff": {"a": {"after": "y", "before": "x"}, "b": {"after": 2, "before": 1}}}
    first = shape_timeline_activity({"id": "e", "properties": one})
    second = shape_timeline_activity({"id": "e", "properties": json.dumps(two)})
    assert first["properties"] == second["properties"] and first["changed_fields"] == "a,b"


@pytest.mark.parametrize(
    ("name", "shaper"),
    [
        ("companies_page_1", shape_company),
        ("people", shape_person),
        ("opportunities", shape_opportunity),
        ("notes", shape_note),
        ("tasks", shape_task),
        ("timeline_activities", shape_timeline_activity),
    ],
)
def test_shaping_is_pure_and_repeatable(name: str, shaper: Callable[[Mapping[str, Any]], Any]) -> None:
    """A re-run shapes the same response to the same rows, and never alters the response it read."""
    records = next(iter(fixture(name)["data"].values()))
    before = copy.deepcopy(records)
    assert [shaper(r) for r in records] == [shaper(r) for r in records]
    assert records == before


def test_the_sync_log_row_is_an_incremental_run_stamped_in_utc() -> None:
    before = datetime.now(tz=UTC)
    rows = list(sync_windows_resource())
    assert len(rows) == 1 and rows[0]["mode"] == "incremental"
    loaded_at = rows[0]["loaded_at"]
    assert loaded_at.utcoffset() == timedelta(0) and before <= loaded_at <= datetime.now(tz=UTC)
