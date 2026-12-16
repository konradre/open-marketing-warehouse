"""Edge cases of entity paging and shaping, and of the lead-ads resource (times, cursors, odd values)."""

from __future__ import annotations

from collections.abc import Iterator
from datetime import UTC, date, datetime, timedelta
from typing import Any

import pytest

from omw.pacing import MetaPacer
from omw.sources.meta_ads import meta_ads
from omw.sources.meta_ads.helpers import (
    InsightsJobError,
    JobPolling,
    export,
    page_entities,
    wait_for_job,
)
from omw.sources.meta_ads.leads import (
    CURSOR_OVERLAP,
    INITIAL_CREATED_TIME,
    cursor,
    lead_params,
    parse_time,
    shape_lead,
)
from omw.sources.windows import Window
from tests.unit.meta_ads.conftest import ACCOUNT, FakeAccount, FakeJob, fixture_rows

WINDOW = Window(date(2026, 10, 1), date(2026, 10, 3))


# ---- paging ----------------------------------------------------------------------------------------------


def _method(rows: list[Any]) -> Any:
    def method(fields: list[str], params: dict[str, Any]) -> list[Any]:
        return rows

    return method


def test_an_empty_list_yields_no_page() -> None:
    assert list(page_entities(_method([]), ("id",), None, page_size=2)) == []


def test_an_exact_multiple_of_the_page_size_leaves_no_empty_last_page() -> None:
    rows = [{"id": str(i)} for i in range(4)]
    assert [len(p) for p in page_entities(_method(rows), ("id",), None, page_size=2)] == [2, 2]


def test_a_short_last_page_and_many_pages_keep_every_row_in_order() -> None:
    rows = [{"id": str(i)} for i in range(7)]
    pages = list(page_entities(_method(rows), ("id",), (), page_size=3))
    assert [len(p) for p in pages] == [3, 3, 1]
    assert [r["id"] for p in pages for r in p] == [str(i) for i in range(7)]


def test_no_states_sends_no_status_filter() -> None:
    seen: list[dict[str, Any]] = []

    def method(fields: list[str], params: dict[str, Any]) -> list[Any]:
        seen.append(params)
        return []

    list(page_entities(method, ("id",), None, 5))
    list(page_entities(method, ("id",), [], 5))
    assert seen == [{"limit": 5}, {"limit": 5}]


def test_sdk_objects_are_exported_to_plain_dicts() -> None:
    class SdkObject:
        def export_all_data(self) -> dict[str, Any]:
            return {"id": "1", "name": "n"}

    assert export(SdkObject()) == {"id": "1", "name": "n"}
    original = {"id": "2"}
    copied = export(original)
    assert copied == original and copied is not original


# ---- report job polling ----------------------------------------------------------------------------------


def test_a_skipped_job_fails() -> None:
    statuses = [{"id": "1", "async_status": "Job Skipped", "async_percent_completion": 0}]
    with pytest.raises(InsightsJobError, match="Job Skipped"):
        wait_for_job(FakeJob([], statuses), JobPolling(), lambda _: None, lambda: 0.0)


def test_a_started_job_is_not_failed_for_starting_late_but_for_never_finishing() -> None:
    now = [0.0]

    def sleep(seconds: float) -> None:
        now[0] += seconds

    running = [{"id": "1", "async_status": "Job Running", "async_percent_completion": 10}] * 50
    polling = JobPolling(
        first_wait_seconds=10, max_wait_seconds=10, max_wait_to_start_seconds=5, max_wait_to_finish_seconds=35
    )
    with pytest.raises(InsightsJobError, match="did not finish"):
        wait_for_job(FakeJob([], running), polling, sleep, lambda: now[0])
    assert now[0] == 40.0


# ---- entities --------------------------------------------------------------------------------------------


class OddEntities(FakeAccount):
    def get_campaigns(self, fields: Any, params: dict[str, Any]) -> Iterator[dict[str, Any]]:
        return iter(
            [
                {
                    "id": "1",
                    "name": "a",
                    "status": "ACTIVE",
                    "effective_status": "ACTIVE",
                    "daily_budget": 5000,
                },
                {
                    "id": "2",
                    "name": "b",
                    "status": "PAUSED",
                    "effective_status": "PAUSED",
                    "daily_budget": None,
                },
                {"id": "3", "name": "c", "status": "ACTIVE", "effective_status": "ACTIVE", "objective": ""},
            ]
        )


def test_entity_budgets_are_strings_of_minor_units_and_absent_ones_are_empty(pacer: MetaPacer) -> None:
    source = meta_ads(
        account_ids=[ACCOUNT],
        accounts={ACCOUNT: OddEntities(pacer=pacer)},
        pacer=pacer,
        window=WINDOW,
        entities=["campaigns"],
        levels=[],
    )
    rows = list(source.resources["campaigns"])
    assert [r["daily_budget"] for r in rows] == ["5000", "", ""]
    assert all(r["lifetime_budget"] == "" and r["buying_type"] == "" for r in rows)
    assert all(r["account_id"] == ACCOUNT for r in rows)  # filled when Meta leaves it out


def test_open_ended_schedules_are_nullable_columns(pacer: MetaPacer) -> None:
    source = meta_ads(
        account_ids=[ACCOUNT], accounts={ACCOUNT: FakeAccount(pacer=pacer)}, pacer=pacer, window=WINDOW
    )
    hints: dict[str, Any] = dict(source.resources["campaigns"].compute_table_schema())
    assert hints["columns"]["stop_time"]["nullable"] is True
    assert hints["columns"]["daily_budget"]["nullable"] is False


# ---- leads -----------------------------------------------------------------------------------------------


def test_a_lead_time_with_an_offset_is_stored_as_the_utc_instant() -> None:
    created = parse_time("2026-10-02T01:30:00+0800")
    assert created == datetime(2026, 10, 1, 17, 30, tzinfo=UTC) and created.tzinfo == UTC
    assert parse_time("2026-10-02T01:30:00Z") == datetime(2026, 10, 2, 1, 30, tzinfo=UTC)
    assert parse_time(None) == INITIAL_CREATED_TIME and parse_time("") == INITIAL_CREATED_TIME


def test_a_lead_with_no_answers_and_missing_fields_is_shaped_with_defaults() -> None:
    row = shape_lead(ACCOUNT, {"id": 23900000000000099, "created_time": "2026-10-01T00:00:00+0000"})
    assert row["id"] == "23900000000000099" and row["field_data"] == "[]" and row["field_count"] == 0
    assert row["is_organic"] is False and row["ad_id"] == "" and row["platform"] == ""
    nulls = shape_lead(ACCOUNT, {"id": "1", "field_data": None, "ad_name": None, "is_organic": None})
    assert nulls["field_data"] == "[]" and nulls["ad_name"] == "" and nulls["is_organic"] is False


def test_lead_params_filter_in_epoch_seconds_of_the_utc_instant() -> None:
    since = datetime(2026, 10, 1, 8, 0, tzinfo=UTC)
    params = lead_params(since, 50)
    assert params["filtering"] == [
        {"field": "time_created", "operator": "GREATER_THAN", "value": int(since.timestamp())}
    ]
    assert params["filtering"][0]["value"] == 1790841600 and params["limit"] == 50


def test_the_cursor_never_goes_before_the_beginning() -> None:
    near = (INITIAL_CREATED_TIME + CURSOR_OVERLAP / 2).isoformat()
    assert cursor({"ad": near}, "ad") == INITIAL_CREATED_TIME
    later = datetime(2026, 10, 3, 12, tzinfo=UTC)
    assert cursor({"ad": later.isoformat()}, "ad") == later - timedelta(hours=1)


class AccountInLosAngeles(FakeAccount):
    """An ad account whose reporting day is Pacific time, as Meta reports it in ``timezone_name``."""

    def api_get(self, fields: Any) -> dict[str, Any]:
        data = super().api_get(fields)
        return {**data, "timezone_name": "America/Los_Angeles", "timezone_offset_hours_utc": -7}


@pytest.mark.xfail(
    strict=True,
    reason="BUG: a lead's date is its UTC day, not the ad account's day that spend is reported on",
)
def test_a_lead_is_dated_by_the_ad_account_day_like_its_spend(pacer: MetaPacer) -> None:
    """SEMANTICS.md: ``date`` is the day in the source's time zone (the ad account). Spend comes dated in the
    account's day; ``cost_per_lead`` joins leads to it on ``date``. A lead submitted at 20:00 Pacific on
    1 October is created 03:00 UTC on 2 October and must count on 1 October."""
    first_ad = fixture_rows("ads")[0]["id"]

    def fetch(account: Any, ad_id: str, params: dict[str, Any]) -> Iterator[dict[str, Any]]:
        if ad_id == first_ad:
            yield {"id": "23900000000000077", "ad_id": ad_id, "created_time": "2026-10-02T03:00:00+0000"}

    source = meta_ads(
        account_ids=[ACCOUNT],
        accounts={ACCOUNT: AccountInLosAngeles(pacer=pacer)},
        pacer=pacer,
        window=WINDOW,
        entities=[],
        levels=[],
        leads=True,
        lead_fetcher=fetch,
    )
    (row,) = list(source.resources["leads"])
    assert row["created_time"] == datetime(2026, 10, 2, 3, tzinfo=UTC)
    assert row["date"] == date(2026, 10, 1)
