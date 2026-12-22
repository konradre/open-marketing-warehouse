"""Twenty edge cases across runs: the cursor filters and their time zones, a failed run that must not move
the cursor, an identical re-run, records at the cursor boundary, the deleted pass's own cursor, and the merge
contract (one row per id) on every table."""

from __future__ import annotations

import json
import time
from datetime import UTC, datetime, timedelta, timezone, tzinfo
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, urlparse

import dlt
import pytest
import responses

from omw.pipelines.twenty import run_daily
from omw.sources.twenty import twenty
from omw.sources.twenty.source import (
    DELETED_PREFIX,
    OBJECTS,
    default_session,
    deleted_at_filter,
    updated_at_filter,
)
from tests.unit.twenty.conftest import BASE_URL, REST, body, register_api


def _session(max_attempts: int = 2) -> Any:
    return default_session(max_attempts=max_attempts, backoff_factor=0.0)


def _pipeline(tmp_path: Path, name: str) -> dlt.Pipeline:
    return dlt.pipeline(
        pipeline_name=name,
        destination=dlt.destinations.dummy(completed_prob=1.0),
        dataset_name="twenty",
        pipelines_dir=str(tmp_path),
    )


def _run(pipeline: dlt.Pipeline, **kwargs: Any) -> dict[str, int]:
    return run_daily(pipeline, base_url=BASE_URL, api_key="k", session=_session(), marts_sql=None, **kwargs)


def _filters(path: str, deleted: bool = False) -> list[str]:
    """The ``filter`` of each request to ``path`` in the live (or deleted) pass, in order."""
    out = []
    for call in responses.calls:
        url = urlparse(str(call.request.url))
        if url.path.endswith(f"/rest/{path}"):
            value = parse_qs(url.query).get("filter", [""])[0]
            if ("deletedAt" in value) == deleted:
                out.append(value)
    return out


def _companies_page(*records: tuple[str, str]) -> str:
    return json.dumps(
        {
            "data": {
                "companies": [{"id": i, "name": i, "updatedAt": u, "deletedAt": None} for i, u in records]
            },
            "pageInfo": {
                "hasNextPage": False,
                "startCursor": None,
                "endCursor": records[-1][0] if records else None,
            },
        }
    )


def _after(cursor: str) -> Any:
    return responses.matchers.query_param_matcher({"starting_after": cursor}, strict_match=False)


def _live_pass(request: Any) -> tuple[bool, str]:
    value = parse_qs(urlparse(str(request.url)).query).get("filter", [""])[0]
    return "deletedAt" not in value, "the deleted pass"


# --- the filters -------------------------------------------------------------------------------------------


def test_a_cursor_in_another_zone_is_sent_as_the_same_utc_instant() -> None:
    perth = timezone(timedelta(hours=8))
    assert (
        updated_at_filter(datetime(2026, 10, 1, 18, 0, tzinfo=perth))
        == 'updatedAt[gte]:"2026-10-01T10:00:00Z"'
    )
    assert deleted_at_filter(datetime(2026, 10, 1, 5, 0, tzinfo=timezone(timedelta(hours=-5)))) == (
        'and(deletedAt[is]:NOT_NULL,deletedAt[gte]:"2026-10-01T10:00:00Z")'
    )


def test_a_cursor_with_milliseconds_never_asks_from_later_than_itself() -> None:
    """The filter drops the fraction; with ``gte`` that asks from a little earlier, never later."""
    cursor = datetime(2026, 10, 1, 10, 0, 0, 999_000, tzinfo=UTC)
    sent = updated_at_filter(cursor).removeprefix('updatedAt[gte]:"').removesuffix('"')
    assert datetime.fromisoformat(sent.replace("Z", "+00:00")) <= cursor


@pytest.fixture
def _local_zone_not_utc(monkeypatch: pytest.MonkeyPatch) -> Any:
    monkeypatch.setenv("TZ", "Asia/Kolkata")
    time.tzset()
    yield
    monkeypatch.undo()
    time.tzset()


@pytest.mark.usefixtures("_local_zone_not_utc")
def test_a_naive_cursor_is_read_as_utc_like_every_naive_twenty_timestamp() -> None:
    naive = datetime(2026, 10, 1, 10, 0)
    assert updated_at_filter(naive) == 'updatedAt[gte]:"2026-10-01T10:00:00Z"'
    assert deleted_at_filter(naive) == 'and(deletedAt[is]:NOT_NULL,deletedAt[gte]:"2026-10-01T10:00:00Z")'


@pytest.mark.usefixtures("_local_zone_not_utc")
def test_a_naive_cursor_near_midnight_keeps_its_utc_date() -> None:
    """Kolkata is UTC+5:30: read as local, 00:10 would slip to the previous UTC day."""
    naive = datetime(2026, 10, 1, 0, 10, 0, 999_000)
    assert updated_at_filter(naive) == 'updatedAt[gte]:"2026-10-01T00:10:00Z"'
    assert deleted_at_filter(naive) == 'and(deletedAt[is]:NOT_NULL,deletedAt[gte]:"2026-10-01T00:10:00Z")'


class _NoOffset(tzinfo):
    """A zone object that names no offset: Python counts such a datetime as naive."""

    def utcoffset(self, dt: datetime | None) -> timedelta | None:
        return None

    def dst(self, dt: datetime | None) -> timedelta | None:
        return None

    def tzname(self, dt: datetime | None) -> str | None:
        return None


@pytest.mark.usefixtures("_local_zone_not_utc")
def test_a_cursor_whose_zone_gives_no_offset_is_read_as_utc_too() -> None:
    cursor = datetime(2026, 10, 1, 10, 0, tzinfo=_NoOffset())
    assert updated_at_filter(cursor) == 'updatedAt[gte]:"2026-10-01T10:00:00Z"'


@pytest.mark.usefixtures("_local_zone_not_utc")
def test_the_naive_epoch_start_and_the_aware_one_ask_from_the_same_instant() -> None:
    assert updated_at_filter(datetime(1970, 1, 1)) == updated_at_filter(datetime(1970, 1, 1, tzinfo=UTC))
    assert updated_at_filter(datetime(1970, 1, 1)) == 'updatedAt[gte]:"1970-01-01T00:00:00Z"'


@pytest.mark.usefixtures("_local_zone_not_utc")
def test_an_aware_cursor_is_unchanged_by_the_host_zone() -> None:
    perth = timezone(timedelta(hours=8))
    assert (
        updated_at_filter(datetime(2026, 10, 1, 18, 0, tzinfo=perth))
        == 'updatedAt[gte]:"2026-10-01T10:00:00Z"'
    )


def test_a_string_cursor_is_sent_as_given() -> None:
    assert updated_at_filter("2026-10-01T10:00:00Z") == 'updatedAt[gte]:"2026-10-01T10:00:00Z"'
    assert deleted_at_filter("2026-10-01T10:00:00Z") == (
        'and(deletedAt[is]:NOT_NULL,deletedAt[gte]:"2026-10-01T10:00:00Z")'
    )


# --- across runs -------------------------------------------------------------------------------------------


@responses.activate
def test_a_run_that_fails_on_page_two_keeps_the_old_cursor_and_the_next_run_reloads_everything(
    tmp_path: Path,
) -> None:
    # Page 2 of companies fails on every attempt: the run must fail, and nothing it read may move the cursor.
    # Registered first, so they answer before the recorded page 2 (one registered answer per attempt).
    for _ in range(3):
        responses.get(
            f"{REST}companies",
            status=503,
            json={"message": "unavailable"},
            match=[_after("cursor-companies-2")],
        )
    register_api(responses)
    pipeline = _pipeline(tmp_path, "twenty_edge_failed")
    with pytest.raises(Exception, match="503"):
        _run(pipeline)
    responses.reset()
    register_api(responses)
    counts = _run(pipeline)
    assert _filters("companies")[0] == 'updatedAt[gte]:"1970-01-01T00:00:00Z"'
    assert counts["companies"] == 3


@responses.activate
def test_an_identical_re_run_asks_from_the_newest_record_and_loads_no_second_copy(tmp_path: Path) -> None:
    register_api(responses)
    pipeline = _pipeline(tmp_path, "twenty_edge_rerun")
    first = _run(pipeline)
    assert first["companies"] == 3 and first["notes"] == 2
    responses.reset()
    register_api(responses)  # the API answers exactly as before
    second = _run(pipeline)
    assert _filters("companies")[0] == 'updatedAt[gte]:"2026-10-03T16:45:00Z"'
    assert _filters("notes")[0] == 'updatedAt[gte]:"2026-10-02T15:30:00Z"'
    # Records at or before the cursor were loaded already: nothing is loaded twice.
    for table in ("companies", "people", "opportunities", "notes", "tasks", "note_targets", "task_targets"):
        assert second.get(table, 0) == 0, table
    assert second["sync_windows"] == 1  # the run is still logged


@responses.activate
def test_a_new_record_at_the_cursor_instant_is_not_lost(tmp_path: Path) -> None:
    pipeline = _pipeline(tmp_path, "twenty_edge_boundary")
    register_api(responses)
    _run(pipeline)
    responses.reset()
    responses.get(
        f"{REST}companies",
        body=_companies_page(
            ("11111111-aaaa-4bbb-8ccc-000000000003", "2026-10-03T16:45:00.000Z"),  # seen last run
            ("11111111-aaaa-4bbb-8ccc-000000000004", "2026-10-03T16:45:00.000Z"),  # new, same instant
            ("11111111-aaaa-4bbb-8ccc-000000000005", "2026-10-03T16:45:00.500Z"),  # new, same second
        ),
        content_type="application/json",
        match=[_live_pass],
    )
    register_api(responses)
    counts = _run(pipeline)
    assert _filters("companies")[0] == 'updatedAt[gte]:"2026-10-03T16:45:00Z"'
    assert counts["companies"] == 2  # 0004 and 0005; 0003 was loaded by the first run


@responses.activate
def test_the_deleted_pass_moves_its_own_cursor_and_leaves_the_live_one(tmp_path: Path) -> None:
    pipeline = _pipeline(tmp_path, "twenty_edge_deleted")
    register_api(responses, deleted_opportunities="opportunities_deleted")
    counts = _run(pipeline)
    assert counts["opportunities"] == 4  # three live rows and one soft-deleted row, one table
    responses.reset()
    register_api(responses, deleted_opportunities="opportunities_deleted")
    counts = _run(pipeline)
    assert _filters("opportunities", deleted=True)[0] == (
        'and(deletedAt[is]:NOT_NULL,deletedAt[gte]:"2026-10-04T10:00:00Z")'
    )
    # The deleted row's later updatedAt must not push the live cursor past live changes it never saw.
    assert _filters("opportunities")[0] == 'updatedAt[gte]:"2026-10-03T08:00:00Z"'
    assert counts.get("opportunities", 0) == 0


@responses.activate
def test_a_restored_record_comes_back_live_with_no_deletion_date(tmp_path: Path) -> None:
    dlt.pipeline(
        "twenty_edge_restored", destination=dlt.destinations.dummy(), pipelines_dir=str(tmp_path)
    ).activate()
    deleted = json.loads(body("opportunities_deleted"))["data"]["opportunities"][0]
    restored = {**deleted, "deletedAt": None, "updatedAt": "2026-10-05T09:00:00.000Z"}
    responses.get(
        f"{REST}opportunities",
        json={"data": {"opportunities": [restored]}, "pageInfo": {"hasNextPage": False, "endCursor": None}},
    )
    source = twenty(base_url=BASE_URL, api_key="k", session=_session())
    rows = list(source.resources["opportunities"])
    assert [r["id"] for r in rows] == [deleted["id"]]
    assert rows[0]["deleted_at"] == datetime(1970, 1, 1, tzinfo=UTC)


# --- the merge contract ------------------------------------------------------------------------------------


@pytest.mark.parametrize("name", list(OBJECTS))
def test_every_live_and_deleted_pass_merges_on_id_into_the_objects_table(name: str) -> None:
    """A restated record replaces its row (merge on ``id``); it never lands as a second copy."""
    source = twenty(base_url=BASE_URL, api_key="k", session=_session())
    for resource_name in (name, f"{DELETED_PREFIX}{name}"):
        hints: dict[str, Any] = dict(source.resources[resource_name].compute_table_schema())
        assert hints["name"] == name, resource_name
        assert hints["write_disposition"] == "merge", resource_name
        assert [c for c, h in hints["columns"].items() if h.get("primary_key")] == ["id"], resource_name
        assert all(h.get("nullable") is False for h in hints["columns"].values()), resource_name


def test_the_sync_log_appends_one_row_per_run() -> None:
    source = twenty(base_url=BASE_URL, api_key="k", session=_session())
    hints: dict[str, Any] = dict(source.resources["sync_windows"].compute_table_schema())
    assert hints["write_disposition"] == "append"
    assert {c: h["data_type"] for c, h in hints["columns"].items()} == {
        "mode": "text",
        "loaded_at": "timestamp",
    }
