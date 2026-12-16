"""Edge cases of the dlt source and the sync drivers: the rolling-window slice replace, re-run idempotence,
per-property empty windows, backfill progress per (property, search type), and odd configuration."""

from __future__ import annotations

from collections.abc import Iterator, Sequence
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any

import dlt
import pytest

from omw.pipelines.search_console import (
    EmptyWindowError,
    row_counts,
    run_backfill,
    run_daily,
    source_state,
)
from omw.sources.search_console import GRAINS, Window, backfill_progress, search_console
from omw.sources.search_console.windows import backfill_chunks
from tests.unit.search_console.conftest import SITE, FakeSearchConsoleClient, fixture_rows

TODAY = date(2026, 10, 14)
FIXTURE_DAYS = Window(date(2026, 10, 1), date(2026, 10, 3))
OTHER = "https://other.test/"


def _pipeline(tmp_path: Path) -> dlt.Pipeline:
    return dlt.pipeline(
        pipeline_name="search_console_edge",
        destination=dlt.destinations.dummy(completed_prob=1.0),
        dataset_name="search_console",
        pipelines_dir=str(tmp_path),
    )


def _merge_key(grain: str, client: FakeSearchConsoleClient) -> list[str]:
    source = search_console(site_urls=[SITE], client=client, window=FIXTURE_DAYS, grains=[grain])
    schema: dict[str, Any] = dict(source.resources[grain].compute_table_schema())
    return [name for name, hint in schema["columns"].items() if hint.get("merge_key")]


def _delete_insert(
    table: list[dict[str, Any]], new: list[dict[str, Any]], key: list[str]
) -> list[dict[str, Any]]:
    """dlt's ``merge`` / ``delete-insert`` with a ``merge_key`` and no ``primary_key``: delete every
    destination row whose merge key appears in the new load, then insert every new row."""
    incoming = {tuple(row[k] for k in key) for row in new}
    return [row for row in table if tuple(row[k] for k in key) not in incoming] + new


def _rows(
    client: FakeSearchConsoleClient, grain: str, window: Window = FIXTURE_DAYS, **kw: Any
) -> list[dict[str, Any]]:
    source = search_console(
        site_urls=kw.pop("site_urls", [SITE]), client=client, window=window, grains=[grain], **kw
    )
    return list(source.resources[grain])


class _DroppingClient(FakeSearchConsoleClient):
    """Serves the fixtures but omits some days, or every row of some properties / search types."""

    def __init__(self) -> None:
        super().__init__()
        self.drop_days: set[str] = set()
        self.empty_sites: set[str] = set()
        self.fail_search_types: set[str] = set()

    def query(
        self,
        site_url: str,
        start: date,
        end: date,
        dimensions: Sequence[str],
        search_type: str = "web",
        data_state: str = "all",
    ) -> Iterator[dict[str, Any]]:
        if search_type in self.fail_search_types:
            raise ConnectionError(f"simulated outage for {search_type}")
        rows = super().query(site_url, start, end, dimensions, search_type, data_state)
        if site_url in self.empty_sites:
            list(rows)
            return
        for row in rows:
            if row["keys"][0] not in self.drop_days:
                yield row


# --- the rolling-window slice replace -------------------------------------------------------------------


def test_restated_day_replaces_the_old_row_instead_of_adding_one(
    fake_client: FakeSearchConsoleClient,
) -> None:
    key = _merge_key("core", fake_client)
    table = _delete_insert([], _rows(fake_client, "core"), key)
    fake_client.restated["core"] = fixture_rows("core_restated_2026-10-02")
    table = _delete_insert(table, _rows(fake_client, "core"), key)

    by_day = {row["date"]: row for row in table}
    assert len(table) == 3 and len(by_day) == 3
    assert by_day[date(2026, 10, 2)]["clicks"] == 135
    assert by_day[date(2026, 10, 2)]["ctr"] == 0.051923
    assert by_day[date(2026, 10, 1)]["clicks"] == 100 and by_day[date(2026, 10, 3)]["clicks"] == 90


def test_rerun_of_the_same_window_is_idempotent(fake_client: FakeSearchConsoleClient) -> None:
    for grain in GRAINS:
        key = _merge_key(grain, fake_client)
        once = _delete_insert([], _rows(fake_client, grain), key)
        twice = _delete_insert(once, _rows(fake_client, grain), key)
        assert sorted(map(repr, twice)) == sorted(map(repr, once)), grain


def test_a_narrower_window_leaves_days_outside_it_untouched(fake_client: FakeSearchConsoleClient) -> None:
    key = _merge_key("countries", fake_client)
    table = _delete_insert([], _rows(fake_client, "countries"), key)
    fake_client.restated["countries"] = [
        {"keys": ["2026-10-03", "usa"], "clicks": 1, "impressions": 2, "ctr": 0.5, "position": 1.0}
    ]
    table = _delete_insert(
        table, _rows(fake_client, "countries", Window(date(2026, 10, 3), date(2026, 10, 3))), key
    )
    days = sorted(row["date"] for row in table)
    assert days.count(date(2026, 10, 1)) == 2 and days.count(date(2026, 10, 2)) == 2
    assert [(r["country"], r["clicks"]) for r in table if r["date"] == date(2026, 10, 3)] == [("usa", 1)]


def test_restatement_that_drops_a_breakdown_row_removes_it(fake_client: FakeSearchConsoleClient) -> None:
    """Google anonymises a query on a later pull: the day's slice is replaced, so the old query row goes."""
    key = _merge_key("queries", fake_client)
    table = _delete_insert([], _rows(fake_client, "queries"), key)
    first_day = [row for row in fixture_rows("queries") if row["keys"][0] == "2026-10-01"]
    fake_client.restated["queries"] = first_day[:1]
    table = _delete_insert(table, _rows(fake_client, "queries"), key)
    assert len([r for r in table if r["date"] == date(2026, 10, 1)]) == 1


@pytest.mark.xfail(
    strict=True,
    reason="BUG: merge_key is (site_url, search_type, date), so a day the re-pull no longer returns keeps "
    "its stale rows; the (source, report, window) slice is not replaced",
)
def test_day_missing_from_the_repull_is_cleared_from_the_window_slice() -> None:
    client = _DroppingClient()
    key = _merge_key("countries", client)
    table = _delete_insert([], _rows(client, "countries"), key)
    client.drop_days = {"2026-10-03"}  # every country row of that day now under the privacy threshold
    table = _delete_insert(table, _rows(client, "countries"), key)
    assert [r for r in table if r["date"] == date(2026, 10, 3)] == []


def test_restated_rows_are_unique_per_grain_key_within_one_load(fake_client: FakeSearchConsoleClient) -> None:
    for grain in GRAINS.values():
        rows = _rows(fake_client, grain.name, search_types=["web", "image"], site_urls=[SITE, OTHER])
        keys = [tuple(row[k] for k in grain.sort_key) for row in rows]
        assert len(keys) == len(set(keys)), grain.name


# --- sync log and options ---------------------------------------------------------------------------------


def test_sync_windows_rows_carry_the_window_and_a_utc_load_time(fake_client: FakeSearchConsoleClient) -> None:
    before = datetime.now(tz=UTC)
    source = search_console(
        site_urls=[SITE, OTHER],
        search_types=["web", "news"],
        client=fake_client,
        today=TODAY,
        grains=["core"],
    )
    rows = list(source.resources["sync_windows"])
    assert {(r["site_url"], r["search_type"]) for r in rows} == {
        (SITE, "web"),
        (SITE, "news"),
        (OTHER, "web"),
        (OTHER, "news"),
    }
    for row in rows:
        assert row["mode"] == "daily"
        assert (row["window_start"], row["window_end"]) == (date(2026, 10, 4), date(2026, 10, 13))
        assert row["loaded_at"].tzinfo is not None and row["loaded_at"].utcoffset().total_seconds() == 0
        assert before <= row["loaded_at"] <= datetime.now(tz=UTC)


def test_data_state_final_reaches_every_query(fake_client: FakeSearchConsoleClient) -> None:
    source = search_console(site_urls=[SITE], client=fake_client, window=FIXTURE_DAYS, data_state="final")
    for name in GRAINS:
        list(source.resources[name])
    assert len(fake_client.calls) == len(GRAINS)
    assert {c["data_state"] for c in fake_client.calls} == {"final"}


def test_explicit_window_wins_over_today(fake_client: FakeSearchConsoleClient) -> None:
    source = search_console(
        site_urls=[SITE], client=fake_client, window=FIXTURE_DAYS, today=TODAY, grains=["core"]
    )
    assert len(list(source.resources["core"])) == 3
    assert (fake_client.calls[0]["start"], fake_client.calls[0]["end"]) == (
        FIXTURE_DAYS.start,
        FIXTURE_DAYS.end,
    )


def test_empty_site_urls_are_rejected(fake_client: FakeSearchConsoleClient) -> None:
    with pytest.raises(ValueError, match="site_url"):
        search_console(site_urls=[], client=fake_client)


@pytest.mark.xfail(
    strict=True,
    reason="BUG: a single property passed as a string is iterated character by character, one query per "
    "character, instead of being rejected or treated as one property",
)
def test_a_single_property_string_is_not_split_into_characters(fake_client: FakeSearchConsoleClient) -> None:
    try:
        source = search_console(site_urls=SITE, client=fake_client, window=FIXTURE_DAYS, grains=["core"])
        list(source.resources["core"])
    except ValueError:
        return  # rejecting it outright is correct too
    assert {c["site_url"] for c in fake_client.calls} == {SITE}


@pytest.mark.xfail(
    strict=True,
    reason="BUG: a property listed twice is fetched twice and its rows loaded twice in one load "
    "(delete-insert keeps both copies), duplicating every day",
)
def test_a_property_listed_twice_loads_each_day_once(fake_client: FakeSearchConsoleClient) -> None:
    rows = _rows(fake_client, "core", site_urls=[SITE, SITE])
    assert len(rows) == FIXTURE_DAYS.days


# --- daily driver -----------------------------------------------------------------------------------------


def test_daily_rerun_is_idempotent_and_logs_one_sync_per_run(
    tmp_path: Path, fake_client: FakeSearchConsoleClient
) -> None:
    pipeline = _pipeline(tmp_path)
    first = run_daily(pipeline, today=date(2026, 10, 5), site_urls=[SITE], client=fake_client, marts_sql=None)
    second = run_daily(
        pipeline, today=date(2026, 10, 5), site_urls=[SITE], client=fake_client, marts_sql=None
    )
    data = {name: n for name, n in first.items() if not name.startswith("_dlt")}
    assert {name: n for name, n in second.items() if not name.startswith("_dlt")} == data
    assert second["sync_windows"] == 1


@pytest.mark.xfail(
    strict=True,
    reason="BUG: run_daily checks the core row total across all properties, so a property whose window came "
    "back empty (wrong property, lost access) passes as a successful sync",
)
def test_daily_fails_when_one_property_returns_no_core_rows(tmp_path: Path) -> None:
    client = _DroppingClient()
    client.empty_sites = {OTHER}
    with pytest.raises(EmptyWindowError):
        run_daily(
            _pipeline(tmp_path),
            today=date(2026, 10, 5),
            site_urls=[SITE, OTHER],
            client=client,
            marts_sql=None,
        )


def test_daily_with_empty_check_off_still_logs_an_empty_window(
    tmp_path: Path, fake_client: FakeSearchConsoleClient
) -> None:
    pipeline = _pipeline(tmp_path)
    counts = run_daily(
        pipeline, today=TODAY, fail_on_empty=False, site_urls=[SITE], client=fake_client, marts_sql=None
    )
    assert counts.get("core", 0) == 0 and counts["sync_windows"] == 1


def test_daily_auth_error_is_surfaced_and_logs_nothing(tmp_path: Path) -> None:
    from omw.sources.search_console.client import SearchConsoleAccessError

    class _Forbidden(FakeSearchConsoleClient):
        def query(self, *args: Any, **kwargs: Any) -> Iterator[dict[str, Any]]:
            raise SearchConsoleAccessError("refused")

    pipeline = _pipeline(tmp_path)
    with pytest.raises(Exception) as raised:
        run_daily(pipeline, today=date(2026, 10, 5), site_urls=[SITE], client=_Forbidden(), marts_sql=None)
    chain: list[BaseException] = []
    error: BaseException | None = raised.value
    while error is not None:
        chain.append(error)
        error = error.__cause__ or error.__context__
    assert any(isinstance(e, SearchConsoleAccessError) for e in chain)
    assert row_counts(pipeline).get("sync_windows", 0) == 0


# --- backfill driver --------------------------------------------------------------------------------------


def test_backfill_progress_is_kept_per_search_type(tmp_path: Path) -> None:
    """``web`` completes every chunk; ``image`` fails on its first one and keeps no progress of its own."""
    pipeline = _pipeline(tmp_path)
    client = _DroppingClient()
    client.fail_search_types = {"image"}
    chunks = backfill_chunks(TODAY, None)

    result = run_backfill(
        pipeline, [SITE], ["web", "image"], today=TODAY, client=client, marts_sql=None, grains=["core"]
    )
    assert not result.ok
    assert result.failed == (SITE, "image", chunks[0])
    assert [c for _, st, c in result.completed if st == "web"] == chunks
    assert result.remaining == len(chunks)
    state = source_state(pipeline)
    assert backfill_progress(state, SITE, "web") == chunks[-1].end
    assert backfill_progress(state, SITE, "image") is None

    client.fail_search_types = set()
    resumed = run_backfill(
        pipeline, [SITE], ["web", "image"], today=TODAY, client=client, marts_sql=None, grains=["core"]
    )
    assert resumed.ok
    assert [(st, c) for _, st, c in resumed.completed] == [("image", c) for c in chunks]


def test_backfill_progress_is_kept_per_property(tmp_path: Path, fake_client: FakeSearchConsoleClient) -> None:
    pipeline = _pipeline(tmp_path)
    chunks = backfill_chunks(TODAY, None)
    result = run_backfill(
        pipeline,
        [SITE, OTHER],
        today=TODAY,
        max_chunks=len(chunks) + 1,
        client=fake_client,
        marts_sql=None,
        grains=["core"],
    )
    assert result.ok and result.remaining == len(chunks) - 1
    state = source_state(pipeline)
    assert backfill_progress(state, SITE, "web") == chunks[-1].end
    assert backfill_progress(state, OTHER, "web") == chunks[0].end


def test_backfill_chunks_are_fetched_oldest_first(
    tmp_path: Path, fake_client: FakeSearchConsoleClient
) -> None:
    run_backfill(
        _pipeline(tmp_path), [SITE], today=TODAY, client=fake_client, marts_sql=None, grains=["core"]
    )
    starts = [c["start"] for c in fake_client.calls]
    assert starts == sorted(starts) and len(starts) == len(set(starts))
    assert all((c["end"] - c["start"]).days + 1 <= 90 for c in fake_client.calls)


def test_backfill_logs_each_chunk_as_a_backfill_sync(
    tmp_path: Path, fake_client: FakeSearchConsoleClient
) -> None:
    pipeline = _pipeline(tmp_path)
    result = run_backfill(
        pipeline, [SITE], today=TODAY, max_chunks=1, client=fake_client, marts_sql=None, grains=["core"]
    )
    assert result.ok
    assert row_counts(pipeline)["sync_windows"] == 1


def test_backfill_with_no_budget_loads_nothing(tmp_path: Path, fake_client: FakeSearchConsoleClient) -> None:
    pipeline = _pipeline(tmp_path)
    result = run_backfill(pipeline, [SITE], today=TODAY, max_chunks=0, client=fake_client, marts_sql=None)
    assert result.ok and result.completed == []
    assert result.remaining == len(backfill_chunks(TODAY, None))
    assert fake_client.calls == []
    assert backfill_progress(source_state(pipeline), SITE, "web") is None


def test_backfill_auth_error_stops_without_retrying_the_chunk(tmp_path: Path) -> None:
    from omw.sources.search_console.client import SearchConsoleAccessError

    class _Forbidden(FakeSearchConsoleClient):
        def query(self, *args: Any, **kwargs: Any) -> Iterator[dict[str, Any]]:
            self.calls.append({})
            raise SearchConsoleAccessError("refused")

    client = _Forbidden()
    pipeline = _pipeline(tmp_path)
    result = run_backfill(pipeline, [SITE], today=TODAY, client=client, marts_sql=None, grains=["core"])
    assert not result.ok and result.completed == []
    assert len(client.calls) == 1
    assert backfill_progress(source_state(pipeline), SITE, "web") is None
