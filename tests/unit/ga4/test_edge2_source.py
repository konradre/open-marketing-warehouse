"""GA4 source, round 2: slice replacement at the window edges, the hourly and daily windows together, a
second identical run, a failure mid-run and the resume, the empty-window guard with several properties, and
regressions of the round-1 property de-duplication fix.

``_merge`` models the destination's ``delete-insert`` merge on ``(property_id, date)``, as in round 1: every
stored row whose merge key appears in the new rows goes, then the new rows go in.
"""

from __future__ import annotations

import copy
from collections import Counter
from collections.abc import Iterator, Sequence
from datetime import date, timedelta
from pathlib import Path
from typing import Any

import dlt
import pytest

from omw.pipelines.ga4 import EmptyWindowError, row_counts, run_daily
from omw.sources.ga4 import GRAINS, RE_PULL_DAYS, ga4
from omw.sources.ga4.grains import MERGE_KEY
from omw.sources.windows import Window, intraday_window
from tests.unit.ga4.conftest import PROPERTY, FakeGA4Client, fixture_rows

WINDOW = Window(date(2026, 10, 1), date(2026, 10, 3))
OTHER_PROPERTY = "987654321"


def _rows(source: Any, grain: str) -> list[dict[str, Any]]:
    return list(source.resources[grain])


def _merge(table: list[dict[str, Any]], new: list[dict[str, Any]]) -> list[dict[str, Any]]:
    keys = {tuple(r[k] for k in MERGE_KEY) for r in new}
    return [r for r in table if tuple(r[k] for k in MERGE_KEY) not in keys] + new


def _pipeline(tmp_path: Path, **dummy: Any) -> dlt.Pipeline:
    return dlt.pipeline(
        pipeline_name="ga4_edge2",
        destination=dlt.destinations.dummy(**(dummy or {"completed_prob": 1.0})),
        dataset_name="ga4",
        pipelines_dir=str(tmp_path),
    )


def _bumped(grain: str, days: set[str], by: int) -> list[dict[str, Any]]:
    """The fixture rows of ``days`` with ``sessions`` (the first metric) raised by ``by``: a restatement."""
    rows = []
    for api_row in fixture_rows(grain):
        if api_row["dimensionValues"][0]["value"] in days:
            row = copy.deepcopy(api_row)
            row["metricValues"][0]["value"] = str(int(row["metricValues"][0]["value"]) + by)
            rows.append(row)
    return rows


def _sessions_by_day(table: list[dict[str, Any]]) -> dict[date, int]:
    return {r["date"]: r["sessions"] for r in table}


# --- the restatement window edges ------------------------------------------------------------------


def test_a_re_pull_replaces_both_edge_days_and_leaves_the_day_before_the_window(
    fake_client: FakeGA4Client,
) -> None:
    table = _rows(ga4(property_ids=[PROPERTY], client=fake_client, window=WINDOW), "core")
    original = _sessions_by_day(table)
    fake_client.restated["core"] = _bumped("core", {"20261001", "20261002", "20261003"}, by=7)
    # today = 2026-10-04 with a 2-day window: 2026-10-02 (first edge) .. 2026-10-03 (last edge).
    second = ga4(property_ids=[PROPERTY], client=fake_client, today=date(2026, 10, 4), days=2)
    table = _merge(table, _rows(second, "core"))
    after = _sessions_by_day(table)
    assert Counter(r["date"] for r in table) == {d: 1 for d in WINDOW}
    assert after[date(2026, 10, 1)] == original[date(2026, 10, 1)]  # outside the window: untouched
    assert after[date(2026, 10, 2)] == original[date(2026, 10, 2)] + 7
    assert after[date(2026, 10, 3)] == original[date(2026, 10, 3)] + 7


class _DayGone(FakeGA4Client):
    """GA4 now answers nothing for one day (no sessions left on it, ``keepEmptyRows`` is false)."""

    def __init__(self, gone: date) -> None:
        super().__init__()
        self.gone = gone

    def run_report(
        self, property_id: str, start: date, end: date, dimensions: Sequence[str], metrics: Sequence[str]
    ) -> Iterator[dict[str, Any]]:
        for api_row in super().run_report(property_id, start, end, dimensions, metrics):
            if api_row["dimensionValues"][0]["value"] != self.gone.strftime("%Y%m%d"):
                yield api_row


@pytest.mark.xfail(
    strict=True,
    reason=(
        "BUG: the merge key is (property_id, date), so a day inside the re-pulled window that GA4 now "
        "returns no rows for keeps its old rows; DESIGN.md §4 promises the window slice is replaced"
    ),
)
@pytest.mark.parametrize("grain", sorted(GRAINS))
def test_a_day_that_empties_inside_the_window_is_cleared(grain: str) -> None:
    table = _rows(ga4(property_ids=[PROPERTY], client=FakeGA4Client(), window=WINDOW), grain)
    gone = date(2026, 10, 2)
    assert any(r["date"] == gone for r in table)
    table = _merge(table, _rows(ga4(property_ids=[PROPERTY], client=_DayGone(gone), window=WINDOW), grain))
    assert not [r for r in table if r["date"] == gone]


# --- the hourly and the daily windows together -----------------------------------------------------


def test_an_hourly_run_then_the_next_daily_run_leaves_one_row_per_day(fake_client: FakeGA4Client) -> None:
    hourly = ga4(property_ids=[PROPERTY], client=fake_client, window=intraday_window(date(2026, 10, 3)))
    table = _rows(hourly, "core")
    assert {r["date"] for r in table} == {date(2026, 10, 2), date(2026, 10, 3)}
    first_pull = _sessions_by_day(table)
    fake_client.restated["core"] = _bumped("core", {"20261003"}, by=11)
    daily = ga4(property_ids=[PROPERTY], client=fake_client, today=date(2026, 10, 4), days=3)
    table = _merge(table, _rows(daily, "core"))
    assert Counter(r["date"] for r in table) == {d: 1 for d in WINDOW}
    assert _sessions_by_day(table)[date(2026, 10, 3)] == first_pull[date(2026, 10, 3)] + 11


def test_the_hourly_window_and_the_daily_window_meet_on_yesterday() -> None:
    today = date(2026, 10, 4)
    client = FakeGA4Client()
    _rows(ga4(property_ids=[PROPERTY], client=client, window=intraday_window(today), grains=["core"]), "core")
    _rows(ga4(property_ids=[PROPERTY], client=client, today=today, grains=["core"]), "core")
    hourly, daily = client.calls
    assert (hourly["start"], hourly["end"]) == (today - timedelta(days=1), today)
    assert daily["end"] == hourly["start"]  # yesterday: re-pulled by both, today only by the hourly job
    assert daily["start"] == today - timedelta(days=RE_PULL_DAYS)


# --- calendar boundaries of the default window ------------------------------------------------------


@pytest.mark.parametrize(
    ("today", "days", "start", "end"),
    [
        (date(2028, 3, 1), 7, date(2028, 2, 23), date(2028, 2, 29)),  # ends on a leap day
        (date(2027, 3, 1), 7, date(2027, 2, 22), date(2027, 2, 28)),  # no leap day the year after
        (date(2026, 3, 1), 1, date(2026, 2, 28), date(2026, 2, 28)),  # a month edge, one day
        (date(2026, 1, 1), 31, date(2025, 12, 1), date(2025, 12, 31)),  # the whole previous month
        (date(2028, 12, 31), 400, date(2027, 11, 27), date(2028, 12, 30)),  # a backfill over a leap day
    ],
)
def test_the_default_window_across_calendar_edges(today: date, days: int, start: date, end: date) -> None:
    client = FakeGA4Client()
    _rows(ga4(property_ids=[PROPERTY], client=client, today=today, days=days, grains=["core"]), "core")
    (call,) = client.calls
    assert (call["start"], call["end"]) == (start, end)
    assert (call["end"] - call["start"]).days + 1 == days


# --- a second identical run, a failure mid-run and the resume ---------------------------------------


def test_a_second_identical_daily_run_loads_the_same_rows_and_one_more_log_row(
    tmp_path: Path, fake_client: FakeGA4Client
) -> None:
    pipeline = _pipeline(tmp_path)
    kwargs: dict[str, Any] = {"window": WINDOW, "property_ids": [PROPERTY], "marts_sql": None}
    first = run_daily(pipeline, client=fake_client, **kwargs)
    second = run_daily(pipeline, client=fake_client, **kwargs)
    data = {k: v for k, v in first.items() if not k.startswith("_dlt")}
    assert data == {k: v for k, v in second.items() if not k.startswith("_dlt")}
    assert second["sync_windows"] == 1 and not pipeline.has_pending_data


class _FailsMidProperty(FakeGA4Client):
    """The second property's core report breaks after its first rows have been yielded."""

    def __init__(self) -> None:
        super().__init__()
        self.broken = True

    def run_report(
        self, property_id: str, start: date, end: date, dimensions: Sequence[str], metrics: Sequence[str]
    ) -> Iterator[dict[str, Any]]:
        rows = super().run_report(property_id, start, end, dimensions, metrics)
        if self.broken and property_id == OTHER_PROPERTY and list(dimensions) == ["date"]:
            yield next(rows)
            raise ConnectionError("connection reset mid-report")
        yield from rows


def test_a_failure_mid_extract_loads_nothing_and_the_next_run_loads_each_day_once(tmp_path: Path) -> None:
    pipeline = _pipeline(tmp_path)
    client = _FailsMidProperty()
    kwargs: dict[str, Any] = {"window": WINDOW, "property_ids": [PROPERTY, OTHER_PROPERTY], "marts_sql": None}
    with pytest.raises(Exception, match="mid-report"):
        run_daily(pipeline, client=client, **kwargs)
    assert not pipeline.has_pending_data  # no half package waits to be loaded with the next run
    assert row_counts(pipeline).get("sync_windows", 0) == 0
    client.broken = False
    counts = run_daily(pipeline, client=client, **kwargs)
    assert counts["core"] == 2 * WINDOW.days and counts["sync_windows"] == 2


def test_a_package_whose_load_failed_is_loaded_before_the_next_run(tmp_path: Path) -> None:
    failing = _pipeline(tmp_path, retry_prob=1.0, completed_prob=0.0)
    kwargs: dict[str, Any] = {"window": WINDOW, "property_ids": [PROPERTY], "marts_sql": None}
    with pytest.raises(Exception, match="load"):
        run_daily(failing, client=FakeGA4Client(), **kwargs)
    (stuck,) = failing.list_normalized_load_packages()
    resumed = _pipeline(tmp_path)  # the destination is back
    assert resumed.has_pending_data
    counts = run_daily(resumed, client=FakeGA4Client(), **kwargs)
    assert not resumed.has_pending_data
    assert stuck in resumed.list_completed_load_packages()
    assert counts["core"] == WINDOW.days and counts["sync_windows"] == 1  # this run's counts, not both


# --- the empty-window guard ---------------------------------------------------------------------------


class _OneEmpty(FakeGA4Client):
    """A wrong (or dead) second property: the API answers, with no rows."""

    def run_report(
        self, property_id: str, start: date, end: date, dimensions: Sequence[str], metrics: Sequence[str]
    ) -> Iterator[dict[str, Any]]:
        if property_id == OTHER_PROPERTY:
            return iter(())
        return super().run_report(property_id, start, end, dimensions, metrics)


@pytest.mark.xfail(
    strict=True,
    reason=(
        "BUG: the empty-window guard counts core rows over all properties, so a property that returns "
        "no rows beside one that does is logged in sync_windows as synced and its outage goes unnoticed"
    ),
)
def test_a_property_with_an_empty_window_is_not_logged_as_synced(tmp_path: Path) -> None:
    try:
        counts = run_daily(
            _pipeline(tmp_path),
            window=WINDOW,
            property_ids=[PROPERTY, OTHER_PROPERTY],
            client=_OneEmpty(),
            marts_sql=None,
        )
    except EmptyWindowError:
        return  # failing the run, as for a single empty property, is a correct answer too
    assert counts["sync_windows"] == 1


def test_a_daily_run_without_the_core_grain_logs_no_sync(tmp_path: Path, fake_client: FakeGA4Client) -> None:
    pipeline = _pipeline(tmp_path)
    with pytest.raises(EmptyWindowError):
        run_daily(
            pipeline,
            window=WINDOW,
            property_ids=[PROPERTY],
            client=fake_client,
            grains=["channels"],
            marts_sql=None,
        )
    assert row_counts(pipeline).get("sync_windows", 0) == 0


# --- property ids: regressions of the round-1 de-duplication fix, and a bare string --------------------


def test_de_duplication_keeps_first_seen_order_across_every_form(fake_client: FakeGA4Client) -> None:
    ids: list[Any] = [OTHER_PROPERTY, int(PROPERTY), f"properties/{OTHER_PROPERTY}", PROPERTY, "1234567890"]
    expected = [OTHER_PROPERTY, PROPERTY, "1234567890"]
    source = ga4(property_ids=ids, client=fake_client, window=WINDOW, grains=["core"])
    rows = _rows(source, "core")
    assert [c["property_id"] for c in fake_client.calls] == expected
    assert Counter(r["property_id"] for r in rows) == {p: 3 for p in expected}
    assert [r["property_id"] for r in _rows(source, "sync_windows")] == expected


def test_ids_that_share_a_prefix_are_distinct_properties(fake_client: FakeGA4Client) -> None:
    source = ga4(property_ids=["12345", "123456789", "properties/12345"], client=fake_client, window=WINDOW)
    _rows(source, "core")
    assert [c["property_id"] for c in fake_client.calls] == ["12345", "123456789"]


def test_de_duplication_applies_to_every_grain(fake_client: FakeGA4Client) -> None:
    source = ga4(property_ids=[PROPERTY, f"properties/{PROPERTY}"], client=fake_client, window=WINDOW)
    for grain in GRAINS:
        rows = _rows(source, grain)
        keys = Counter(tuple(r[k] for k in GRAINS[grain].sort_key) for r in rows)
        assert rows and max(keys.values()) == 1, grain
    assert Counter(c["property_id"] for c in fake_client.calls) == {PROPERTY: len(GRAINS)}


@pytest.mark.xfail(
    strict=True,
    reason=(
        "BUG: a bare string is a Sequence[str]; ga4(property_ids='123456789') iterates its characters "
        "and pulls nine one-digit properties instead of one (or refusing the value)"
    ),
)
def test_a_bare_string_property_id_is_one_property_or_refused(fake_client: FakeGA4Client) -> None:
    try:
        source = ga4(property_ids=PROPERTY, client=fake_client, window=WINDOW, grains=["core"])
    except (TypeError, ValueError):
        return
    _rows(source, "core")
    assert {c["property_id"] for c in fake_client.calls} == {PROPERTY}
