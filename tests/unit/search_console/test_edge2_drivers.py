"""Round-2 edge cases of the sync drivers: a chunk that fails mid-extract or at load and its resume, a
pending package that fails again, the marts step around failures, a second identical run, hostile
``max_chunks`` and the CLI entry point the scheduler calls. Round 1 (``test_edge_source.py``) covers
whole-chunk failures, progress per property and search type, and the daily empty-window rules."""

from __future__ import annotations

from collections.abc import Iterator, Sequence
from datetime import date, timedelta
from pathlib import Path
from typing import Any

import dlt
import pytest
import responses
from dlt.pipeline.exceptions import PipelineStepFailed

import omw.pipelines.search_console as driver
from omw.pipelines.search_console import (
    BackfillResult,
    EmptyWindowError,
    run_backfill,
    run_daily,
    source_state,
)
from omw.sources.search_console import backfill_progress
from omw.sources.search_console.client import SearchConsoleClient, default_session
from omw.sources.search_console.windows import backfill_chunks, daily_window
from tests.unit.search_console.conftest import SITE, FakeSearchConsoleClient

TODAY = date(2026, 10, 14)
CHUNKS = backfill_chunks(TODAY, None)
MARTS = Path("marts.sql")


def _pipeline(tmp_path: Path, **dummy: Any) -> dlt.Pipeline:
    return dlt.pipeline(
        pipeline_name="search_console_edge2",
        destination=dlt.destinations.dummy(**(dummy or {"completed_prob": 1.0})),
        dataset_name="search_console",
        pipelines_dir=str(tmp_path),
    )


def _progress(pipeline: dlt.Pipeline) -> date | None:
    return backfill_progress(source_state(pipeline), SITE, "web")


class _FailingGrain(FakeSearchConsoleClient):
    """Serves every grain but raises for one API dimension, after the others have yielded."""

    def __init__(self, dimension: str) -> None:
        super().__init__()
        self.dimension = dimension
        self.broken = True

    def query(
        self,
        site_url: str,
        start: date,
        end: date,
        dimensions: Sequence[str],
        search_type: str = "web",
        data_state: str = "all",
    ) -> Iterator[dict[str, Any]]:
        if self.broken and self.dimension in dimensions:
            raise ConnectionError(f"{self.dimension} down")
        yield from super().query(site_url, start, end, dimensions, search_type, data_state)


@pytest.fixture
def marts_calls(monkeypatch: pytest.MonkeyPatch) -> list[Path]:
    calls: list[Path] = []

    def record(pipeline: dlt.Pipeline, sql_file: Path, render: Any = None) -> int:
        calls.append(sql_file)
        return 0

    monkeypatch.setattr(driver, "apply_marts", record)
    return calls


# --- partial failures inside one chunk and their resume ---------------------------------------------------


def test_a_later_grain_failing_keeps_the_chunk_open_and_resume_refetches_it(tmp_path: Path) -> None:
    """The sync log row (and the backfill progress with it) is extracted before the data; a grain failing
    after it must still leave the chunk unrecorded, as the source docstring promises."""
    client = _FailingGrain("device")
    pipeline = _pipeline(tmp_path)
    first = run_backfill(pipeline, [SITE], today=TODAY, max_chunks=1, client=client, marts_sql=None)
    assert not first.ok and first.failed == (SITE, "web", CHUNKS[0])
    assert _progress(pipeline) is None
    assert not pipeline.has_pending_data

    client.broken = False
    client.calls.clear()
    resumed = run_backfill(pipeline, [SITE], today=TODAY, max_chunks=1, client=client, marts_sql=None)
    assert resumed.ok and [c for _, _, c in resumed.completed] == [CHUNKS[0]]
    assert {(c["start"], c["end"]) for c in client.calls} == {(CHUNKS[0].start, CHUNKS[0].end)}
    assert _progress(pipeline) == CHUNKS[0].end


@responses.activate
def test_a_5xx_mid_pagination_records_no_progress_and_loads_no_partial_chunk(tmp_path: Path) -> None:
    url = SearchConsoleClient.query_url(SITE)
    day = CHUNKS[0].start.isoformat()
    full_page = {"rows": [{"keys": [day], "clicks": 1, "impressions": 2, "ctr": 0.5, "position": 1.0}] * 2}
    responses.post(url, json=full_page)
    for _ in range(3):
        responses.post(url, json={"error": {"code": 503}}, status=503)
    session = default_session(max_attempts=3, backoff_factor=0.0, timeout=5)
    client = SearchConsoleClient(lambda: "test-token", session=session, row_limit=2)

    pipeline = _pipeline(tmp_path)
    result = run_backfill(
        pipeline, [SITE], today=TODAY, max_chunks=1, client=client, marts_sql=None, grains=["core"]
    )
    assert not result.ok and result.completed == []
    assert _progress(pipeline) is None
    assert not pipeline.has_pending_data
    assert pipeline.list_completed_load_packages() == []


def test_a_chunk_whose_load_failed_is_loaded_from_the_pending_package_on_resume(tmp_path: Path) -> None:
    failing = _pipeline(tmp_path, fail_prob=1.0)
    first = run_backfill(
        failing, [SITE], today=TODAY, max_chunks=1, client=FakeSearchConsoleClient(), marts_sql=None
    )
    assert not first.ok and failing.has_pending_data

    healthy = _pipeline(tmp_path, completed_prob=1.0)
    client = FakeSearchConsoleClient()
    resumed = run_backfill(healthy, [SITE], today=TODAY, max_chunks=1, client=client, marts_sql=None)
    assert resumed.ok and not healthy.has_pending_data
    assert [c for _, _, c in resumed.completed] == [CHUNKS[1]]  # chunk 0 came from the pending package
    assert len(healthy.list_completed_load_packages()) == 2
    assert _progress(healthy) == CHUNKS[1].end


def test_a_dropped_pending_package_rolls_progress_back_so_the_chunk_is_refetched(tmp_path: Path) -> None:
    failing = _pipeline(tmp_path, fail_prob=1.0)
    run_backfill(failing, [SITE], today=TODAY, max_chunks=1, client=FakeSearchConsoleClient(), marts_sql=None)
    failing.drop_pending_packages()
    assert _progress(failing) is None

    client = FakeSearchConsoleClient()
    healthy = _pipeline(tmp_path, completed_prob=1.0)
    resumed = run_backfill(
        healthy, [SITE], today=TODAY, max_chunks=1, client=client, marts_sql=None, grains=["core"]
    )
    assert [c for _, _, c in resumed.completed] == [CHUNKS[0]]


@pytest.mark.xfail(
    strict=True,
    raises=PipelineStepFailed,
    reason="BUG: run_backfill loads a pending package outside its try block, so when that load fails "
    "again it raises PipelineStepFailed instead of returning a failed BackfillResult",
)
def test_a_pending_package_that_fails_again_is_reported_as_a_failed_backfill(tmp_path: Path) -> None:
    run_backfill(
        _pipeline(tmp_path, fail_prob=1.0),
        [SITE],
        today=TODAY,
        max_chunks=1,
        client=FakeSearchConsoleClient(),
        marts_sql=None,
    )
    result = run_backfill(
        _pipeline(tmp_path, fail_prob=1.0),
        [SITE],
        today=TODAY,
        max_chunks=1,
        client=FakeSearchConsoleClient(),
        marts_sql=None,
    )
    assert isinstance(result, BackfillResult) and not result.ok and result.error is not None


def test_daily_loads_a_pending_package_left_by_a_failed_load_first(tmp_path: Path) -> None:
    today = date(2026, 10, 5)  # the window covers the fixture days
    with pytest.raises(Exception):  # noqa: B017 - dlt wraps the load failure
        run_daily(
            _pipeline(tmp_path, fail_prob=1.0),
            today=today,
            site_urls=[SITE],
            client=FakeSearchConsoleClient(),
            marts_sql=None,
        )
    healthy = _pipeline(tmp_path, completed_prob=1.0)
    assert healthy.has_pending_data
    counts = run_daily(
        healthy, today=today, site_urls=[SITE], client=FakeSearchConsoleClient(), marts_sql=None
    )
    assert counts["core"] == 3 and counts["sync_windows"] == 1
    assert not healthy.has_pending_data
    assert len(healthy.list_completed_load_packages()) == 2


# --- the marts step ---------------------------------------------------------------------------------------


def test_daily_applies_the_marts_once_after_a_load_and_never_after_an_empty_window(
    tmp_path: Path, marts_calls: list[Path]
) -> None:
    pipeline = _pipeline(tmp_path)
    run_daily(
        pipeline, today=date(2026, 10, 5), site_urls=[SITE], client=FakeSearchConsoleClient(), marts_sql=MARTS
    )
    assert marts_calls == [MARTS]
    with pytest.raises(EmptyWindowError):
        run_daily(pipeline, today=TODAY, site_urls=[SITE], client=FakeSearchConsoleClient(), marts_sql=MARTS)
    assert marts_calls == [MARTS]


def test_backfill_applies_the_marts_once_for_many_chunks(tmp_path: Path, marts_calls: list[Path]) -> None:
    result = run_backfill(
        _pipeline(tmp_path),
        [SITE],
        today=TODAY,
        client=FakeSearchConsoleClient(),
        marts_sql=MARTS,
        grains=["core"],
    )
    assert result.ok and len(result.completed) == len(CHUNKS)
    assert marts_calls == [MARTS]


def test_backfill_with_nothing_left_does_not_touch_the_marts(tmp_path: Path, marts_calls: list[Path]) -> None:
    pipeline = _pipeline(tmp_path)
    run_backfill(
        pipeline, [SITE], today=TODAY, client=FakeSearchConsoleClient(), marts_sql=None, grains=["core"]
    )
    client = FakeSearchConsoleClient()
    again = run_backfill(pipeline, [SITE], today=TODAY, client=client, marts_sql=MARTS, grains=["core"])
    assert again.ok and again.completed == [] and again.remaining == 0
    assert client.calls == [] and marts_calls == []


@pytest.mark.xfail(
    strict=True,
    reason="BUG: run_backfill returns early on a failed chunk before apply_marts, so chunks it completed "
    "and kept are loaded into raw but the marts views are not (re)applied for them",
)
def test_backfill_that_fails_after_completing_chunks_still_applies_the_marts(
    tmp_path: Path, marts_calls: list[Path]
) -> None:
    client = FakeSearchConsoleClient()
    client.fail_windows = {(CHUNKS[2].start, CHUNKS[2].end)}
    result = run_backfill(
        _pipeline(tmp_path), [SITE], today=TODAY, client=client, marts_sql=MARTS, grains=["core"]
    )
    assert not result.ok and len(result.completed) == 2
    assert marts_calls == [MARTS]


# --- day-to-day interplay and hostile options -------------------------------------------------------------


def test_backfill_the_day_after_completion_loads_one_day_and_advances_progress(tmp_path: Path) -> None:
    pipeline = _pipeline(tmp_path)
    run_backfill(
        pipeline, [SITE], today=TODAY, client=FakeSearchConsoleClient(), marts_sql=None, grains=["core"]
    )
    client = FakeSearchConsoleClient()
    tomorrow = TODAY + timedelta(days=1)
    result = run_backfill(pipeline, [SITE], today=tomorrow, client=client, marts_sql=None, grains=["core"])
    day = daily_window(TODAY).start
    assert [c for _, _, c in result.completed] == [CHUNKS[-1].__class__(day, day)]
    assert [(c["start"], c["end"]) for c in client.calls] == [(day, day)]
    assert _progress(pipeline) == day


@pytest.mark.xfail(
    strict=True,
    reason="BUG: a negative max_chunks (--max-chunks -1) slices plan[:-1], loading every chunk but the last "
    "and reporting more chunks remaining than were planned",
)
def test_a_negative_chunk_budget_loads_nothing(tmp_path: Path) -> None:
    client = FakeSearchConsoleClient()
    try:
        result = run_backfill(
            _pipeline(tmp_path),
            [SITE],
            today=TODAY,
            max_chunks=-1,
            client=client,
            marts_sql=None,
            grains=["core"],
        )
    except ValueError:
        return  # rejecting the budget is correct too
    assert result.completed == [] and client.calls == []
    assert result.remaining == len(CHUNKS)


def test_a_grain_listed_twice_is_rejected_rather_than_loaded_twice(tmp_path: Path) -> None:
    client = FakeSearchConsoleClient()
    with pytest.raises(Exception):  # noqa: B017 - dlt refuses two resources of one name
        run_daily(
            _pipeline(tmp_path),
            today=date(2026, 10, 5),
            site_urls=[SITE],
            client=client,
            marts_sql=None,
            grains=["core", "core"],
        )
    assert client.calls == []


def test_daily_without_the_core_grain_is_never_logged_as_a_sync(tmp_path: Path) -> None:
    """The emptiness check reads ``core``: a run that leaves it out cannot prove it loaded anything."""
    pipeline = _pipeline(tmp_path)
    with pytest.raises(EmptyWindowError):
        run_daily(
            pipeline,
            today=date(2026, 10, 5),
            site_urls=[SITE],
            client=FakeSearchConsoleClient(),
            marts_sql=None,
            grains=["devices"],
        )
    assert driver.row_counts(pipeline).get("sync_windows", 0) == 0


# --- the CLI the scheduler runs ---------------------------------------------------------------------------


class _Recorder:
    def __init__(self, result: Any = None) -> None:
        self.calls: list[tuple[tuple[Any, ...], dict[str, Any]]] = []
        self.result = result

    def __call__(self, *args: Any, **kwargs: Any) -> Any:
        self.calls.append((args, kwargs))
        return self.result


def test_cli_daily_runs_the_daily_sync(monkeypatch: pytest.MonkeyPatch) -> None:
    daily = _Recorder({"core": 1})
    monkeypatch.setattr(driver, "build_pipeline", lambda: "pipeline")
    monkeypatch.setattr(driver, "run_daily", daily)
    assert driver.main(["daily"]) == 0
    assert daily.calls == [(("pipeline",), {})]


@pytest.mark.parametrize(("ok", "code"), [(True, 0), (False, 1)])
def test_cli_backfill_reads_config_and_exits_by_the_result(
    monkeypatch: pytest.MonkeyPatch, ok: bool, code: int
) -> None:
    result = BackfillResult() if ok else BackfillResult(failed=(SITE, "web", CHUNKS[0]), error=OSError("x"))
    backfill = _Recorder(result)
    monkeypatch.setattr(driver, "build_pipeline", lambda: "pipeline")
    monkeypatch.setattr(driver, "run_backfill", backfill)
    monkeypatch.setenv("SOURCES__SEARCH_CONSOLE__SITE_URLS", f'["{SITE}", "https://other.test/"]')
    monkeypatch.setenv("SOURCES__SEARCH_CONSOLE__SEARCH_TYPES", '["web", "image"]')
    assert driver.main(["backfill", "--max-chunks", "3"]) == code
    assert backfill.calls == [
        (("pipeline", [SITE, "https://other.test/"], ["web", "image"]), {"max_chunks": 3})
    ]


def test_cli_backfill_defaults_to_web(monkeypatch: pytest.MonkeyPatch) -> None:
    backfill = _Recorder(BackfillResult())
    monkeypatch.setattr(driver, "build_pipeline", lambda: "pipeline")
    monkeypatch.setattr(driver, "run_backfill", backfill)
    monkeypatch.setenv("SOURCES__SEARCH_CONSOLE__SITE_URLS", f'["{SITE}"]')
    monkeypatch.delenv("SOURCES__SEARCH_CONSOLE__SEARCH_TYPES", raising=False)
    assert driver.main(["backfill"]) == 0
    assert backfill.calls[0][0][2] == ["web"] and backfill.calls[0][1] == {"max_chunks": None}


@pytest.mark.xfail(
    strict=True,
    reason="BUG: main() wraps the configured site_urls in list(), so a single property configured as a "
    'string (site_urls = "sc-domain:...") is backfilled one character at a time',
)
def test_cli_backfill_treats_a_single_configured_property_as_one_property(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    backfill = _Recorder(BackfillResult())
    monkeypatch.setattr(driver, "build_pipeline", lambda: "pipeline")
    monkeypatch.setattr(driver, "run_backfill", backfill)
    monkeypatch.setenv("SOURCES__SEARCH_CONSOLE__SITE_URLS", SITE)
    try:
        code = driver.main(["backfill"])
    except (ValueError, TypeError):
        return  # refusing the value is correct too
    assert code == 0 and backfill.calls[0][0][1] == [SITE]
