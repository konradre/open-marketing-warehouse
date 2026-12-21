"""Twenty edge cases, round 2, across runs: a load that fails and the run that resumes it, the order of work
in ``run_daily``, the change feed left out and taken back, records out of order or read twice in one run, and
the merge that must keep the newest version of a record read twice."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any, cast
from urllib.parse import parse_qs, urlparse

import dlt
import pytest
import responses
from dlt.destinations.impl.clickhouse.clickhouse import ClickHouseMergeJob

import omw.pipelines.twenty as twenty_pipeline
from omw.pipelines.destination import InsertFirstMergeJob
from omw.pipelines.destination import clickhouse as omw_clickhouse
from omw.pipelines.twenty import MARTS_SQL, TIMELINE_SQL, run_daily
from omw.sources.twenty import twenty
from omw.sources.twenty.source import OBJECTS, default_session
from tests.unit.twenty.conftest import BASE_URL, REST, register_api


def _session() -> Any:
    return default_session(max_attempts=2, backoff_factor=0.0)


def _pipeline(tmp_path: Path, name: str, **dummy: Any) -> dlt.Pipeline:
    return dlt.pipeline(
        pipeline_name=name,
        destination=dlt.destinations.dummy(**(dummy or {"completed_prob": 1.0})),
        dataset_name="twenty",
        pipelines_dir=str(tmp_path),
    )


def _run(pipeline: dlt.Pipeline, **kwargs: Any) -> dict[str, int]:
    return run_daily(pipeline, base_url=BASE_URL, api_key="k", session=_session(), marts_sql=None, **kwargs)


def _filters(path: str, deleted: bool = False) -> list[str]:
    out = []
    for call in responses.calls:
        url = urlparse(str(call.request.url))
        if url.path.endswith(f"/rest/{path}"):
            value = parse_qs(url.query).get("filter", [""])[0]
            if ("deletedAt" in value) == deleted:
                out.append(value)
    return out


def _live_pass(request: Any) -> tuple[bool, str]:
    value = parse_qs(urlparse(str(request.url)).query).get("filter", [""])[0]
    return "deletedAt" not in value, "the deleted pass"


def _no_cursor(request: Any) -> tuple[bool, str]:
    return "starting_after" not in parse_qs(urlparse(str(request.url)).query), "has a cursor"


def _after(cursor: str) -> Any:
    return responses.matchers.query_param_matcher({"starting_after": cursor}, strict_match=False)


def _companies(records: list[tuple[str, str]], has_next: bool = False, end: str | None = None) -> str:
    return json.dumps(
        {
            "data": {
                "companies": [
                    {"id": i, "name": f"v{u}", "updatedAt": u, "deletedAt": None} for i, u in records
                ]
            },
            "pageInfo": {"hasNextPage": has_next, "startCursor": None, "endCursor": end},
        }
    )


# --- a failed load and the run that resumes it -------------------------------------------------------------


@responses.activate
def test_a_load_that_fails_is_loaded_first_by_the_next_run_so_the_advanced_cursor_loses_nothing(
    tmp_path: Path,
) -> None:
    """Extract and normalize succeed, the load fails: the cursors have moved, so the next run asks only for
    newer records. That is only safe if the next run loads the package the failed run left behind."""
    register_api(responses)
    failing = _pipeline(tmp_path, "twenty_edge2_resume", fail_prob=1.0)
    with pytest.raises(Exception, match="(?i)load"):
        _run(failing)
    assert failing.has_pending_data
    (pending_id,) = failing.list_normalized_load_packages()
    pending = failing.get_load_package_info(pending_id)
    pending_tables = {job.job_file_info.table_name for jobs in pending.jobs.values() for job in jobs}
    assert {"companies", "opportunities", "notes"} <= pending_tables
    responses.reset()
    register_api(responses)
    resumed = _pipeline(tmp_path, "twenty_edge2_resume")
    _run(resumed)
    assert not resumed.has_pending_data
    assert pending_id in resumed.list_completed_load_packages()
    loaded = resumed.get_load_package_info(pending_id)
    assert not loaded.jobs["failed_jobs"]
    assert {job.job_file_info.table_name for job in loaded.jobs["completed_jobs"]} >= {"companies", "notes"}
    # The cursor moved with the failed run; the rows it read reached the warehouse through the package above.
    assert _filters("companies")[0] == 'updatedAt[gte]:"2026-10-03T16:45:00Z"'


class _Stub:
    """A pipeline that records what ``run_daily`` asks of it, in order."""

    def __init__(self, pending: bool) -> None:
        self.has_pending_data = pending
        self.last_trace = None
        self.events: list[str] = []

    def load(self) -> None:
        self.events.append("load")

    def run(self, source: Any) -> None:
        self.events.append(f"run:{','.join(sorted(source.resources))}")


@pytest.mark.parametrize("pending", [True, False])
@pytest.mark.parametrize("table_exists", [True, False])
@pytest.mark.parametrize("timeline", [True, False])
def test_run_daily_loads_the_pending_package_before_the_new_run_and_applies_the_views_after(
    monkeypatch: pytest.MonkeyPatch, pending: bool, table_exists: bool, timeline: bool
) -> None:
    stub = _Stub(pending)
    rendered: dict[str, str] = {}

    def apply(pipeline: Any, sql_file: Path, render: Any) -> int:
        stub.events.append(f"marts:{sql_file.name}")
        rendered[sql_file.name] = render(sql_file.read_text())
        return 1

    monkeypatch.setattr(twenty_pipeline, "apply_marts", apply)
    monkeypatch.setattr(twenty_pipeline, "raw_table_exists", lambda pipeline, table: table_exists)
    run_daily(
        cast(dlt.Pipeline, stub),
        won=["WON"],
        lost=["LOST"],
        timeline=timeline,
        base_url=BASE_URL,
        api_key="k",
        session=_session(),
    )
    events = stub.events
    run_at = next(i for i, e in enumerate(events) if e.startswith("run:"))
    assert ("load" in events) == pending and (not pending or events.index("load") < run_at)
    assert ("timeline_activities" in events[run_at]) == timeline
    marts = [e for e in events if e.startswith("marts:")]
    assert all(events.index(e) > run_at for e in marts)
    # The pipeline view always; the change-feed view whenever its table exists, even on a run without the
    # feed, so a change of the closed-won stages reaches it.
    expected = [f"marts:{MARTS_SQL.name}"] + ([f"marts:{TIMELINE_SQL.name}"] if table_exists else [])
    assert marts == expected
    assert "/*won_stages*/'WON'/*won_stages*/" in rendered[MARTS_SQL.name]
    assert "/*lost_stages*/'LOST'/*lost_stages*/" in rendered[MARTS_SQL.name]
    if table_exists:
        assert "'CUSTOMER'" not in rendered[TIMELINE_SQL.name]


def test_a_lost_stage_that_is_also_won_stops_the_run_before_anything_is_loaded() -> None:
    class NeverTouched:
        def __getattr__(self, name: str) -> Any:
            raise AssertionError(f"the pipeline was used ({name}) before the stages were checked")

    with pytest.raises(ValueError, match="WON is also a closed-won stage"):
        run_daily(cast(dlt.Pipeline, NeverTouched()), won=["WON"], lost=["LOST", "WON"])
    with pytest.raises(ValueError, match="is not a stage name"):
        run_daily(cast(dlt.Pipeline, NeverTouched()), won=["WON"], lost=["LOST'); DROP TABLE x --"])


# --- the change feed left out, then taken back -------------------------------------------------------------


@responses.activate
def test_the_change_feed_left_out_once_resumes_from_its_own_cursor_when_taken_back(tmp_path: Path) -> None:
    pipeline = _pipeline(tmp_path, "twenty_edge2_timeline_toggle")
    register_api(responses)
    first = _run(pipeline)
    assert first["timeline_activities"] == 7
    responses.reset()
    register_api(responses)
    second = _run(pipeline, timeline=False)
    assert "timeline_activities" not in second
    assert not _filters("timelineActivities") and not _filters("timelineActivities", deleted=True)
    assert _filters("companies")[0] == 'updatedAt[gte]:"2026-10-03T16:45:00Z"'
    responses.reset()
    register_api(responses)
    third = _run(pipeline, timeline=True)
    # Not from 1970 again: the feed's cursor survived the run that left it out.
    assert _filters("timelineActivities")[0] == 'updatedAt[gte]:"2026-10-02T16:00:00Z"'
    assert third.get("timeline_activities", 0) == 0


# --- order and repeats inside one run ----------------------------------------------------------------------


@responses.activate
def test_records_out_of_order_are_all_loaded_and_the_next_cursor_is_the_newest_not_the_last(
    tmp_path: Path,
) -> None:
    pipeline = _pipeline(tmp_path, "twenty_edge2_unordered")
    responses.get(
        f"{REST}companies",
        body=_companies(
            [
                ("c-1", "2026-10-05T10:05:00.000Z"),
                ("c-2", "2026-10-05T10:01:00.000Z"),
                ("c-3", "2026-10-05T10:09:00.000Z"),
                ("c-4", "2026-10-05T10:03:00.000Z"),
            ]
        ),
        content_type="application/json",
        match=[_live_pass],
    )
    register_api(responses)
    assert _run(pipeline)["companies"] == 4
    responses.reset()
    register_api(responses)
    _run(pipeline)
    assert _filters("companies")[0] == 'updatedAt[gte]:"2026-10-05T10:09:00Z"'


@responses.activate
def test_a_record_edited_while_its_pages_are_read_reaches_the_load_twice_newest_last(tmp_path: Path) -> None:
    """Twenty orders by ``updatedAt``: a record edited between page 1 and page 2 moves behind the cursor and
    is read again. Both versions reach one load package; the merge must keep the newer (see below)."""
    dlt.pipeline(
        "twenty_edge2_twice", destination=dlt.destinations.dummy(), pipelines_dir=str(tmp_path)
    ).activate()
    first = [("c-1", "2026-10-05T10:00:00.000Z"), ("c-2", "2026-10-05T10:01:00.000Z")]
    responses.get(f"{REST}companies", body=_companies(first, True, "c-2"), match=[_no_cursor])
    responses.get(
        f"{REST}companies",
        body=_companies([("c-3", "2026-10-05T10:02:00.000Z"), ("c-1", "2026-10-05T10:30:00.000Z")]),
        match=[_after("c-2")],
    )
    source = twenty(base_url=BASE_URL, api_key="k", session=_session())
    rows = list(source.resources["companies"])
    versions = [r["name"] for r in rows if r["id"] == "c-1"]
    assert versions == ["v2026-10-05T10:00:00.000Z", "v2026-10-05T10:30:00.000Z"]


def _merge_sql(table: str, pipelines_dir: Path) -> str:
    """The SQL dlt runs to merge a load into ``table`` on ClickHouse, rendered offline (no connection)."""
    schema = twenty(base_url=BASE_URL, api_key="k", session=_session()).discover_schema()
    pipeline = dlt.pipeline(
        "twenty_edge2_merge_sql",
        destination=dlt.destinations.clickhouse(
            credentials="clickhouse://user:pw@clickhouse.invalid:9000/db"
        ),
        dataset_name="twenty",
        pipelines_dir=str(pipelines_dir),
    )
    return "\n".join(ClickHouseMergeJob.gen_merge_sql([schema.get_table(table)], pipeline.sql_client()))


def _omw_merge_sql(table: str, pipelines_dir: Path) -> str:
    """The SQL the production destination (``omw.pipelines.destination``) runs for the same merge, on the
    table as normalize leaves it (with dlt's load id and row key)."""
    schema = twenty(base_url=BASE_URL, api_key="k", session=_session()).discover_schema()
    stored = dict(schema.get_table(table))
    stored["columns"] = {
        **stored["columns"],
        "_dlt_load_id": {"name": "_dlt_load_id", "data_type": "text", "nullable": False},
        "_dlt_id": {
            "name": "_dlt_id",
            "data_type": "text",
            "nullable": False,
            "unique": True,
            "row_key": True,
        },
    }
    pipeline = dlt.pipeline(
        "twenty_edge2_omw_merge_sql",
        destination=omw_clickhouse(credentials="clickhouse://user:pw@clickhouse.invalid:9000/db"),
        dataset_name="twenty",
        pipelines_dir=str(pipelines_dir),
    )
    return "\n".join(InsertFirstMergeJob.gen_merge_sql([cast(Any, stored)], pipeline.sql_client()))


@pytest.mark.parametrize("table", list(OBJECTS))
def test_a_record_read_twice_in_one_run_merges_as_its_newest_version(table: str, tmp_path: Path) -> None:
    # dlt's stock merge job: kept as a record of dlt's behaviour
    sql = _merge_sql(table, tmp_path)
    assert "ROW_NUMBER() OVER (partition BY `id`" in sql  # staging is deduplicated on the merge key
    assert "ORDER BY `updated_at` DESC" in sql
    # the merge production runs (insert first): the same de-duplication, newest version kept
    omw_sql = _omw_merge_sql(table, tmp_path)
    assert "AS _omw_merge_rows" in omw_sql  # the insert-first job, not dlt's fallback
    assert "ROW_NUMBER() OVER (partition BY `id` ORDER BY `updated_at` DESC) AS _dlt_dedup_rn" in omw_sql
    assert "WHERE _dlt_dedup_rn = 1" in omw_sql
