"""Edge cases of ``omw.pipelines``: the sync log decided after the data (empty pages, unselected grains, a
stopped run), an empty report window as a failure, the SQL statement splitter, ops rows as instants, the
Meta pacing rows, the warehouse credentials and the Twenty stage settings."""

from __future__ import annotations

from collections.abc import Iterator
from contextlib import contextmanager
from datetime import UTC, date, datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import dlt
import pytest
import responses

from omw.pacing import MetaPacer, PacerStop
from omw.pacing.pacer import StopReason
from omw.pipelines import client as client_module
from omw.pipelines.linkedin_ads import row_counts
from omw.pipelines.linkedin_ads import run_daily as linkedin_run_daily
from omw.pipelines.marts import apply_marts, raw_table_exists, statements
from omw.pipelines.meta_ads import RunResult, pacing_events
from omw.pipelines.ops_log import (
    PACING_EVENT_COLUMNS,
    PACING_EVENTS,
    PacingEvent,
    record_pacing_events,
    warehouse_client,
)
from omw.pipelines.sync_log import SYNC_LOG, run_then_log
from omw.pipelines.twenty import lost_stages, render_won_stages, won_stages
from omw.sources.linkedin_ads import LinkedInAuth
from tests.unit.checks.conftest import FakeWarehouse
from tests.unit.linkedin_ads.conftest import ACCOUNT, VERSION, fast_session, register_api


def _pipeline(tmp_path: Path, name: str = "edge_unit") -> dlt.Pipeline:
    return dlt.pipeline(
        pipeline_name=name,
        destination=dlt.destinations.dummy(completed_prob=1.0),
        dataset_name="edge",
        pipelines_dir=str(tmp_path),
    )


def _source(core_pages: list[list[dict[str, Any]]], devices: int = 2, seen: list[int] | None = None) -> Any:
    """A report source like the real ones: a ``core`` grain, a breakdown, and the sync log."""

    @dlt.source(name="edge")
    def edge() -> Any:
        @dlt.resource(name="core")
        def core() -> Iterator[list[dict[str, Any]]]:
            for page in core_pages:
                if seen is not None:
                    seen.append(len(page))
                yield page

        @dlt.resource(name="devices")
        def breakdown() -> Iterator[list[dict[str, Any]]]:
            yield [{"device": i} for i in range(devices)]

        @dlt.resource(name=SYNC_LOG)
        def sync_windows() -> Iterator[dict[str, Any]]:
            yield {"source": "edge", "loaded_at": "2026-11-18T06:00:00Z"}

        return core, breakdown, sync_windows

    return edge()


# --- the sync log ------------------------------------------------------------------------------------------


def test_a_multi_page_core_logs_one_sync_row_with_every_page_loaded(tmp_path: Path) -> None:
    pipeline = _pipeline(tmp_path)
    pages = [[{"day": 1}, {"day": 2}], [{"day": 3}], [{"day": 4}]]  # the last page short
    run_then_log(pipeline, _source(pages), require_rows="core")
    counts = row_counts(pipeline)
    assert counts["core"] == 4 and counts["devices"] == 2 and counts[SYNC_LOG] == 1


@pytest.mark.parametrize("pages", [[], [[]], [[], []]], ids=["no-page", "one-empty-page", "two-empty-pages"])
def test_a_core_of_empty_pages_is_no_sync_but_the_rest_still_loads(
    tmp_path: Path, pages: list[list[dict[str, Any]]]
) -> None:
    pipeline = _pipeline(tmp_path)
    run_then_log(pipeline, _source(pages), require_rows="core")
    counts = row_counts(pipeline)
    assert counts.get(SYNC_LOG, 0) == 0 and counts.get("core", 0) == 0
    assert counts["devices"] == 2


def test_an_empty_page_then_rows_is_a_sync(tmp_path: Path) -> None:
    pipeline = _pipeline(tmp_path)
    run_then_log(pipeline, _source([[], [{"day": 1}]]), require_rows="core")
    assert row_counts(pipeline)[SYNC_LOG] == 1


def test_a_required_grain_that_is_not_selected_is_no_sync(tmp_path: Path) -> None:
    pipeline = _pipeline(tmp_path)
    run_then_log(pipeline, _source([[{"day": 1}]]).with_resources("devices", SYNC_LOG), require_rows="core")
    counts = row_counts(pipeline)
    assert counts.get(SYNC_LOG, 0) == 0 and counts["devices"] == 2


def test_without_a_requirement_the_row_is_always_written(tmp_path: Path) -> None:
    pipeline = _pipeline(tmp_path)
    run_then_log(pipeline, _source([], devices=0))
    assert row_counts(pipeline)[SYNC_LOG] == 1


def test_the_synced_question_is_asked_after_every_data_page_is_in(tmp_path: Path) -> None:
    pipeline = _pipeline(tmp_path)
    seen: list[int] = []
    asked: list[int] = []

    def synced() -> bool:
        asked.append(sum(seen))
        return False

    run_then_log(pipeline, _source([[{"d": 1}], [{"d": 2}, {"d": 3}]], seen=seen), synced=synced)
    assert asked == [3]  # once, with all three rows extracted
    counts = row_counts(pipeline)
    assert counts.get(SYNC_LOG, 0) == 0 and counts["core"] == 3  # a stopped run keeps its data


def test_a_rerun_logs_one_more_row_and_loads_the_same_data_again(tmp_path: Path) -> None:
    pipeline = _pipeline(tmp_path)
    for _ in range(2):
        run_then_log(pipeline, _source([[{"day": 1}]]), require_rows="core")
        counts = row_counts(pipeline)
        counts.pop("_dlt_pipeline_state", None)
        assert counts == {"core": 1, "devices": 2, SYNC_LOG: 1}


# --- an empty report window is a failed sync ----------------------------------------------------------------


@pytest.mark.xfail(
    strict=True,
    reason="BUG: linkedin_ads.run_daily uses plain pipeline.run, so a window with no analytics rows still "
    "writes its sync_windows row and raises nothing",
)
@responses.activate
def test_a_linkedin_window_with_no_analytics_rows_fails_and_logs_no_sync(tmp_path: Path) -> None:
    """DESIGN.md §7 and the dlt-custom-source skill: a run that loads zero rows for a window that should
    have data is a failure, and (``omw.checks.freshness``) it writes no sync log row, so freshness fails."""
    register_api(responses, cap=0)  # every adAnalytics answer is empty
    auth = LinkedInAuth(VERSION, token_provider=lambda: "test-token")
    pipeline = _pipeline(tmp_path, "linkedin_edge")
    raised: Exception | None = None
    try:
        linkedin_run_daily(
            pipeline,
            today=date(2026, 10, 5),
            account_ids=[ACCOUNT],
            auth=auth,
            session=fast_session(auth),
            marts_sql=None,
            campaign_keys=False,
        )
    except RuntimeError as exc:
        raised = exc
    counts = row_counts(pipeline)
    assert counts.get("ad_analytics", 0) == 0 and counts["campaigns"] == 3
    assert counts.get("sync_windows", 0) == 0
    assert raised is not None


# --- the SQL statement splitter and the marts helpers -----------------------------------------------------


def test_statements_split_only_at_a_semicolon_that_ends_a_line() -> None:
    text = (
        "-- header comment\n"
        "CREATE OR REPLACE VIEW marts.a AS SELECT ';' AS s, 1; \n"
        "   -- an indented comment\n"
        "CREATE OR REPLACE VIEW marts.b AS\r\n"
        "SELECT 2 -- a trailing comment stays\r\n"
        "FROM raw.b;\r\n"
        "\n;\n;\n"
        "SELECT 3"
    )
    assert statements(text) == [
        "CREATE OR REPLACE VIEW marts.a AS SELECT ';' AS s, 1",
        "CREATE OR REPLACE VIEW marts.b AS\nSELECT 2 -- a trailing comment stays\nFROM raw.b",
        "SELECT 3",
    ]
    assert statements("") == [] and statements("-- only a comment;\n") == []


@pytest.mark.xfail(
    strict=True,
    reason="BUG: statements() splits at a ';' ending a comment line before it drops comment lines, cutting "
    "the statement in two",
)
def test_a_comment_line_that_ends_in_a_semicolon_does_not_end_the_statement() -> None:
    text = (
        "CREATE OR REPLACE VIEW marts.a AS\n"
        "-- spend is in minor units; divide by 100;\n"
        "SELECT spend / 100 AS spend FROM raw.a;\n"
    )
    assert statements(text) == ["CREATE OR REPLACE VIEW marts.a AS\nSELECT spend / 100 AS spend FROM raw.a"]


class _SqlClient:
    def __init__(self, answer: list[list[Any]] | None = None) -> None:
        self.sent: list[tuple[str, tuple[Any, ...]]] = []
        self.answer = answer

    def execute_sql(self, sql: str, *args: Any) -> Any:
        self.sent.append((sql, args))
        return self.answer


def _fake_pipeline(sql: _SqlClient) -> Any:
    @contextmanager
    def sql_client() -> Iterator[_SqlClient]:
        yield sql

    return SimpleNamespace(sql_client=sql_client, dataset_name="edge")


def test_apply_marts_renders_before_it_splits_and_counts_what_it_ran(tmp_path: Path) -> None:
    sql_file = tmp_path / "99_edge_marts.sql"
    sql_file.write_text("CREATE OR REPLACE VIEW marts.x AS SELECT 'DEFAULT' AS s;\n-- end\n")
    sent = _SqlClient()

    def render(text: str) -> str:
        return text.replace("'DEFAULT'", "'A';\nCREATE OR REPLACE VIEW marts.y AS SELECT 'B'")

    assert apply_marts(_fake_pipeline(sent), sql_file, render) == 2
    assert [sql for sql, _ in sent.sent] == [
        "CREATE OR REPLACE VIEW marts.x AS SELECT 'A'",
        "CREATE OR REPLACE VIEW marts.y AS SELECT 'B' AS s",
    ]


@pytest.mark.parametrize(("answer", "exists"), [(None, False), ([], False), ([[0]], False), ([[1]], True)])
def test_raw_table_exists_asks_for_the_dataset_prefixed_name(answer: Any, exists: bool) -> None:
    sent = _SqlClient(answer)
    assert raw_table_exists(_fake_pipeline(sent), "leads") is exists
    assert sent.sent[0][1] == ("edge___leads",)


# --- ops rows and the Meta pacing rows ---------------------------------------------------------------------


def test_a_pacing_event_row_is_in_column_order_and_its_time_an_instant() -> None:
    perth = datetime(2026, 10, 5, 12, 0, tzinfo=timezone(timedelta(hours=8)))
    row = PacingEvent("meta_ads", "act_1", "daily", "stopped", "utilisation", 96.5, 12.0, "x", perth).row()
    assert len(row) == len(PACING_EVENT_COLUMNS)
    assert row[0] == datetime(2026, 10, 5, 4, 0, tzinfo=UTC) and row[1:] == [
        "meta_ads",
        "act_1",
        "daily",
        "stopped",
        "utilisation",
        96.5,
        12.0,
        "x",
    ]
    naive = PacingEvent("meta_ads", "", "today", "slowed", recorded_at=datetime(2026, 10, 5, 4, 0)).row()
    assert naive[0] == datetime(2026, 10, 5, 4, 0, tzinfo=UTC)
    assert PacingEvent("meta_ads", "", "today", "slowed").row()[0].tzinfo is UTC


def test_no_pacing_events_insert_nothing_and_some_insert_once() -> None:
    warehouse = FakeWarehouse()
    assert record_pacing_events(warehouse, []) == 0 and warehouse.inserted == []  # type: ignore[arg-type]
    events = [
        PacingEvent("meta_ads", "a", "daily", "slowed"),
        PacingEvent("meta_ads", "b", "daily", "stopped"),
    ]
    assert record_pacing_events(warehouse, events) == 2  # type: ignore[arg-type]
    table, rows, columns = warehouse.inserted[0]
    assert (table, len(rows), columns) == (PACING_EVENTS, 2, list(PACING_EVENT_COLUMNS))


def test_a_destination_without_credentials_is_refused() -> None:
    pipeline = SimpleNamespace(
        destination_client=lambda: SimpleNamespace(config=SimpleNamespace(credentials=None))
    )
    with pytest.raises(RuntimeError, match="no credentials"), warehouse_client(pipeline):  # type: ignore[arg-type]
        pass


def test_pacing_rows_for_a_quiet_a_slowed_and_a_stopped_run() -> None:
    quiet = MetaPacer()
    assert pacing_events("daily", ["act_1"], quiet, None) == []

    slowed = MetaPacer()
    slowed.summary.requests, slowed.summary.sleeps = 40, 3
    slowed.summary.peak_utilisation, slowed.summary.total_sleep_seconds = 88.0, 42.5
    [event] = pacing_events("weekly", ["act_1", "act_2"], slowed, None)
    assert (event.account_id, event.mode, event.event, event.reason) == (
        "act_1,act_2",
        "weekly",
        "slowed",
        "utilisation",
    )
    assert (event.utilisation, event.sleep_seconds) == (88.0, 42.5)
    assert event.detail == "3 sleeps over 40 requests; tier unknown"

    stop = PacerStop(StopReason.RATE_LIMITED, 99.0, "code 17")
    [stopped] = pacing_events("today", ["act_1"], slowed, stop)  # a stop is one row, never a summary too
    assert (stopped.event, stopped.reason, stopped.utilisation, stopped.sleep_seconds) == (
        "stopped",
        "rate_limited",
        99.0,
        42.5,
    )
    assert stopped.detail == "code 17"
    assert RunResult("daily", stopped=stop).ok  # a pacer stop is a clean end


# --- warehouse credentials ---------------------------------------------------------------------------------


def test_credentials_take_each_field_from_dlt_with_defaults(monkeypatch: pytest.MonkeyPatch) -> None:
    secrets: dict[str, Any] = {"host": "clickhouse", "http_port": "8443", "secure": "1"}
    monkeypatch.setattr(client_module, "_secret", secrets.get)
    assert client_module.pipeline_credentials() == {
        "host": "clickhouse",
        "port": 8443,
        "username": "pipeline",
        "password": "",
        "secure": True,
    }
    secrets.update(http_port=None, secure=0, username="loader", password="p")
    found = client_module.pipeline_credentials()
    assert (found["port"], found["secure"], found["username"], found["password"]) == (
        8123,
        False,
        "loader",
        "p",
    )


def test_without_dlt_credentials_the_compose_settings_are_used(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(client_module, "_secret", lambda _name: None)
    monkeypatch.setenv("OMW_CLICKHOUSE_HOST", "ch.test")
    monkeypatch.setenv("OMW_CLICKHOUSE_HTTP_PORT", "18123")
    monkeypatch.setenv("OMW_PIPELINE_PASSWORD", "synthetic")
    assert client_module.pipeline_credentials() == {
        "host": "ch.test",
        "port": 18123,
        "username": "pipeline",
        "password": "synthetic",
        "secure": False,
    }


# --- the Twenty stage settings ------------------------------------------------------------------------------


def test_lost_stages_are_checked_deduplicated_and_never_also_won() -> None:
    assert lost_stages(None) == () and lost_stages([]) == ()
    assert lost_stages(["LOST", " LOST ", "CLOSED_LOST"]) == ("LOST", "CLOSED_LOST")
    assert lost_stages("LOST") == ("LOST",)
    with pytest.raises(ValueError, match="CUSTOMER is also a closed-won stage"):
        lost_stages(["CUSTOMER"], won=("CUSTOMER",))
    for bad in ("", "x') OR 1=1 --", "a\\b", "_LOST"):
        with pytest.raises(ValueError, match="is not a stage name"):
            lost_stages([bad])
    with pytest.raises(ValueError, match="is not a stage name"):
        won_stages(["  "])


def test_render_puts_won_and_lost_where_the_markers_are_and_says_none_when_none() -> None:
    text = (
        "-- Closed-won stages here: CUSTOMER\n"
        "-- Closed-lost stages here: none\n"
        "SELECT stage IN (/*won_stages*/'CUSTOMER'/*won_stages*/) AS is_won,\n"
        "       stage IN (/*lost_stages*//*lost_stages*/) AS is_lost\n"
    )
    rendered = render_won_stages(["WON", "RENEWED"], ["LOST"])(text)
    assert "Closed-won stages here: WON, RENEWED\n" in rendered
    assert "Closed-lost stages here: LOST\n" in rendered
    assert "(/*won_stages*/'WON', 'RENEWED'/*won_stages*/)" in rendered
    assert "(/*lost_stages*/'LOST'/*lost_stages*/)" in rendered
    assert render_won_stages(["WON"])(rendered).count("Closed-lost stages here: none") == 1
    assert render_won_stages(["CUSTOMER"])(text) == text  # the default renders to itself
    with pytest.raises(ValueError, match="also a closed-won stage"):
        render_won_stages(["WON"], ["WON"])
