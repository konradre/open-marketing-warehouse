"""Edge cases of the demo's side of the warehouse, against a fake ClickHouse client: ownership of the data,
the restatement report, the shared-key table, the printed answers, and the loaders' failure paths."""

from __future__ import annotations

import argparse
import re
from dataclasses import dataclass, field
from datetime import timedelta
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import dlt
import pytest

from omw.demo import cli, keys, load, warehouse
from omw.demo.examples import Example, _cell, problem, render, table
from omw.demo.fixtures import Manifest
from omw.demo.replay import Replay
from omw.demo.restatement import WATCHED, Change, Observation, as_rows, compare, observe
from omw.metrics import Mood
from omw.pipelines import meta_ads, search_console

# ---- a fake warehouse -----------------------------------------------------------------------------------


@dataclass
class Result:
    result_rows: list[tuple[Any, ...]]


@dataclass
class FakeWarehouse:
    """Just enough of ClickHouse for ``omw.demo.warehouse``: raw tables with row counts, dlt load ids per
    source, the demo marker and the evaluation seed's marker."""

    rows: dict[str, int] = field(default_factory=dict)
    """raw table -> rows."""
    loads: dict[str, list[str]] = field(default_factory=dict)
    """source -> its dlt load ids."""
    marker: list[str] | None = None
    seeded: bool = False
    commands: list[str] = field(default_factory=list)

    def tables(self) -> list[str]:
        return sorted({*self.rows, *(f"{source}____dlt_loads" for source in self.loads)})

    def query(self, sql: str) -> Result:
        if "FROM system.tables WHERE database = 'raw'" in sql:
            names = self.tables()
            return Result([(n, "MergeTree") for n in names] if "engine" in sql else [(n,) for n in names])
        if "FROM system.tables" in sql:
            return Result([])
        if found := re.search(r"max\(load_id\), count\(\) FROM raw\.`(\w+)____dlt_loads`", sql):
            ids = self.loads[found[1]]
            return Result([(max(ids), len(ids))])
        if found := re.search(r"SELECT count\(\) FROM raw\.`(\w+)`", sql):
            return Result([(self.rows[found[1]],)])
        if sql == f"EXISTS TABLE {warehouse.MARKER}":
            return Result([(int(self.marker is not None),)])
        if "argMax(loads, loaded_at)" in sql:
            return Result([(self.marker[-1] if self.marker else "",)])
        if sql == "EXISTS TABLE ops.eval_seed":
            return Result([(int(self.seeded),)])
        if sql.startswith("EXISTS TABLE"):
            return Result([(0,)])
        raise AssertionError(f"unexpected query: {sql}")

    def command(self, sql: str) -> None:
        self.commands.append(sql)
        if sql == f"DROP TABLE IF EXISTS {warehouse.MARKER}":
            self.marker = None
        if sql.startswith("CREATE TABLE IF NOT EXISTS ops.demo_load") and self.marker is None:
            self.marker = []

    def insert(self, table: str, data: list[list[Any]], column_names: list[str]) -> None:
        assert table == warehouse.MARKER and self.marker is not None
        self.marker.append(data[0][column_names.index("loads")])


def _demo_loaded(manifest: Manifest) -> FakeWarehouse:
    client = FakeWarehouse(
        rows={"meta_ads___insights_campaigns": 10, "stripe___invoices": 4},
        loads={"meta_ads": ["1700000000.1"], "stripe": ["1700000000.2"]},
    )
    warehouse.mark(client, manifest)
    return client


# ---- ownership ------------------------------------------------------------------------------------------


def test_a_warehouse_dlt_never_loaded_has_an_empty_fingerprint_and_no_record() -> None:
    client = FakeWarehouse()
    assert warehouse.fingerprint(client) == "" and warehouse.recorded(client) is None
    assert not warehouse.owned(client)
    assert warehouse.reset(client) == 0  # nothing there: nothing to refuse


def test_the_demo_owns_what_it_just_loaded_and_loses_it_to_a_later_sync(manifest: Manifest) -> None:
    client = _demo_loaded(manifest)
    assert warehouse.owned(client)
    assert warehouse.fingerprint(client) == "meta_ads=1700000000.1/1 stripe=1700000000.2/1"
    client.loads["stripe"].append("1700000999.0")  # a real sync ran afterwards
    assert not warehouse.owned(client)
    with pytest.raises(warehouse.DemoRefusedError, match="source data the demo did not load"):
        warehouse.reset(client)
    assert not any(c.startswith("DROP") for c in client.commands)  # refused before dropping anything


def test_a_seeded_warehouse_is_named_in_the_refusal_and_force_replaces_it() -> None:
    client = FakeWarehouse(rows={"ga4___core": 30}, seeded=True)
    with pytest.raises(warehouse.DemoRefusedError, match="an evaluation seed"):
        warehouse.reset(client)
    assert warehouse.reset(client, force=True) == 1
    assert f"DROP TABLE IF EXISTS {warehouse.MARKER}" in client.commands


def test_the_latest_mark_wins(manifest: Manifest) -> None:
    client = _demo_loaded(manifest)
    client.loads["meta_ads"].append("1700000500.0")
    warehouse.mark(client, manifest)  # the demo's own daily sync
    assert warehouse.owned(client) and len(client.marker or []) == 2


def test_row_counts_leave_out_dlt_bookkeeping_and_sync_windows() -> None:
    client = FakeWarehouse(
        rows={
            "stripe___invoices": 4,
            "stripe___customers": 2,
            "stripe___sync_windows": 9,
            "stripe____dlt_pipeline_state": 5,
            "twenty___people": 3,
            "unrelated_table": 100,
        }
    )
    assert warehouse.row_counts(client) == {"stripe": (2, 6), "twenty": (1, 3)}
    assert "unrelated_table" not in warehouse.source_tables(client)


# ---- the restatement report -----------------------------------------------------------------------------


class ObserveClient:
    def __init__(self, rows: int, distinct: int, by_day: list[tuple[Any, Any]]) -> None:
        self.answers = [[(rows, distinct)], by_day]
        self.sql: list[str] = []

    def query(self, sql: str) -> Result:
        self.sql.append(sql)
        return Result(self.answers[len(self.sql) - 1])


def test_observe_counts_rows_sharing_a_key_as_duplicates() -> None:
    client = ObserveClient(12, 10, [("2026-11-16", 5), ("2026-11-17", "7.5")])
    watch = WATCHED[1]
    found = observe(client, watch)  # type: ignore[arg-type]
    assert found == Observation(12, 2, {"2026-11-16": 5.0, "2026-11-17": 7.5})
    assert "uniqExact(account_id, date, campaign_id)" in client.sql[0]


def test_a_day_that_comes_back_unchanged_is_not_restated_and_nothing_restated_has_no_example() -> None:
    before = Observation(2, 0, {"2026-11-15": 10.0, "2026-11-16": 5.0})
    same = Change(WATCHED[0], before, before)
    assert (same.restated, same.new, same.example) == ([], [], "")


def test_the_example_is_the_latest_restated_day_across_a_month_end() -> None:
    before = Observation(3, 0, {"2026-10-30": 1.0, "2026-10-31": 2.0, "2026-11-01": 3.0})
    after = Observation(3, 0, {"2026-10-30": 1.5, "2026-10-31": 2.0, "2026-11-01": 3.25})
    change = Change(WATCHED[0], before, after)
    assert change.restated == ["2026-10-30", "2026-11-01"]
    assert change.example == "2026-11-01: 3.00 -> 3.25 clicks"


def test_duplicate_keys_after_a_sync_are_reported_not_hidden() -> None:
    before = {w.source: Observation(2, 0, {"2026-11-16": 5.0}) for w in WATCHED}
    after = {
        w.source: Observation(4, 2 if w.source == "meta_ads" else 0, {"2026-11-16": 5.0}) for w in WATCHED
    }
    _, rows = as_rows(compare(before, after))
    assert {row[0]: row[5] for row in rows}["meta_ads"] == 2
    assert sum(row[5] for row in rows) == 2


def test_compare_needs_every_watched_source() -> None:
    before = {w.source: Observation(0, 0, {}) for w in WATCHED}
    after = dict(before)
    after.pop("twenty")
    with pytest.raises(KeyError):
        compare(before, after)


# ---- the shared campaign keys ---------------------------------------------------------------------------


class KeysClient:
    def query(self, sql: str) -> Result:
        if "marts.campaign_keys" in sql:
            return Result(
                [
                    ("linkedin_ads", "800004", "abm_tier_1", "LI | ABM Tier 1", "manual"),
                    ("google_ads", "20010001", "brand_search", "Brand - Search", "derived"),
                    ("meta_ads", "1", "brand_search", "Brand", "derived"),
                ]
            )
        if "ga4_campaigns" in sql:
            return Result([("brand_search", 40), ("(direct)", 900)])
        if "stripe_revenue" in sql:
            return Result([("brand_search", 3), ("", 7)])
        if "twenty_pipeline" in sql:
            return Result([("", 2)])
        raise AssertionError(sql)


def test_shared_keys_mark_manual_keys_fill_gaps_and_count_the_unattributed() -> None:
    columns, rows = keys.shared_keys(KeysClient())  # type: ignore[arg-type]
    assert columns == keys.COLUMNS
    assert rows == [
        ["abm_tier_1", "-", "-", "LI | ABM Tier 1 *", 0, 0, 0],
        ["brand_search", "Brand", "Brand - Search", "-", 40, 3, 0],
        ["(no key)", "-", "-", "-", "-", 7, 2],
    ]


# ---- the printed answers --------------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("value", "text"),
    [
        (None, "-"),
        (True, "True"),  # a bool is not a count
        (0, "0"),
        (-1234, "-1,234"),
        (0.005, "0.01"),
        (-2.5, "-2.50"),
        ("1234.5", "1,234.50"),
        ("1.2.3", "1.2.3"),
        ("2026-11-18", "2026-11-18"),
        ("", ""),
    ],
)
def test_cells_format_numbers_and_leave_other_text_alone(value: Any, text: str) -> None:
    assert _cell(value) == text


@pytest.mark.xfail(strict=True, reason="BUG: examples.table raises TypeError when there are no rows")
def test_a_table_without_rows_is_its_header() -> None:
    assert table(["source", "rows"], [], indent="") == ["source  rows"]


def test_render_of_an_empty_answer_shows_no_table_and_a_clarify_lists_candidates() -> None:
    example = Example("Spend?", "why", Mood.CLARIFY, ["spend"], "last_7_days")
    text = render(4, example, {"mood": "clarify", "rows": [], "candidates": [
        {"name": "meta_spend", "description": "Meta"}, {"name": "google_spend", "description": "Google"}
    ]}, total=6)  # fmt: skip
    assert "[4/6] Spend?" in text and "    - meta_spend: Meta" in text
    assert "more rows" not in text
    assert Example("q", "s", Mood.SERVE, ["m"]).call == 'query_metrics({"metrics": ["m"]})'


def test_problem_names_a_wrong_mood_and_a_missing_caveat() -> None:
    example = Example("q", "s", Mood.DISCLOSE, ["channel_sessions"], caveat="overcount check fail")
    assert "expected disclose, got serve" in problem(example, {"mood": "serve", "reason": ""})
    assert "no caveat mentions" in problem(example, {"mood": "disclose"})
    assert "no caveat mentions" in problem(example, {"mood": "disclose", "caveats": ["stale source"]})
    found = {"mood": "disclose", "caveats": ["ga4.channels overcount check fail on 3 days"]}
    assert problem(example, found) == ""


# ---- the command line -----------------------------------------------------------------------------------


def test_a_refusal_is_an_exit_code_not_a_traceback(monkeypatch: pytest.MonkeyPatch) -> None:
    def refuse(_args: argparse.Namespace) -> int:
        raise warehouse.DemoRefusedError("foreign data")

    monkeypatch.setitem(cli.HANDLERS, "drop", refuse)
    assert cli.handle(argparse.Namespace(action="drop", verbose=True, force=False)) == 1


def test_a_daily_sync_on_a_warehouse_the_demo_does_not_own_loads_nothing(
    monkeypatch: pytest.MonkeyPatch, manifest: Manifest, tmp_path: Path
) -> None:
    client = FakeWarehouse(rows={"stripe___invoices": 4}, loads={"stripe": ["1"]})
    monkeypatch.setattr(cli, "client", lambda _user: client)

    def must_not_load(*_args: Any, **_kwargs: Any) -> None:
        raise AssertionError("loaded into a warehouse the demo does not own")

    monkeypatch.setattr(cli, "load_snapshot", must_not_load)
    with pytest.raises(warehouse.DemoRefusedError, match="first"):
        cli.daily_sync(tmp_path, manifest, str(tmp_path))


def test_unexpected_checks_name_extra_failures_and_faults_that_went_unnoticed(manifest: Manifest) -> None:
    def run(*failed: tuple[str, str, str]) -> Any:
        return SimpleNamespace(failed=[SimpleNamespace(source=s, check=c, report=r) for s, c, r in failed])

    assert cli.unexpected_checks(manifest, run()) == []
    assert cli.unexpected_checks(manifest, run(("ga4", "freshness", "core"))) == ["ga4/freshness/core failed"]
    faulty = Manifest(manifest.seed, manifest.today, manifest.days, {**manifest.data, "fault": "overcount"})
    assert cli.unexpected_checks(faulty, run()) == [
        "ga4/overcount/channels passed with the fault `overcount` planted"
    ]
    assert cli.unexpected_checks(faulty, run(("ga4", "overcount", "channels"))) == []


# ---- the loaders ----------------------------------------------------------------------------------------


def _run(demo_dir: Path, manifest: Manifest, tmp_path: Path, first: bool) -> load.Run:
    snapshot = "initial" if first else "restated"
    replay = Replay(demo_dir / snapshot, manifest.data["accounts"])
    destination = dlt.destinations.dummy(completed_prob=1.0)
    return load.Run(manifest, snapshot, replay, destination, str(tmp_path), first)  # type: ignore[arg-type]


def test_the_first_load_window_is_exactly_the_initial_snapshot(
    demo_dir: Path, manifest: Manifest, tmp_path: Path
) -> None:
    run = _run(demo_dir, manifest, tmp_path, first=True)
    days = manifest.calendar.span("initial")
    assert (run.history.start, run.history.end, run.history.days) == (days[0], days[-1], len(days))
    assert run.today == manifest.today - timedelta(days=1)
    assert _run(demo_dir, manifest, tmp_path, first=False).today == manifest.today


def test_a_failed_backfill_chunk_stops_the_load_before_the_daily_sync(
    demo_dir: Path, manifest: Manifest, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(search_console, "build_pipeline", lambda *_: "pipeline")
    failed = SimpleNamespace(
        ok=False, failed="2026-05-01..2026-07-29", error=RuntimeError("503"), completed=[]
    )
    monkeypatch.setattr(search_console, "run_backfill", lambda *_a, **_k: failed)
    daily: list[Any] = []

    def run_daily(*_a: Any, **kwargs: Any) -> dict[str, int]:
        daily.append(kwargs)
        return {}

    monkeypatch.setattr(search_console, "run_daily", run_daily)
    with pytest.raises(RuntimeError, match="backfill failed at 2026-05-01") as raised:
        load.load_search_console(_run(demo_dir, manifest, tmp_path, first=True))
    assert isinstance(raised.value.__cause__, RuntimeError) and daily == []


def test_a_daily_load_never_backfills(
    demo_dir: Path, manifest: Manifest, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(search_console, "build_pipeline", lambda *_: "pipeline")

    def no_backfill(*_a: Any, **_k: Any) -> None:
        raise AssertionError("a daily sync ran the backfill")

    monkeypatch.setattr(search_console, "run_backfill", no_backfill)
    monkeypatch.setattr(search_console, "run_daily", lambda *a, **k: {"core": 3})
    assert load.load_search_console(_run(demo_dir, manifest, tmp_path, first=False)) == {"core": 3}


def test_a_pacer_stop_fails_the_meta_load(
    demo_dir: Path, manifest: Manifest, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(meta_ads, "build_pipeline", lambda *_: "pipeline")
    stopped = SimpleNamespace(stopped=SimpleNamespace(detail="Graph API error 4"), counts={})
    monkeypatch.setattr(meta_ads, "run", lambda *_a, **_k: stopped)
    with pytest.raises(RuntimeError, match="Graph API error 4"):
        load.load_meta_ads(_run(demo_dir, manifest, tmp_path, first=False))


def test_load_snapshot_runs_only_the_sources_asked_for(
    demo_dir: Path, manifest: Manifest, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    called: list[str] = []

    def loader(source: str) -> Any:
        def run(_run: load.Run) -> dict[str, int]:
            called.append(source)
            return {f"{source}___x": 2, "_dlt_loads": 1}

        return run

    for source in load.LOADERS:
        monkeypatch.setitem(load.LOADERS, source, loader(source))
    found = load.load_snapshot(_run(demo_dir, manifest, tmp_path, first=False), ("stripe", "twenty"))
    assert called == ["stripe", "twenty"] and set(found) == {"stripe", "twenty"}
    assert load.load_snapshot(_run(demo_dir, manifest, tmp_path, first=False), ()) == {}
