"""Round 2 for the demo's runs against the warehouse: a run that fails part-way and is run again, a second
identical run, the restatement report when a day goes missing, and the command line's bad values.

The warehouse is the round-1 fake, extended so a ``DROP TABLE`` really removes the table.
"""

from __future__ import annotations

import re
from datetime import timedelta
from pathlib import Path
from typing import Any

import pytest

from omw.cli import main
from omw.demo import cli, warehouse
from omw.demo.examples import MAX_ROWS, Example, examples, render
from omw.demo.fixtures import SOURCES, Manifest
from omw.demo.restatement import WATCHED, Change, Observation, as_rows
from omw.demo.world import MIN_DAYS
from omw.metrics import Mood
from tests.unit.demo.conftest import TODAY
from tests.unit.demo.test_edge_warehouse import FakeWarehouse

_DROP = re.compile(r"DROP TABLE IF EXISTS raw\.`(\w+)`")


class DroppingWarehouse(FakeWarehouse):
    """The round-1 fake, where dropping a raw table removes it and its dlt loads."""

    def command(self, sql: str) -> None:
        super().command(sql)
        if found := _DROP.fullmatch(sql):
            name = found[1]
            self.rows.pop(name, None)
            if name.endswith("____dlt_loads"):
                self.loads.pop(name.removesuffix("____dlt_loads"), None)


class Pipelines:
    """Stands in for ``load_snapshot``: each source it loads gets a table and a new dlt load id, and the
    source named in ``fail_at`` raises after the ones before it have landed, as a pipeline error would."""

    def __init__(self, client: FakeWarehouse) -> None:
        self.client = client
        self.fail_at: str | None = None
        self.loads = 0

    def __call__(self, _run: Any, sources: tuple[str, ...] = SOURCES) -> dict[str, dict[str, int]]:
        for source in sources:
            if source == self.fail_at:
                raise RuntimeError(f"{source}: 503 from the platform")
            self.loads += 1
            self.client.loads.setdefault(source, []).append(f"17000{self.loads:05d}.1")
            self.client.rows[f"{source}___main"] = 10 * self.loads
        return {}


@pytest.fixture
def stack(monkeypatch: pytest.MonkeyPatch) -> tuple[DroppingWarehouse, Pipelines, list[tuple[str, ...]]]:
    client = DroppingWarehouse()
    pipelines = Pipelines(client)
    keys: list[tuple[str, ...]] = []
    monkeypatch.setattr(cli, "client", lambda _user: client)
    monkeypatch.setattr(cli, "load_snapshot", pipelines)
    monkeypatch.setattr(cli, "set_campaign_key", lambda _c, *args: keys.append(args))
    monkeypatch.setattr(cli, "observe_all", lambda _c: {w.source: Observation(0, 0, {}) for w in WATCHED})
    monkeypatch.setattr(warehouse, "destination", lambda: "dummy")
    return client, pipelines, keys


# ---- a second identical run -----------------------------------------------------------------------------


def test_running_the_first_load_twice_replaces_the_demo_s_own_data(
    stack: tuple[DroppingWarehouse, Pipelines, list[tuple[str, ...]]], demo_dir: Path, manifest: Manifest
) -> None:
    client, _, keys = stack
    cli.first_load(demo_dir, manifest, "dlt", force=False)
    first = warehouse.fingerprint(client)
    cli.first_load(demo_dir, manifest, "dlt", force=False)  # `make demo` again: no --force needed
    assert warehouse.owned(client) and warehouse.fingerprint(client) != first
    assert client.marker is not None and len(client.marker) == 1  # the reset dropped the old record
    assert set(client.loads) == set(SOURCES) and all(len(ids) == 1 for ids in client.loads.values())
    manual = [
        k for entry in manifest.data["campaign_keys"] for k in entry["campaigns"] if k["origin"] == "manual"
    ]
    assert len(keys) == 2 * len(manual) == 2  # the hand-set key is set again after every reset


def test_two_daily_syncs_in_a_row_are_both_the_demo_s_own(
    stack: tuple[DroppingWarehouse, Pipelines, list[tuple[str, ...]]], demo_dir: Path, manifest: Manifest
) -> None:
    client, _, _ = stack
    cli.first_load(demo_dir, manifest, "dlt", force=False)
    for expected_marks in (2, 3):
        changes = cli.daily_sync(demo_dir, manifest, "dlt")
        assert [c.watch.source for c in changes] == [w.source for w in WATCHED]
        assert warehouse.owned(client) and len(client.marker or []) == expected_marks


# ---- a run that fails part-way, then runs again ---------------------------------------------------------


def test_a_first_load_that_failed_part_way_can_be_run_again_without_force(
    stack: tuple[DroppingWarehouse, Pipelines, list[tuple[str, ...]]], demo_dir: Path, manifest: Manifest
) -> None:
    """The module docstring: the demo refuses a warehouse whose source data it did not load itself. Here
    every table was loaded by the demo, in the run that just failed; the refusal says otherwise."""
    client, pipelines, _ = stack
    pipelines.fail_at = "ga4"
    with pytest.raises(RuntimeError, match="503"):
        cli.first_load(demo_dir, manifest, "dlt", force=False)
    assert set(client.loads) == {"search_console", "meta_ads", "google_ads"}  # three landed before the error
    pipelines.fail_at = None
    cli.first_load(demo_dir, manifest, "dlt", force=False)
    assert warehouse.owned(client)


def test_a_daily_sync_that_failed_part_way_can_be_run_again(
    stack: tuple[DroppingWarehouse, Pipelines, list[tuple[str, ...]]], demo_dir: Path, manifest: Manifest
) -> None:
    client, pipelines, _ = stack
    cli.first_load(demo_dir, manifest, "dlt", force=False)
    pipelines.fail_at = "stripe"
    with pytest.raises(RuntimeError, match="503"):
        cli.daily_sync(demo_dir, manifest, "dlt")
    pipelines.fail_at = None
    cli.daily_sync(demo_dir, manifest, "dlt")  # refused: "does not hold the demo's first load"
    assert warehouse.owned(client)


def test_a_first_load_that_failed_before_any_load_landed_never_owns_an_evaluation_seed(
    stack: tuple[DroppingWarehouse, Pipelines, list[tuple[str, ...]]], demo_dir: Path, manifest: Manifest
) -> None:
    """The first source fails: no dlt load landed, so the partial record covers an empty fingerprint. An
    evaluation seed loaded afterwards has no dlt loads either, and is not the demo's to drop."""
    client, pipelines, _ = stack
    pipelines.fail_at = SOURCES[0]
    with pytest.raises(RuntimeError, match="503"):
        cli.first_load(demo_dir, manifest, "dlt", force=False)
    client.rows["stripe___invoices"] = 40  # `omw eval seed`: raw tables, no ____dlt_ ones
    client.seeded = True
    assert not warehouse.interrupted(client)
    with pytest.raises(warehouse.DemoRefusedError, match="evaluation seed"):
        warehouse.reset(client)
    assert "stripe___invoices" in client.rows


def test_a_daily_sync_never_completes_a_first_load_that_failed(
    stack: tuple[DroppingWarehouse, Pipelines, list[tuple[str, ...]]], demo_dir: Path, manifest: Manifest
) -> None:
    """A daily sync loads only the re-pulled windows: over a first load that stopped at GA4 it would record
    sources that never loaded their history as a complete demo load. Only a first load may resume it."""
    client, pipelines, _ = stack
    pipelines.fail_at = "ga4"
    with pytest.raises(RuntimeError, match="503"):
        cli.first_load(demo_dir, manifest, "dlt", force=False)
    pipelines.fail_at = None
    with pytest.raises(warehouse.DemoRefusedError, match="first load"):
        cli.daily_sync(demo_dir, manifest, "dlt")
    assert not warehouse.owned(client)
    cli.first_load(demo_dir, manifest, "dlt", force=False)
    assert warehouse.owned(client)


def test_a_failed_run_never_records_ownership_of_what_it_left_behind(
    stack: tuple[DroppingWarehouse, Pipelines, list[tuple[str, ...]]], demo_dir: Path, manifest: Manifest
) -> None:
    """Whatever the fix for the re-run, a failed load must not leave a record that claims a complete one."""
    client, pipelines, _ = stack
    pipelines.fail_at = "linkedin_ads"
    with pytest.raises(RuntimeError):
        cli.first_load(demo_dir, manifest, "dlt", force=False)
    assert client.marker is None or warehouse.recorded(client) != warehouse.fingerprint(client)
    pipelines.fail_at = None
    cli.first_load(demo_dir, manifest, "dlt", force=True)
    assert warehouse.owned(client) and set(client.loads) == set(SOURCES)


# ---- the restatement report -----------------------------------------------------------------------------


@pytest.mark.xfail(
    strict=True,
    raises=AssertionError,
    reason="BUG: demo/restatement.py Change counts a day that vanished in the sync neither as restated nor "
    "anywhere else, so the report reads as a clean replace; awaits the operator's slices design ruling",
)
def test_a_day_the_sync_lost_shows_up_in_the_report() -> None:
    """The daily sync must replace its window, never drop from it (module docstring). A day loaded before
    and missing after came back with a different number (none), so it must not vanish from the report."""
    before = Observation(3, 0, {"2026-11-15": 10.0, "2026-11-16": 5.0, "2026-11-17": 4.0})
    after = Observation(2, 0, {"2026-11-15": 10.0, "2026-11-17": 4.0})
    change = Change(WATCHED[1], before, after)
    _, rows = as_rows([change])
    assert "2026-11-16" in change.restated or rows[0][3] > 0


def test_a_restated_day_that_is_also_the_newest_is_the_example_and_counted_once() -> None:
    before = Observation(2, 0, {"2026-12-31": 1.0})
    after = Observation(3, 0, {"2026-12-31": 2.0, "2027-01-01": 3.0})
    change = Change(WATCHED[3], before, after)
    assert (change.restated, change.new) == (["2026-12-31"], ["2027-01-01"])
    assert change.example == "2026-12-31: 1.00 -> 2.00 sessions"
    assert as_rows([change])[1][0][1:6] == [2, 3, 1, 1, 0]


# ---- the examples and their printout --------------------------------------------------------------------


def test_the_settled_window_is_thirty_whole_days_ending_before_search_console_revises() -> None:
    settled = examples(TODAY)[0].time_range
    assert isinstance(settled, dict)
    start, end = (TODAY - timedelta(days=34)).isoformat(), (TODAY - timedelta(days=5)).isoformat()
    assert settled == {"start": start, "end": end}
    assert (TODAY - timedelta(days=5) - (TODAY - timedelta(days=34))).days + 1 == 30


@pytest.mark.parametrize(
    ("count", "more"), [(MAX_ROWS - 1, None), (MAX_ROWS, None), (MAX_ROWS + 1, 1), (50, 42)]
)
def test_render_shows_at_most_max_rows_and_says_how_many_more(count: int, more: int | None) -> None:
    example = Example("q", "s", Mood.SERVE, ["m"])
    answer = {"mood": "serve", "columns": ["name", "m"], "rows": [[f"row{n}", n] for n in range(count)]}
    lines = render(1, example, answer).splitlines()
    shown = [line for line in lines if line.startswith("    row")]
    assert len(shown) == min(count, MAX_ROWS)
    trailer = [line for line in lines if "more rows" in line]
    assert trailer == ([] if more is None else [f"    ... {more} more rows"])


# ---- the command line's bad values ----------------------------------------------------------------------


@pytest.mark.parametrize("days", [str(MIN_DAYS - 1), "0", "-5"])
def test_a_history_too_short_on_the_command_line_is_a_usage_error_not_a_traceback(
    tmp_path: Path, days: str
) -> None:
    try:
        code = main(["demo", "generate", "--out", str(tmp_path), "--today", "2026-11-18", "--days", days])
    except SystemExit as exc:  # argparse's own usage error
        code = exc.code
    assert code not in (0, None)
    assert not (tmp_path / "manifest.json").exists()
