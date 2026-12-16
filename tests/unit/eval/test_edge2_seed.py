"""Round-2 edge cases of the loader against a warehouse that keeps state: a seed that fails half-way through
the load, the re-run after it, and the order objects are dropped in (views before the tables they read)."""

from __future__ import annotations

import re
from typing import Any

import pytest

from omw.checks.runner import CheckRun
from omw.eval import seed
from omw.eval.raw_schema import RAW_TABLES
from omw.eval.world import World


class Result:
    def __init__(self, rows: list[tuple[Any, ...]]) -> None:
        self.result_rows = rows


class StatefulWarehouse:
    """Keeps the raw tables, marts views and marker it was asked to create or drop; fails the n-th insert
    when told to, as a lost connection would."""

    def __init__(self, fail_on_insert: int | None = None) -> None:
        self.objects: dict[str, dict[str, str]] = {"raw": {}, "marts": {}}
        self.marker = False
        self.fail_on_insert = fail_on_insert
        self.inserted = 0
        self.log: list[str] = []

    def query(self, sql: str) -> Result:
        if sql.startswith("EXISTS TABLE"):
            return Result([(1 if seed.MARKER in sql and self.marker else 0,)])
        for database, found in self.objects.items():
            if f"database = '{database}'" in sql:
                return Result(list(found.items()))
        return Result([])

    def command(self, sql: str) -> None:
        self.log.append(sql)
        if match := re.match(r"CREATE TABLE (raw|marts)\.`(\w+)`", sql):
            self.objects[match[1]][match[2]] = "MergeTree"
        elif match := re.match(r"CREATE OR REPLACE VIEW (marts)\.(\w+)", sql):
            self.objects[match[1]][match[2]] = "View"
        elif match := re.match(r"DROP (?:TABLE|VIEW) IF EXISTS (raw|marts)\.`(\w+)`", sql):
            self.objects[match[1]].pop(match[2], None)
        elif sql.startswith(f"CREATE TABLE {seed.MARKER}"):
            self.marker = True
        elif sql == f"DROP TABLE IF EXISTS {seed.MARKER}":
            self.marker = False

    def insert(self, table: str, data: list[list[Any]], column_names: list[str]) -> None:
        self.inserted += 1
        if self.fail_on_insert is not None and self.inserted >= self.fail_on_insert:
            raise ConnectionError(f"connection lost while inserting into {table}")
        self.log.append(f"INSERT {table}")


@pytest.fixture
def offline(monkeypatch: pytest.MonkeyPatch) -> None:
    """The steps after the load talk to a real ClickHouse; they are not what these tests are about."""
    monkeypatch.setattr(seed, "apply_views", lambda client: 0)
    monkeypatch.setattr(seed, "write_campaign_keys", lambda client, world: None)
    monkeypatch.setattr(seed, "apply_ops_sql", lambda client: None)
    monkeypatch.setattr(seed, "run_checks", lambda client, now, today: CheckRun([]))


def test_a_seed_that_fails_half_way_raises_and_leaves_no_marker_claiming_success(
    world: World, offline: None
) -> None:
    warehouse = StatefulWarehouse(fail_on_insert=5)
    with pytest.raises(ConnectionError):
        seed.seed(warehouse, world)
    assert not warehouse.marker and not seed.seeded(warehouse)
    assert 0 < len(warehouse.objects["raw"]) < len(RAW_TABLES)  # half a load is on disk


@pytest.mark.xfail(
    strict=True,
    reason="BUG: drop() removes the marker before the load and only seed()'s last step writes it again, "
    "so after a failed load the seed's own half-loaded tables count as foreign data and a plain re-run "
    "is refused ('raw holds N source tables this seed did not create')",
)
def test_a_seed_that_failed_half_way_can_be_run_again_without_force(world: World, offline: None) -> None:
    """The guard protects source data the seed "did not seed itself" (``seed.py``); the tables a failed
    seed left behind are its own."""
    warehouse = StatefulWarehouse(fail_on_insert=5)
    with pytest.raises(ConnectionError):
        seed.seed(warehouse, world)
    warehouse.fail_on_insert = None
    report = seed.seed(warehouse, world)
    assert report.tables == len(RAW_TABLES) and warehouse.marker


def test_a_second_seed_of_a_seeded_warehouse_ends_with_the_same_objects(world: World, offline: None) -> None:
    warehouse = StatefulWarehouse()
    first = seed.seed(warehouse, world)
    objects = {database: dict(found) for database, found in warehouse.objects.items()}
    second = seed.seed(warehouse, world)
    assert (first.tables, first.rows) == (second.tables, second.rows)
    assert warehouse.objects == objects and warehouse.marker
    assert set(objects["raw"]) == set(RAW_TABLES)


def test_drop_removes_marts_views_before_the_raw_tables_they_read() -> None:
    warehouse = StatefulWarehouse()
    warehouse.objects["raw"] = {"stripe___invoices": "MergeTree", "ga4___core": "MergeTree"}
    warehouse.objects["marts"] = {"stripe_revenue": "View", "ga4_core": "View"}
    assert seed.drop(warehouse) == 4
    drops = [line for line in warehouse.log if line.startswith("DROP")]
    views = [i for i, line in enumerate(drops) if line.startswith("DROP VIEW IF EXISTS marts.")]
    tables = [i for i, line in enumerate(drops) if "raw." in line]
    assert views and tables and max(views) < min(tables)
    assert warehouse.objects == {"raw": {}, "marts": {}}
