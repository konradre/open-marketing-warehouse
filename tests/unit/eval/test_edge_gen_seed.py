"""Edge cases of the loader: a re-run on its own seed replaces rather than appends, ``force`` overrides the
guard, views are dropped as views, every column type gets a default of its own kind, timestamps go in as UTC
instants, and the sync log says what the checks need to see."""

from __future__ import annotations

from datetime import UTC, date, datetime, timedelta, timezone
from typing import Any

import pytest

from omw.checks.runner import CheckRun
from omw.eval import seed
from omw.eval.raw_schema import RAW_TABLES, columns
from omw.eval.world import END, NOW, World


class Result:
    def __init__(self, rows: list[tuple[Any, ...]]) -> None:
        self.result_rows = rows


class FakeWarehouse:
    """Answers the loader's catalogue queries from a fixed listing and records every command and insert."""

    def __init__(
        self, raw: list[tuple[str, str]], marts: list[tuple[str, str]] | None = None, marker: bool = False
    ) -> None:
        self.listing = {"raw": raw, "marts": marts or []}
        self.marker = marker
        self.check_results = True
        self.log: list[str] = []
        self.inserts: list[tuple[str, list[list[Any]], list[str]]] = []

    def query(self, sql: str) -> Result:
        if sql.startswith("EXISTS TABLE"):
            if "check_results" in sql:
                return Result([(1 if self.check_results else 0,)])
            return Result([(1 if self.marker else 0,)])
        for database, rows in self.listing.items():
            if f"database = '{database}'" in sql:
                return Result(rows)
        return Result([])

    def command(self, sql: str) -> None:
        self.log.append(sql)

    def insert(self, table: str, data: list[list[Any]], column_names: list[str]) -> None:
        self.log.append(f"INSERT {table}")
        self.inserts.append((table, data, column_names))


@pytest.fixture
def no_checks(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(seed, "run_checks", lambda client, now, today: CheckRun([]))


def _first(log: list[str], prefix: str) -> int:
    return next(i for i, line in enumerate(log) if line.startswith(prefix))


def test_reseeding_its_own_warehouse_drops_every_source_object_before_creating_any(
    world: World, no_checks: None
) -> None:
    warehouse = FakeWarehouse([("stripe___invoices", "MergeTree")], [("stripe_revenue", "View")], marker=True)
    report = seed.seed(warehouse, world)
    assert report.tables == len(RAW_TABLES)
    drops = [i for i, line in enumerate(warehouse.log) if line.startswith("DROP")]
    assert drops and max(drops) < _first(warehouse.log, "CREATE TABLE raw.")
    assert "DROP VIEW IF EXISTS marts.`stripe_revenue`" in warehouse.log


def test_force_replaces_foreign_source_data_the_guard_would_refuse(world: World, no_checks: None) -> None:
    warehouse = FakeWarehouse([("meta_ads___insights_campaigns", "MergeTree")])
    with pytest.raises(seed.SeedRefusedError):
        seed.seed(warehouse, world)
    seed.seed(warehouse, world, force=True)
    assert "DROP TABLE IF EXISTS raw.`meta_ads___insights_campaigns`" in warehouse.log


def test_an_empty_warehouse_is_seeded_without_force(world: World, no_checks: None) -> None:
    warehouse = FakeWarehouse([])
    report = seed.seed(warehouse, world)
    marker = next(data for table, data, _ in warehouse.inserts if table == seed.MARKER)
    assert marker == [[world.seed, seed.TODAY, report.tables, report.rows]]
    assert report.rows == sum(len(rows) for rows in world.raw.values()) + len(seed.SOURCES)


def test_a_rerun_of_the_load_inserts_the_same_rows_not_more(world: World) -> None:
    first, second = FakeWarehouse([]), FakeWarehouse([])
    assert seed.load_raw(first, world) == seed.load_raw(second, world)
    assert first.inserts == second.inserts
    assert sum(len(data) for _, data, _ in first.inserts) == seed.load_raw(FakeWarehouse([]), world)[1]


def test_drop_leaves_check_results_alone_when_the_table_does_not_exist() -> None:
    warehouse = FakeWarehouse([], [("ga4_core", "View"), ("ga4_cache", "MergeTree")])
    warehouse.check_results = False
    assert seed.drop(warehouse) == 2
    assert "DROP VIEW IF EXISTS marts.`ga4_core`" in warehouse.log
    assert "DROP TABLE IF EXISTS marts.`ga4_cache`" in warehouse.log
    assert not any("check_results" in line for line in warehouse.log)


def test_objects_of_other_owners_are_not_counted_as_source_data(world: World) -> None:
    warehouse = FakeWarehouse([("metaads_probe", "MergeTree"), ("stripeless", "MergeTree")])
    assert seed._existing(warehouse, "raw") == {}
    assert seed.drop(warehouse) == 0


@pytest.mark.parametrize("table", RAW_TABLES)
def test_every_column_type_of_every_raw_table_gets_a_default_of_its_own_kind(table: str) -> None:
    for name, kind in columns(table):
        value = seed._default(kind)
        if kind.startswith("Nullable"):
            assert value is None, (table, name)
        elif kind.startswith("DateTime"):
            assert value == datetime(1970, 1, 1), (table, name)
        elif kind == "Date":
            assert value == date(1970, 1, 1), (table, name)
        elif kind == "Bool":
            assert value is False, (table, name)
        elif kind.startswith(("Int", "UInt", "Float", "Decimal")):
            assert value == 0 and not isinstance(value, bool), (table, name)
        else:
            assert value == "" and "String" in kind, (table, name, kind)


@pytest.mark.parametrize(
    "kind", ["LowCardinality(String)", "UInt8", "Float32", "Nullable(Int64)", "DateTime"]
)
def test_the_default_follows_the_type_family_not_one_spelling(kind: str) -> None:
    expected = {"LowCardinality(String)": "", "UInt8": 0, "Float32": 0, "Nullable(Int64)": None}
    assert seed._default(kind) == expected.get(kind, datetime(1970, 1, 1))


def test_utc_marks_a_naive_time_as_utc_and_leaves_everything_else_alone() -> None:
    naive = datetime(2026, 9, 30, 23, 30)
    assert seed._utc(naive) == datetime(2026, 9, 30, 23, 30, tzinfo=UTC)
    perth = datetime(2026, 10, 1, 7, 30, tzinfo=timezone(timedelta(hours=8)))
    assert seed._utc(perth) is perth
    assert seed._utc(date(2026, 9, 30)) == date(2026, 9, 30) and seed._utc("x") == "x"
    assert seed._utc(None) is None


def test_every_source_gets_one_completed_daily_run_ending_on_the_last_day(world: World) -> None:
    warehouse = FakeWarehouse([])
    seed.load_raw(warehouse, world)
    logged = {
        table: (data, names) for table, data, names in warehouse.inserts if table.endswith("sync_windows`")
    }
    assert len(logged) == len(seed.SOURCES)
    for table, (data, names) in logged.items():
        (row,) = data
        record = dict(zip(names, row, strict=True))
        assert record["mode"] == "daily" and record["loaded_at"] <= NOW.replace(tzinfo=UTC), table
        if "window_end" in record:  # not every source's log has the window columns
            assert record["window_end"] == END and (record["window_end"] - record["window_start"]).days == 9
    assert "window_end" in logged["raw.`ga4___sync_windows`"][1]


def test_only_the_stale_source_is_past_a_day_old_at_now() -> None:
    ages = {
        source: (NOW - seed._sync_windows(f"{source}___sync_windows")[0]["loaded_at"]).total_seconds() / 3600
        for source in seed.SOURCES
    }
    assert {source for source, hours in ages.items() if hours > 24} == {seed.STALE_SOURCE}
    assert all(hours > 0 for hours in ages.values())


def test_hand_set_campaign_keys_are_written_after_the_derived_sync_with_the_manual_origin(
    world: World,
) -> None:
    warehouse = FakeWarehouse([])
    seed.write_campaign_keys(warehouse, world)
    manual = [(t, data, names) for t, data, names in warehouse.inserts if t == seed.CAMPAIGN_KEYS]
    assert manual
    _, data, names = manual[-1]
    rows = [dict(zip(names, row, strict=True)) for row in data]
    assert {row["origin"] for row in rows} == {"manual"}
    assert [(row["source"], row["native_id"]) for row in rows] == [
        (row["source"], row["native_id"]) for row in world.manual_keys
    ]
    assert all(row["updated_at"] == NOW.replace(tzinfo=UTC) for row in rows)


def test_no_manual_insert_happens_when_the_world_has_no_hand_set_keys() -> None:
    warehouse = FakeWarehouse([])
    seed.write_campaign_keys(warehouse, World(seed=1))
    assert [table for table, data, _ in warehouse.inserts if data and table == seed.CAMPAIGN_KEYS] == []
