"""Round 2 edge cases of ``omw.backup``: whole round trips through a stack that keeps its bookkeeping in SQL.

Round 1 answered the manifest and log queries with canned rows, so the SQL ``create``, ``verify``,
``latest`` and ``listing`` send was never evaluated. Here ``ops.backup_manifest`` and ``ops.backup_log`` live
in SQLite (with ``argMax``, ``maxIf``, ``countIf``, ``argMaxIf`` and ``toUnixTimestamp`` defined), a backup
is a snapshot written as a real file into a directory, and a ``RESTORE`` brings the snapshot back, the
bookkeeping inside it included. That lets the tests run create, drill, restore, prune and list one after
another: a retry under the same name, a second identical run, a restore that fails half way and is resumed,
a restore of an older backup, and the clock at DST, leap-day and UTC-day edges.
"""

from __future__ import annotations

import re
import sqlite3
from collections.abc import Iterator
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

import pytest

from omw import backup
from omw.backup import core
from omw.backup.core import SCRATCH_PREFIX
from omw.pipelines.instants import instant as real_instant
from tests.unit.checks.conftest import Result

Objects = dict[tuple[str, str], tuple[str, int]]
"""(database, table) -> (engine, rows) of everything that is not the backup bookkeeping."""

BOOKKEEPING = {
    "backup_manifest": "backup TEXT, taken_at INTEGER, database_name TEXT, table_name TEXT, kind TEXT, "
    "rows INTEGER",
    "backup_log": "at INTEGER, backup TEXT, event TEXT, tables INTEGER, rows INTEGER, bytes INTEGER, "
    "detail TEXT",
}
TABLE = "MergeTree"


class _ArgMax:
    def __init__(self) -> None:
        self.best: Any = None
        self.value: Any = ""

    def step(self, value: Any, key: Any, cond: Any = 1) -> None:
        if cond and (self.best is None or key > self.best):
            self.best, self.value = key, value

    def finalize(self) -> Any:
        return self.value


class _MaxIf:
    def __init__(self) -> None:
        self.value = 0

    def step(self, value: Any, cond: Any) -> None:
        if cond and value is not None and value > self.value:
            self.value = value

    def finalize(self) -> Any:
        return self.value


class _CountIf:
    def __init__(self) -> None:
        self.value = 0

    def step(self, cond: Any) -> None:
        self.value += 1 if cond else 0

    def finalize(self) -> int:
        return self.value


def _epoch(value: Any) -> Any:
    if isinstance(value, datetime):
        # clickhouse-connect reads a naive datetime as host-local time: every writer must send an instant.
        assert value.tzinfo is not None, f"a naive datetime reached the warehouse: {value!r}"
        return int(value.timestamp())
    return value


@dataclass
class Snapshot:
    objects: Objects
    bookkeeping: dict[str, list[tuple[Any, ...]] | None]


_DISK = re.compile(r"FROM Disk\('backups', '([^']*)'\)$")


class SqlStack:
    """A warehouse whose backup bookkeeping is real SQL, with a backups directory of real files."""

    def __init__(self, live: Objects, directory: Path) -> None:
        self.db = sqlite3.connect(":memory:")
        for schema in ("ops", f"{SCRATCH_PREFIX}ops"):
            self.db.execute(f"ATTACH DATABASE ':memory:' AS {schema}")
        self.db.create_function("toUnixTimestamp", 1, lambda value: value)
        self.db.create_aggregate("argMax", 2, _ArgMax)  # type: ignore[arg-type]
        self.db.create_aggregate("argMaxIf", 3, _ArgMax)  # type: ignore[arg-type]
        self.db.create_aggregate("maxIf", 2, _MaxIf)  # type: ignore[arg-type]
        self.db.create_aggregate("countIf", 1, _CountIf)  # type: ignore[arg-type]
        self.live: Objects = dict(live)
        self.scratch: Objects = {}
        self.directory = directory
        self.disk: dict[str, Snapshot] = {}
        self.events: list[str] = []
        self.fail_once: dict[str, Exception] = {}

    # --- the bookkeeping tables ---------------------------------------------------------------------------

    def _has(self, schema: str, table: str) -> bool:
        found = self.db.execute(f"SELECT count() FROM {schema}.sqlite_master WHERE name = ?", (table,))
        return bool(found.fetchone()[0])

    def _create(self, schema: str, table: str) -> None:
        self.db.execute(f"CREATE TABLE IF NOT EXISTS {schema}.{table} ({BOOKKEEPING[table]})")

    def _drop(self, schema: str, table: str) -> None:
        self.db.execute(f"DROP TABLE IF EXISTS {schema}.{table}")

    def rows(self, table: str, schema: str = "ops") -> list[tuple[Any, ...]]:
        if not self._has(schema, table):
            return []
        return self.db.execute(f"SELECT * FROM {schema}.{table}").fetchall()

    def logged(self) -> list[tuple[Any, ...]]:
        return self.rows("backup_log")

    def _objects(self, scratch: bool) -> list[list[Any]]:
        schema = f"{SCRATCH_PREFIX}ops" if scratch else "ops"
        objects = self.scratch if scratch else self.live
        prefix = SCRATCH_PREFIX if scratch else ""
        found = [[f"{prefix}{d}", t, engine] for (d, t), (engine, _) in objects.items()]
        found += [[f"{prefix}ops", t, TABLE] for t in BOOKKEEPING if self._has(schema, t)]
        return sorted(found)

    def _snapshot(self) -> Snapshot:
        return Snapshot(
            dict(self.live), {t: self.rows(t) if self._has("ops", t) else None for t in BOOKKEEPING}
        )

    def _load(self, snapshot: Snapshot, scratch: bool) -> None:
        schema = f"{SCRATCH_PREFIX}ops" if scratch else "ops"
        target = self.scratch if scratch else self.live
        for key in snapshot.objects:
            if key in target:
                raise RuntimeError(f"Code: 607. DB::Exception: Table {key[0]}.{key[1]} already exists")
        for table, rows in snapshot.bookkeeping.items():
            if rows is None:
                continue
            if self._has(schema, table):
                raise RuntimeError(f"Code: 607. DB::Exception: Table ops.{table} already exists")
            self._create(schema, table)
            marks = ", ".join("?" for _ in BOOKKEEPING[table].split(","))
            self.db.executemany(f"INSERT INTO {schema}.{table} VALUES ({marks})", rows)
        target.update(snapshot.objects)

    # --- the client -------------------------------------------------------------------------------------

    def _fail(self, sql: str) -> None:
        for prefix in list(self.fail_once):
            if sql.startswith(prefix):
                raise self.fail_once.pop(prefix)

    def command(self, sql: str) -> None:
        self.events.append(sql)
        self._fail(sql)
        created = re.match(r"CREATE TABLE IF NOT EXISTS ops\.(\w+)", sql)
        if created:
            self._create("ops", created.group(1))
            return
        scratch = re.fullmatch(rf"DROP DATABASE IF EXISTS {SCRATCH_PREFIX}(\w+) SYNC", sql)
        if scratch:
            database = scratch.group(1)
            self.scratch = {key: value for key, value in self.scratch.items() if key[0] != database}
            if database == "ops":
                for table in BOOKKEEPING:
                    self._drop(f"{SCRATCH_PREFIX}ops", table)
            return
        dropped = re.fullmatch(r"DROP TABLE IF EXISTS `(\w+)`\.`(.*)` SYNC", sql)
        if dropped:
            database, table = dropped.group(1), dropped.group(2).replace("``", "`")
            if database == "ops" and table in BOOKKEEPING:
                self._drop("ops", table)
            self.live.pop((database, table), None)
            return
        alter = re.fullmatch(r"ALTER TABLE (\S+) DELETE WHERE (.*)", sql, re.DOTALL)
        self.db.execute(f"DELETE FROM {alter.group(1)} WHERE {alter.group(2)}" if alter else sql)

    def insert(self, table: str, data: list[list[Any]], column_names: list[str]) -> None:
        self.events.append(f"INSERT {table}")
        schema, name = table.split(".")
        assert self._has(schema, name), f"Code: 60. DB::Exception: Table {table} does not exist"
        marks = ", ".join("?" for _ in column_names)
        self.db.executemany(
            f"INSERT INTO {table} ({', '.join(column_names)}) VALUES ({marks})",
            [[_epoch(value) for value in row] for row in data],
        )

    def _lookup(self, database: str, table: str) -> tuple[str, int] | None:
        scratch = database.startswith(SCRATCH_PREFIX)
        plain = database.removeprefix(SCRATCH_PREFIX)
        schema = f"{SCRATCH_PREFIX}ops" if scratch else "ops"
        if plain == "ops" and table in BOOKKEEPING:
            if not self._has(schema, table):
                return None
            return TABLE, len(self.rows(table, schema))
        return (self.scratch if scratch else self.live).get((plain, table))

    def query(self, sql: str) -> Result:
        self.events.append(sql)
        self._fail(sql)
        if "FROM system.tables WHERE database IN" in sql:
            return Result(self._objects(SCRATCH_PREFIX in sql))
        engine = re.fullmatch(
            r"SELECT engine FROM system\.tables WHERE database = '(.*)' AND name = '(.*)'", sql
        )
        if engine:
            hit = self._lookup(engine.group(1), engine.group(2).replace("\\'", "'"))
            return Result([[hit[0]]] if hit else [])
        counted = re.fullmatch(r"SELECT count\(\) FROM `(.*?)`\.`(.*)`( FINAL)?", sql)
        if counted:
            hit = self._lookup(counted.group(1), counted.group(2).replace("``", "`"))
            assert hit is not None, f"Code: 60. DB::Exception: Unknown table: {sql}"
            return Result([[hit[1]]])
        if sql.startswith("BACKUP"):
            name = re.fullmatch(r".* TO Disk\('backups', '([^']*)'\)", sql)
            assert name is not None
            if (self.directory / name.group(1)).exists():
                raise RuntimeError(
                    f"Code: 598. DB::Exception: Backup Disk('backups', '{name.group(1)}') already exists"
                )
            self.disk[name.group(1)] = self._snapshot()
            (self.directory / name.group(1)).write_bytes(b"PK")
            return Result([[f"id-{name.group(1)}", "BACKUP_CREATED"]])
        if "FROM system.backups" in sql:
            return Result([[2048]])
        if sql.startswith("RESTORE"):
            found = _DISK.search(sql)
            assert found is not None
            name = found.group(1)
            if name not in self.disk or not (self.directory / name).is_file():
                raise RuntimeError(f"Code: 598. DB::Exception: Backup Disk('backups', '{name}') not found")
            self._load(self.disk[name], scratch=" AS " in sql)
            return Result([[f"r-{name}", "RESTORED"]])
        return Result([list(row) for row in self.db.execute(sql).fetchall()])


class Clock:
    """``instant()`` with no argument: a minute later at every call, so log rows never tie on a second."""

    def __init__(self, start: datetime) -> None:
        self.now = start

    def __call__(self, now: datetime | None = None) -> datetime:
        if now is not None:
            return real_instant(now)
        self.now += timedelta(minutes=1)
        return self.now


@pytest.fixture
def clock(monkeypatch: pytest.MonkeyPatch) -> Iterator[Clock]:
    ticking = Clock(datetime(2026, 11, 18, 6, 0, tzinfo=UTC))
    monkeypatch.setattr(core, "instant", ticking)
    yield ticking


LIVE: Objects = {
    ("marts", "ga4_core"): ("View", 0),
    ("marts", "campaign_keys"): ("ReplacingMergeTree(updated_at)", 13),
    ("ops", "check_results"): (TABLE, 12),
    ("raw", "ga4___core"): (TABLE, 60),
}
OBJECTS = len(LIVE) + len(BOOKKEEPING)


@pytest.fixture
def stack(tmp_path: Path, clock: Clock) -> SqlStack:
    return SqlStack(LIVE, tmp_path)


def _manifest(stack: SqlStack, name: str) -> list[tuple[Any, ...]]:
    return [row for row in stack.rows("backup_manifest") if row[0] == name]


# --- a round trip and a second identical run ----------------------------------------------------------------


def test_create_then_drill_round_trips_through_the_manifest_inside_the_file(stack: SqlStack) -> None:
    made = backup.create(stack, now=datetime(2026, 11, 18, 6, 0, tzinfo=UTC))
    assert made == backup.Backup("omw-20261118T060000Z.zip", OBJECTS, 13 + 12 + 60, 2048)
    assert (stack.directory / made.name).is_file()
    before = dict(stack.live)
    drill = backup.verify(stack)  # the newest created backup, found through the log's SQL
    assert drill.ok, drill.problems
    assert drill.name == made.name and drill.tables == OBJECTS
    # what was restored: the data, the manifest's own rows, and the empty log of the moment it was taken
    assert drill.rows == 13 + 12 + 60 + OBJECTS + 0
    assert stack.live == before and stack.scratch == {}
    assert not stack.rows("backup_manifest", f"{SCRATCH_PREFIX}ops")  # the scratch databases are gone
    assert [row[1:5] for row in stack.logged()] == [
        (made.name, "created", OBJECTS, 85),
        (made.name, "verified", OBJECTS, drill.rows),
    ]


def test_a_second_identical_drill_finds_the_same_and_lists_the_backup_verified(stack: SqlStack) -> None:
    made = backup.create(stack)
    first, second = backup.verify(stack), backup.verify(stack)
    assert first.ok and second.ok
    assert (first.tables, first.rows) == (second.tables, second.rows)
    [listed] = backup.listing(stack, stack.directory)
    assert (listed.name, listed.tables, listed.rows, listed.bytes) == (made.name, OBJECTS, 85, 2048)
    assert (listed.verified, listed.file) == ("verified", "present")


def test_a_second_create_under_the_same_name_is_refused_and_the_file_still_drills(stack: SqlStack) -> None:
    backup.create(stack, "before-upgrade.zip")
    stack.live[("raw", "ga4___core")] = (TABLE, 75)  # a sync ran in between
    with pytest.raises(backup.BackupError, match="already exists"):
        backup.create(stack, "before-upgrade.zip")
    assert [row[2] for row in stack.logged()] == ["created", "failed"]
    drill = backup.verify(stack, "before-upgrade.zip")
    assert drill.ok, drill.problems  # the file carries the manifest of the attempt that made it


_REUSE = (
    "BUG: create writes the manifest rows before BACKUP and never removes them when BACKUP fails, so a name "
    "used by an earlier attempt carries two manifests; listing (count, sum, min) and the restore drill read "
    "both"
)


@pytest.mark.xfail(strict=True, reason=_REUSE)
def test_a_refused_second_create_leaves_the_listing_of_the_first_unchanged(stack: SqlStack) -> None:
    first = backup.create(stack, "before-upgrade.zip", now=datetime(2026, 11, 18, 6, 0, tzinfo=UTC))
    stack.live[("raw", "ga4___core")] = (TABLE, 75)
    with pytest.raises(backup.BackupError):
        backup.create(stack, "before-upgrade.zip", now=datetime(2026, 11, 19, 6, 0, tzinfo=UTC))
    [listed] = backup.listing(stack, stack.directory)
    assert (listed.tables, listed.rows) == (first.tables, first.rows)
    assert listed.created_at == datetime(2026, 11, 18, 6, 0, tzinfo=UTC)


@pytest.mark.xfail(strict=True, reason=_REUSE)
def test_a_named_retry_after_a_failed_backup_drills_against_its_own_counts(stack: SqlStack) -> None:
    """The first attempt fails for lack of space; a sync lands; the retry under the same name succeeds. The
    file holds both attempts' manifest rows, and the drill must judge it by the attempt that made it."""
    stack.fail_once["BACKUP"] = RuntimeError("Code: 243. DB::Exception: Cannot reserve 1.00 MiB")
    with pytest.raises(backup.BackupError, match="Code: 243"):
        backup.create(stack, "manual.zip", now=datetime(2026, 11, 18, 6, 0, tzinfo=UTC))
    stack.live[("raw", "ga4___core")] = (TABLE, 75)
    made = backup.create(stack, "manual.zip", now=datetime(2026, 11, 18, 7, 0, tzinfo=UTC))
    drill = backup.verify(stack, "manual.zip")
    assert drill.ok, drill.problems
    assert drill.tables == made.tables == OBJECTS
    [listed] = backup.listing(stack, stack.directory)
    assert (listed.tables, listed.rows) == (OBJECTS, made.rows)
    assert listed.created_at == datetime(2026, 11, 18, 7, 0, tzinfo=UTC)


# --- restore: a resumed restore, an older backup, the bookkeeping that comes back ---------------------------


def test_a_restore_that_fails_after_the_drops_can_be_run_again_without_force(stack: SqlStack) -> None:
    made = backup.create(stack)
    stack.live[("raw", "added_later")] = (TABLE, 5)
    stack.fail_once["RESTORE DATABASE raw, "] = RuntimeError("Code: 1000. DB::Exception: I/O error")
    with pytest.raises(Exception, match="I/O error"):
        backup.restore(stack, made.name, force=True)
    assert stack.live == {}  # everything was dropped before the final RESTORE failed
    drill = backup.restore(stack, made.name)  # an empty warehouse: no --force needed the second time
    assert drill.ok
    assert stack.live == LIVE  # what the backup held; the table added after it is gone
    # the log is the backup's own (taken before its "created" row was written) plus this restore
    assert [row[1:3] for row in stack.logged()] == [(made.name, "restored")]


@pytest.mark.xfail(
    strict=True,
    reason="BUG: restore() wraps neither the final RESTORE nor its drops: a failure after the live tables "
    "were dropped escapes as the driver's exception (a traceback from `omw backup restore`, nothing logged), "
    "although BackupError is the error for a backup that may not be restored",
)
def test_a_restore_that_fails_after_the_drops_is_a_backup_error(stack: SqlStack) -> None:
    made = backup.create(stack)
    stack.fail_once["RESTORE DATABASE raw, "] = RuntimeError("Code: 1000. DB::Exception: I/O error")
    with pytest.raises(backup.BackupError, match="I/O error"):
        backup.restore(stack, made.name, force=True)


def test_restoring_an_older_backup_brings_back_its_data_and_lists_it(stack: SqlStack, tmp_path: Path) -> None:
    older = backup.create(stack, now=datetime(2026, 11, 17, 6, 0, tzinfo=UTC))
    stack.live[("raw", "ga4___core")] = (TABLE, 75)
    stack.live[("raw", "stripe___invoices")] = (TABLE, 9)
    newer = backup.create(stack, now=datetime(2026, 11, 18, 6, 0, tzinfo=UTC))
    assert newer.tables == older.tables + 1  # the table added in between
    drill = backup.restore(stack, older.name, force=True)
    assert drill.ok and stack.live == LIVE
    names = [item.name for item in backup.listing(stack, tmp_path)]
    assert older.name in names  # the docstring's promise: the restored backup is still listed
    assert stack.logged()[-1][1:3] == (older.name, "restored")


@pytest.mark.xfail(
    strict=True,
    reason="BUG: listing reads only the restored manifest, so after restoring an older backup every newer "
    "backup drops out of `omw backup list` although its file is on disk",
)
def test_after_restoring_an_older_backup_the_newer_one_is_still_listed(stack: SqlStack) -> None:
    older = backup.create(stack, now=datetime(2026, 11, 17, 6, 0, tzinfo=UTC))
    newer = backup.create(stack, now=datetime(2026, 11, 18, 6, 0, tzinfo=UTC))
    backup.restore(stack, older.name, force=True)
    listed = {item.name: item.file for item in backup.listing(stack, stack.directory)}
    assert listed == {older.name: "present", newer.name: "present"}


@pytest.mark.xfail(
    strict=True,
    reason="BUG: latest() reads only 'created' log rows, and a backup's own 'created' row is written after "
    "the file is taken, so on a stack restored from it `omw backup verify` says there is no backup",
)
def test_on_a_new_host_the_restored_backup_is_the_one_the_drill_takes(tmp_path: Path, clock: Clock) -> None:
    old_host = SqlStack(LIVE, tmp_path)
    made = backup.create(old_host)
    new_host = SqlStack({}, tmp_path)  # the DEPLOY.md disaster path: the file copied onto an empty stack
    new_host.disk = old_host.disk
    assert backup.restore(new_host, made.name).ok
    assert backup.latest(new_host) == made.name


# --- prune and listing over time edges ----------------------------------------------------------------------

NEW_YORK = ZoneInfo("America/New_York")


def test_backups_on_the_dst_fall_back_hour_get_distinct_names_and_prune_keeps_the_later(
    stack: SqlStack,
) -> None:
    """01:30 happens twice in New York on 2026-11-01; the names are UTC, so the two never collide."""
    edt = datetime(2026, 11, 1, 1, 30, tzinfo=NEW_YORK)
    est = datetime(2026, 11, 1, 1, 30, fold=1, tzinfo=NEW_YORK)
    first, second = backup.create(stack, now=edt), backup.create(stack, now=est)
    assert (first.name, second.name) == ("omw-20261101T053000Z.zip", "omw-20261101T063000Z.zip")
    assert backup.prune(stack.directory, 1, stack) == [first.name]
    listed = backup.listing(stack, stack.directory)
    assert [(item.name, item.file) for item in listed] == [(first.name, "pruned"), (second.name, "present")]
    assert [item.created_at for item in listed] == [edt.astimezone(UTC), est.astimezone(UTC)]


@pytest.mark.parametrize(
    "moments",
    [
        # a leap day, the day after, and the turn of the month in UTC
        [
            datetime(2028, 2, 28, 6, 0, tzinfo=UTC),
            datetime(2028, 2, 29, 6, 0, tzinfo=UTC),
            datetime(2028, 3, 1, 6, 0, tzinfo=UTC),
        ],
        # Perth's 1 December is still 30 November in UTC until 08:00 local
        [
            datetime(2026, 11, 30, 23, 59, 58, tzinfo=UTC),
            datetime(2026, 12, 1, 7, 59, 59, tzinfo=ZoneInfo("Australia/Perth")),
            datetime(2026, 12, 1, 8, 0, 0, tzinfo=ZoneInfo("Australia/Perth")),
        ],
    ],
    ids=["leap-day", "utc-day-edge"],
)
def test_prune_and_listing_follow_the_instant_at_day_edges(stack: SqlStack, moments: list[datetime]) -> None:
    made = [backup.create(stack, now=moment) for moment in moments]
    assert [item.name for item in made] == sorted(item.name for item in made)
    assert len({item.name for item in made}) == 3
    removed = backup.prune(stack.directory, 2, stack)
    assert removed == [made[0].name]
    listed = backup.listing(stack, stack.directory)
    assert [item.name for item in listed] == [item.name for item in made]
    assert [item.created_at for item in listed] == [
        real_instant(moment).replace(microsecond=0) for moment in moments
    ]
    assert [item.file for item in listed] == ["pruned", "present", "present"]


def test_a_pruned_backup_fails_its_drill_and_lists_as_pruned_and_failed(stack: SqlStack) -> None:
    old = backup.create(stack, now=datetime(2026, 11, 17, 6, 0, tzinfo=UTC))
    backup.create(stack, now=datetime(2026, 11, 18, 6, 0, tzinfo=UTC))
    assert backup.prune(stack.directory, 1, stack) == [old.name]
    drill = backup.verify(stack, old.name)
    assert not drill.ok and "not found" in drill.problems[0]
    assert backup.prune(stack.directory, 1, stack) == []  # a second prune has nothing left to do
    listed = {item.name: (item.verified, item.file) for item in backup.listing(stack, stack.directory)}
    assert listed[old.name] == ("verify_failed", "pruned")


def test_a_pruned_file_copied_back_lists_as_present_and_drills_again(stack: SqlStack) -> None:
    old = backup.create(stack, now=datetime(2026, 11, 17, 6, 0, tzinfo=UTC))
    backup.create(stack, now=datetime(2026, 11, 18, 6, 0, tzinfo=UTC))
    backup.prune(stack.directory, 1, stack)
    (stack.directory / old.name).write_bytes(b"PK")  # restored from the off-host copy
    assert backup.verify(stack, old.name).ok
    listed = {item.name: (item.verified, item.file) for item in backup.listing(stack, stack.directory)}
    assert listed[old.name] == ("verified", "present")


def test_the_latest_backup_is_the_newest_created_not_the_newest_drilled(stack: SqlStack) -> None:
    first = backup.create(stack, now=datetime(2026, 11, 17, 6, 0, tzinfo=UTC))
    second = backup.create(stack, "before-upgrade.zip")
    assert backup.latest(stack) == second.name
    backup.verify(stack, first.name)  # a newer log row, but a drill, not a creation
    assert backup.latest(stack) == second.name
    stack.fail_once["BACKUP"] = RuntimeError("Code: 243. DB::Exception: Cannot reserve 1.00 MiB")
    with pytest.raises(backup.BackupError):
        backup.create(stack, "third.zip")
    assert backup.latest(stack) == second.name  # a failed backup is never the one to drill
