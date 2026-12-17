"""Edge cases of ``omw.backup.core``: names and instants, the counts behind a manifest, every branch of the
restore drill, the order a forced restore replaces things in, pruning and the listing.

A fake stack stands in for ClickHouse: live and scratch objects with an engine and a row count each, a
manifest inside the backup, and a record of every statement in the order it was sent.
"""

from __future__ import annotations

import re
from datetime import UTC, datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import pytest

from omw import backup
from omw.backup.core import SCRATCH_PREFIX, brief, checked
from tests.unit.checks.conftest import FakeWarehouse, Result

NAME = "omw-20261118T060000Z.zip"
Objects = dict[tuple[str, str], tuple[str, int]]
"""(database, table) -> (engine, rows)."""


class Stack(FakeWarehouse):
    """Live objects, the objects a RESTORE into scratch databases brings back, and the manifest inside the
    backup. ``final_rows`` answers a ``count() ... FINAL`` where it differs from the plain count."""

    def __init__(
        self,
        live: Objects | None = None,
        scratch: Objects | None = None,
        manifest: list[list[Any]] | None = None,
        newest: str | None = NAME,
    ) -> None:
        super().__init__()
        self.live: Objects = dict(live or {})
        self.scratch: Objects = dict(scratch if scratch is not None else self.live)
        self.manifest = manifest
        self.newest = newest
        self.final_rows: dict[tuple[str, str], int] = {}
        self.events: list[str] = []
        self.fail_on: dict[str, Exception] = {}
        self.backup_result: list[list[Any]] = [["0d5a1f3e", "BACKUP_CREATED"]]
        self.size_error: Exception | None = None

    def _fail(self, sql: str) -> None:
        for prefix, exc in self.fail_on.items():
            if sql.startswith(prefix):
                raise exc

    def command(self, sql: str) -> None:
        self.events.append(sql)
        self.commands.append(sql)
        self._fail(sql)

    def insert(self, table: str, data: list[list[Any]], column_names: list[str]) -> None:
        self.events.append(f"INSERT {table}")
        super().insert(table, data, column_names)

    def _lookup(self, database: str, table: str) -> tuple[str, int] | None:
        if database.startswith(SCRATCH_PREFIX):
            return self.scratch.get((database.removeprefix(SCRATCH_PREFIX), table))
        return self.live.get((database, table))

    def query(self, sql: str) -> Result:
        self.events.append(sql)
        self.queries.append(sql)
        self._fail(sql)
        if "FROM system.tables WHERE database IN" in sql:
            if SCRATCH_PREFIX in sql:
                return Result(
                    [[f"{SCRATCH_PREFIX}{d}", t, e] for (d, t), (e, _) in sorted(self.scratch.items())]
                )
            return Result([[d, t, e] for (d, t), (e, _) in sorted(self.live.items())])
        found = re.search(r"WHERE database = '(.*)' AND name = '(.*)'$", sql)
        if sql.startswith("SELECT engine FROM system.tables") and found:
            db, table = (v.replace("\\'", "'").replace("\\\\", "\\") for v in found.groups())
            hit = self._lookup(db, table)
            return Result([[hit[0]]] if hit else [])
        counted = re.fullmatch(r"SELECT count\(\) FROM `(.*?)`\.`(.*)`( FINAL)?", sql)
        if counted:
            db, table = counted.group(1), counted.group(2).replace("``", "`")
            hit = self._lookup(db, table)
            assert hit is not None, sql
            key = (db.removeprefix(SCRATCH_PREFIX), table)
            final = counted.group(3) and key in self.final_rows
            return Result([[self.final_rows[key] if final else hit[1]]])
        if sql.startswith("BACKUP"):
            return Result(self.backup_result)
        if "FROM system.backups" in sql:
            if self.size_error is not None:
                raise self.size_error
            return Result([[4096]])
        if "WHERE event = 'created'" in sql:
            return Result([[self.newest or "", 1 if self.newest else 0]])
        if sql.startswith("RESTORE"):
            return Result([["r1", "RESTORED"]])
        if f"FROM {SCRATCH_PREFIX}ops.backup_manifest" in sql:
            return Result(self.manifest or [])
        raise AssertionError(f"no canned answer for: {sql}")

    def logged(self) -> list[list[Any]]:
        return [row for table, rows, _ in self.inserted if table == "ops.backup_log" for row in rows]


LIVE: Objects = {
    ("marts", "ga4_core"): ("View", 0),
    ("ops", "backup_log"): ("MergeTree", 4),
    ("ops", "backup_manifest"): ("MergeTree", 9),
    ("ops", "check_results"): ("MergeTree", 12),
    ("raw", "ga4___core"): ("MergeTree", 60),
}
MANIFEST: list[list[Any]] = [
    ["marts", "ga4_core", "view", 0],
    ["ops", "backup_log", "table", 4],
    ["ops", "backup_manifest", "table", 5],
    ["ops", "check_results", "table", 12],
    ["raw", "ga4___core", "table", 60],
]


# --- names and instants -----------------------------------------------------------------------------------


def test_a_backup_name_is_the_utc_instant_whatever_zone_or_naivety_the_clock_has() -> None:
    perth = datetime(2026, 11, 18, 14, 0, 5, tzinfo=timezone(timedelta(hours=8)))
    assert backup.new_name(perth) == "omw-20261118T060005Z.zip"
    assert backup.new_name(datetime(2026, 11, 18, 6, 0, 5)) == "omw-20261118T060005Z.zip"  # naive = UTC
    late = datetime(2026, 12, 31, 20, 0, tzinfo=timezone(timedelta(hours=-5)))
    assert backup.new_name(late) == "omw-20270101T010000Z.zip"  # the UTC day, not the local one


def test_a_backup_name_is_bounded_ascii_and_one_line() -> None:
    longest = "a" * 121 + ".zip"
    assert checked(longest) == longest
    for bad in ("a" * 122 + ".zip", f"{NAME}\n", "bäckup.zip", "backup.ZIP", "-x.zip", "x.zip.tmp"):
        with pytest.raises(backup.BackupError, match="is not a backup name"):
            checked(bad)


def test_brief_finds_the_server_message_anywhere_and_keeps_to_its_limit() -> None:
    wrapped = RuntimeError(
        'HTTPDriver for http://ch:8123 received ClickHouse error code 76\n {"exception": '
        '"Code: 76. DB::ErrnoException: Cannot open file /backups/x.zip", "x": 1}'
    )
    assert brief(wrapped) == "RuntimeError: Code: 76. DB::ErrnoException: Cannot open file /backups/x.zip"
    assert brief(ValueError("\n\n  first real line\nsecond")) == "ValueError: first real line"
    assert len(brief(RuntimeError("x" * 1000))) == 400
    assert brief(RuntimeError("x" * 1000), limit=20) == "RuntimeError: xxxxxx"


# --- create ------------------------------------------------------------------------------------------------


def test_a_merging_table_is_counted_final_in_the_manifest() -> None:
    stack = Stack({("marts", "campaign_keys"): ("ReplacingMergeTree(updated_at)", 26)})
    stack.final_rows[("marts", "campaign_keys")] = 13
    made = backup.create(stack, "keys.zip")
    assert made.rows == 13
    assert "SELECT count() FROM `marts`.`campaign_keys` FINAL" in stack.queries
    manifest = next(rows for table, rows, _ in stack.inserted if table == "ops.backup_manifest")
    assert manifest[0][2:] == ["marts", "campaign_keys", "table", 13]


def test_the_manifest_is_taken_at_an_aware_utc_instant() -> None:
    stack = Stack({("raw", "t"): ("MergeTree", 1)})
    perth = datetime(2026, 11, 18, 14, 0, tzinfo=timezone(timedelta(hours=8)))
    backup.create(stack, now=perth)
    manifest = next(rows for table, rows, _ in stack.inserted if table == "ops.backup_manifest")
    assert manifest[0][:2] == ["omw-20261118T060000Z.zip", datetime(2026, 11, 18, 6, 0, tzinfo=UTC)]


def test_an_odd_table_name_is_quoted_in_the_count_not_injected() -> None:
    stack = Stack({("raw", "it's`odd"): ("MergeTree", 3)})
    assert backup.create(stack, "odd.zip").rows == 3
    assert "SELECT engine FROM system.tables WHERE database = 'raw' AND name = 'it\\'s`odd'" in stack.queries
    assert "SELECT count() FROM `raw`.`it's``odd`" in stack.queries


def test_an_unreadable_size_or_an_empty_answer_still_makes_a_backup_of_zero_bytes() -> None:
    stack = Stack({("raw", "t"): ("MergeTree", 2)})
    stack.size_error = RuntimeError("Code: 497. DB::Exception: pipeline: Not enough privileges")
    assert backup.create(stack, "a.zip") == backup.Backup("a.zip", 1, 2, 0)
    assert stack.logged()[-1][1:6] == ["a.zip", "created", 1, 2, 0]
    quiet = Stack({("raw", "t"): ("MergeTree", 2)})
    quiet.backup_result = []
    assert backup.create(quiet, "b.zip").bytes == 0
    assert not any("system.backups" in sql for sql in quiet.queries)


def test_a_refused_name_sends_nothing_at_all() -> None:
    stack = Stack(LIVE)
    with pytest.raises(backup.BackupError):
        backup.create(stack, "x'); DROP DATABASE raw; --.zip")
    assert stack.events == []


# --- verify: the restore drill ------------------------------------------------------------------------------


def _drops(stack: Stack) -> list[int]:
    return [
        i for i, sql in enumerate(stack.events) if sql.startswith(f"DROP DATABASE IF EXISTS {SCRATCH_PREFIX}")
    ]


def test_a_matching_drill_restores_into_scratch_and_drops_it_before_and_after() -> None:
    stack = Stack(LIVE, manifest=MANIFEST)
    drill = backup.verify(stack)
    assert drill.ok and drill.name == NAME
    assert drill.tables == 5  # the view counts as present
    assert drill.rows == 4 + 9 + 12 + 60  # what was restored, the manifest's own table included
    restore = next(i for i, sql in enumerate(stack.events) if sql.startswith("RESTORE"))
    assert stack.events[restore] == (
        "RESTORE DATABASE raw AS omw_drill_raw, DATABASE marts AS omw_drill_marts, "
        "DATABASE ops AS omw_drill_ops FROM Disk('backups', 'omw-20261118T060000Z.zip')"
    )
    drops = _drops(stack)
    assert len(drops) == 6 and drops[2] < restore < drops[3]
    assert not any(
        "`marts`.`ga4_core`" in sql or "omw_drill_marts`.`ga4_core" in sql for sql in stack.queries
    )
    assert not any(sql.startswith("DROP") and "omw_drill_" not in sql for sql in stack.commands)
    assert stack.logged()[-1][1:7] == [NAME, "verified", 5, 85, 0, ""]


@pytest.mark.parametrize(("restored", "ok"), [(59, False), (61, False), (60, True)])
def test_a_raw_table_must_restore_to_exactly_its_manifest_count(restored: int, ok: bool) -> None:
    scratch = {**LIVE, ("raw", "ga4___core"): ("MergeTree", restored)}
    drill = backup.verify(Stack(LIVE, scratch, MANIFEST), NAME)
    assert drill.ok is ok
    if not ok:
        assert drill.problems == [f"raw.ga4___core: {restored} rows restored, the manifest says 60"]


@pytest.mark.parametrize(("restored", "ok"), [(11, False), (12, True), (15, True)])
def test_an_ops_log_may_hold_more_than_its_manifest_but_never_less(restored: int, ok: bool) -> None:
    scratch = {**LIVE, ("ops", "check_results"): ("MergeTree", restored)}
    drill = backup.verify(Stack(LIVE, scratch, MANIFEST), NAME)
    assert drill.ok is ok


def test_the_manifest_table_itself_is_not_compared() -> None:
    scratch = {**LIVE, ("ops", "backup_manifest"): ("MergeTree", 0)}
    assert backup.verify(Stack(LIVE, scratch, MANIFEST), NAME).ok


def test_a_merging_table_is_compared_final_in_the_drill_too() -> None:
    live: Objects = {("marts", "campaign_keys"): ("ReplacingMergeTree", 26)}
    stack = Stack(live, manifest=[["marts", "campaign_keys", "table", 13]])
    stack.final_rows[("marts", "campaign_keys")] = 13
    assert backup.verify(stack, NAME).ok
    assert "SELECT count() FROM `omw_drill_marts`.`campaign_keys` FINAL" in stack.queries


def test_an_object_in_the_manifest_but_not_in_the_backup_is_a_problem() -> None:
    scratch = {key: value for key, value in LIVE.items() if key != ("marts", "ga4_core")}
    drill = backup.verify(Stack(LIVE, scratch, MANIFEST), NAME)
    assert drill.problems == ["marts.ga4_core is in the manifest but not in the backup"]
    assert drill.tables == 4
    assert backup.verify(Stack(LIVE, {}, MANIFEST), NAME).problems[0].startswith("marts.ga4_core")


def test_a_backup_without_its_own_manifest_fails_the_drill() -> None:
    stack = Stack(LIVE, manifest=[])
    drill = backup.verify(stack, NAME)
    assert drill.problems == ["the backup holds no manifest of its own tables"]
    assert stack.logged()[-1][2] == "verify_failed"


def test_a_restore_that_fails_is_the_finding_and_the_scratch_is_still_dropped() -> None:
    stack = Stack(LIVE, manifest=MANIFEST)
    stack.fail_on["RESTORE"] = RuntimeError(
        "{\"exception\": \"Code: 598. DB::Exception: Backup Disk('backups', 'x.zip') not found\"}"
    )
    drill = backup.verify(stack, NAME)
    assert drill.problems == [
        "RuntimeError: Code: 598. DB::Exception: Backup Disk('backups', 'x.zip') not found"
    ]
    assert len(_drops(stack)) == 6
    assert stack.logged()[-1][1:3] == [NAME, "verify_failed"]
    assert "Code: 598" in stack.logged()[-1][6]


def test_scratch_databases_that_cannot_be_dropped_are_reported_too() -> None:
    stack = Stack(LIVE, manifest=MANIFEST)
    stack.fail_on["DROP DATABASE"] = RuntimeError("Code: 497. not enough privileges")
    drill = backup.verify(stack, NAME)
    assert not drill.ok
    assert drill.problems[-1].startswith("could not drop the scratch databases: Code: 497")
    assert not any(sql.startswith("RESTORE") for sql in stack.events)  # the first drop failed: no restore


def test_verify_refuses_a_bad_name_before_any_restore() -> None:
    stack = Stack(LIVE, manifest=MANIFEST)
    with pytest.raises(backup.BackupError, match="is not a backup name"):
        backup.verify(stack, "../../etc/passwd.zip")
    assert not any(sql.startswith(("RESTORE", "DROP")) for sql in stack.events)
    assert stack.logged() == []


def test_verify_without_a_name_takes_the_newest_created_backup() -> None:
    stack = Stack(LIVE, manifest=MANIFEST, newest="omw-20261120T060000Z.zip")
    assert backup.verify(stack).name == "omw-20261120T060000Z.zip"
    assert backup.latest(Stack(newest=None)) is None


# --- restore -----------------------------------------------------------------------------------------------


def test_a_forced_restore_drops_views_before_tables_then_restores_and_logs() -> None:
    stack = Stack(LIVE, manifest=MANIFEST)
    drill = backup.restore(stack, NAME, force=True)
    assert drill.ok
    drops = [sql for sql in stack.events if sql.startswith("DROP TABLE")]
    assert drops[0] == "DROP TABLE IF EXISTS `marts`.`ga4_core` SYNC"  # the view goes before its table
    assert set(drops[1:]) == {f"DROP TABLE IF EXISTS `{d}`.`{t}` SYNC" for d, t in LIVE if t != "ga4_core"}
    final_restore = [i for i, sql in enumerate(stack.events) if sql.startswith("RESTORE DATABASE raw, ")]
    assert len(final_restore) == 1
    assert stack.events[final_restore[0]] == (
        "RESTORE DATABASE raw, DATABASE marts, DATABASE ops FROM Disk('backups', 'omw-20261118T060000Z.zip')"
    )
    last_drop = max(i for i, sql in enumerate(stack.events) if sql.startswith("DROP TABLE"))
    assert last_drop < final_restore[0]
    restored = stack.logged()[-1]
    assert restored[1:5] == [NAME, "restored", 5, 85]
    assert restored[6] == "replaced 3 tables and views"  # the backup bookkeeping is not counted


def test_a_failed_drill_replaces_nothing_even_when_forced() -> None:
    scratch = {**LIVE, ("raw", "ga4___core"): ("MergeTree", 1)}
    stack = Stack(LIVE, scratch, MANIFEST)
    with pytest.raises(backup.BackupError, match="nothing was replaced: raw.ga4___core: 1 rows restored"):
        backup.restore(stack, NAME, force=True)
    assert not any(sql.startswith("DROP TABLE") for sql in stack.events)
    assert not any(sql.startswith("RESTORE DATABASE raw, ") for sql in stack.events)


# --- prune -------------------------------------------------------------------------------------------------


def _touch(directory: Path, *names: str) -> None:
    for name in names:
        (directory / name).write_bytes(b"x")


def test_prune_orders_by_timestamp_across_a_year_boundary(tmp_path: Path) -> None:
    _touch(tmp_path, "omw-20270101T060000Z.zip", "omw-20261231T060000Z.zip", "omw-20261230T235959Z.zip")
    assert backup.prune(tmp_path, 1) == ["omw-20261230T235959Z.zip", "omw-20261231T060000Z.zip"]
    assert [p.name for p in tmp_path.iterdir()] == ["omw-20270101T060000Z.zip"]


def test_named_backups_neither_count_toward_keep_nor_go(tmp_path: Path) -> None:
    named = ["before-upgrade.zip", "OMW-20261101T060000Z.zip", "omw-20261101T060000Z.ZIP", "omw-2026.zip"]
    _touch(tmp_path, "omw-20261101T060000Z.zip", "omw-20261102T060000Z.zip", *named)
    assert backup.prune(tmp_path, 1) == ["omw-20261101T060000Z.zip"]
    assert {p.name for p in tmp_path.iterdir()} == {"omw-20261102T060000Z.zip", *named}


def test_prune_with_fewer_backups_than_keep_removes_nothing(tmp_path: Path) -> None:
    _touch(tmp_path, "omw-20261101T060000Z.zip")
    stack = Stack()
    assert backup.prune(tmp_path, 7, stack) == [] and stack.inserted == []
    empty = tmp_path / "empty"
    empty.mkdir()
    assert backup.prune(empty, 3) == []
    with pytest.raises(backup.BackupError, match="keep must be at least 1, got -2"):
        backup.prune(tmp_path, -2)
    assert (tmp_path / "omw-20261101T060000Z.zip").is_file()


# --- listing -----------------------------------------------------------------------------------------------


def _listing_stack(made: list[list[Any]], events: list[list[Any]]) -> FakeWarehouse:
    stack = FakeWarehouse()
    stack.when("FROM ops.backup_manifest", made)
    stack.when("FROM ops.backup_log GROUP BY backup", events)
    return stack


TAKEN = int(datetime(2026, 11, 18, 6, 0, tzinfo=UTC).timestamp())


def test_listing_names_every_kind_of_backup_and_where_its_file_is(tmp_path: Path) -> None:
    made = [
        ["omw-a.zip", TAKEN, 5, 85],  # created, verified, file present
        ["omw-b.zip", TAKEN + 60, 5, 85],  # its BACKUP failed: no file, not listed
        ["omw-c.zip", TAKEN + 120, 5, 85],  # failed once, then made under the same name
        ["omw-d.zip", TAKEN + 180, 5, 85],  # pruned
        ["omw-e.zip", TAKEN + 240, 5, 85],  # restored from another stack: no log rows here at all
        ["omw-f.zip", TAKEN + 300, 5, 85],  # created, file gone
    ]
    events = [
        ["omw-a.zip", 4096, 0, 3, "verified", 2, 0],
        ["omw-b.zip", 0, 1, 0, "", 0, 0],
        ["omw-c.zip", 2048, 1, 1, "", 0, 0],
        ["omw-d.zip", 1024, 0, 1, "", 0, 1],
        ["omw-f.zip", 512, 0, 2, "verify_failed", 1, 0],
    ]
    _touch(tmp_path, "omw-a.zip", "omw-c.zip", "omw-e.zip")
    found = backup.listing(_listing_stack(made, events), tmp_path)
    assert [(f.name, f.file, f.verified, f.bytes) for f in found] == [
        ("omw-a.zip", "present", "verified", 4096),
        ("omw-c.zip", "present", "", 2048),
        ("omw-d.zip", "pruned", "", 1024),
        ("omw-e.zip", "present", "", 0),
        ("omw-f.zip", "missing", "verify_failed", 512),
    ]
    assert found[0].created_at == datetime(2026, 11, 18, 6, 0, tzinfo=UTC)
    assert found[0].created_at.tzinfo is UTC
    assert (found[0].tables, found[0].rows) == (5, 85)


def test_listing_without_a_visible_directory_says_unknown(tmp_path: Path) -> None:
    made = [["omw-a.zip", TAKEN, 1, 1], ["omw-d.zip", TAKEN, 1, 1]]
    events = [["omw-a.zip", 1, 0, 1, "", 0, 0], ["omw-d.zip", 1, 0, 1, "", 0, 1]]
    for directory in (None, tmp_path / "not-there"):
        found = backup.listing(_listing_stack(made, events), directory)
        assert [f.file for f in found] == ["unknown", "pruned"]
    assert backup.listing(_listing_stack([], []), tmp_path) == []
