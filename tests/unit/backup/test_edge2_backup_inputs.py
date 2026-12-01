"""Round 2 edge cases of ``omw.backup``: a prune racing another prune, counts past 2**53 and 2**64, hostile
table names, a drill with more problems than the log holds, the bookkeeping DDL against the columns the code
writes, every event the code logs against the ones the DDL documents, and the round-1 fix to the SQL
statement splitter as ``omw backup`` uses it."""

from __future__ import annotations

import os
import re
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pytest

from omw import backup
from omw.backup import core
from omw.backup.core import BACKUP_SQL, LOG_COLUMNS, MANIFEST_COLUMNS, SCRATCH_PREFIX
from omw.checks.runner import apply_ops_sql
from omw.pipelines.marts import SQL_DIR, statements
from tests.unit.backup.test_edge2_backup_roundtrip import LIVE as SQL_LIVE
from tests.unit.backup.test_edge2_backup_roundtrip import Clock, SqlStack
from tests.unit.backup.test_edge_backup_core import NAME, Stack
from tests.unit.checks.conftest import FakeWarehouse, Result

# --- prune under concurrency --------------------------------------------------------------------------------


@pytest.mark.xfail(
    strict=True,
    reason="BUG: prune unlinks without missing_ok, so a file another prune (the scheduler's, or "
    "`make backup-prune`) removed first raises FileNotFoundError, which `omw backup` does not catch",
)
def test_a_prune_racing_another_prune_finishes_without_error(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    names = [f"omw-202611{day:02d}T060000Z.zip" for day in (1, 2, 3)]
    for name in names:
        (tmp_path / name).write_bytes(b"PK")
    unlink = Path.unlink

    def raced(path: Path, missing_ok: bool = False) -> None:
        if path.name == names[0] and path.exists():
            os.remove(path)  # the other prune got there first
        unlink(path, missing_ok=missing_ok)

    monkeypatch.setattr(Path, "unlink", raced)
    backup.prune(tmp_path, 1)
    assert [path.name for path in tmp_path.iterdir()] == [names[2]]


def test_a_prune_stopped_half_way_logs_what_it_removed_and_a_rerun_finishes(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    names = [f"omw-202611{day:02d}T060000Z.zip" for day in (1, 2, 3, 4)]
    for name in names:
        (tmp_path / name).write_bytes(b"PK")
    unlink = Path.unlink

    def refuses_the_second(path: Path, missing_ok: bool = False) -> None:
        if path.name == names[1]:
            raise PermissionError(13, "Permission denied", str(path))
        unlink(path, missing_ok=missing_ok)

    warehouse = FakeWarehouse()
    monkeypatch.setattr(Path, "unlink", refuses_the_second)
    with pytest.raises(PermissionError):
        backup.prune(tmp_path, 1, warehouse)
    assert [rows[0][1:3] for _, rows, _ in warehouse.inserted] == [[names[0], "pruned"]]  # only what went
    monkeypatch.setattr(Path, "unlink", unlink)
    assert backup.prune(tmp_path, 1, warehouse) == names[1:3]  # the rerun resumes where it stopped
    assert [path.name for path in tmp_path.iterdir()] == [names[3]]
    assert backup.prune(tmp_path, 1, warehouse) == []  # and a third run is a no-op


# --- large counts -------------------------------------------------------------------------------------------

UINT64_MAX = 2**64 - 1


def test_a_drill_tells_apart_counts_a_float_could_not() -> None:
    """``rows`` is UInt64: one row short of 2**64 - 1 is a different number, though not as a float."""
    assert float(UINT64_MAX) == float(UINT64_MAX - 1)
    live = {("raw", "events"): ("MergeTree", UINT64_MAX)}
    manifest: list[list[Any]] = [["raw", "events", "table", UINT64_MAX]]
    assert backup.verify(Stack(live, manifest=manifest), NAME).ok
    short = {("raw", "events"): ("MergeTree", UINT64_MAX - 1)}
    drill = backup.verify(Stack(live, short, manifest), NAME)
    assert drill.problems == [f"raw.events: {UINT64_MAX - 1} rows restored, the manifest says {UINT64_MAX}"]


def test_a_backup_total_past_2_64_is_exact_in_the_result_and_the_log() -> None:
    live = {("raw", "a"): ("MergeTree", UINT64_MAX), ("raw", "b"): ("MergeTree", 2**53 + 1)}
    stack = Stack(live)
    made = backup.create(stack, "big.zip")
    assert made.rows == UINT64_MAX + 2**53 + 1
    assert stack.logged()[-1][4] == made.rows


# --- hostile names ------------------------------------------------------------------------------------------


class _Named(FakeWarehouse):
    """One raw table whose name is ``table``; answers its engine, its count and the BACKUP."""

    def __init__(self, table: str) -> None:
        super().__init__()
        self.table = table

    def query(self, sql: str) -> Result:
        self.queries.append(sql)
        if sql.startswith("SELECT database, name, engine FROM system.tables"):
            return Result([["raw", self.table, "MergeTree"]])
        if sql.startswith("SELECT engine FROM system.tables"):
            return Result([["MergeTree"]])
        if sql.startswith("SELECT count()"):
            return Result([[7]])
        if sql.startswith("BACKUP"):
            return Result([])
        raise AssertionError(sql)


@pytest.mark.xfail(
    strict=True,
    reason="BUG: _ident doubles backticks but not backslashes, and ClickHouse reads a backslash in a "
    "back-quoted identifier as an escape, so a table named a\\b is counted as another table",
)
def test_a_backslash_in_a_table_name_is_escaped_in_the_identifier_as_in_the_literal() -> None:
    warehouse = _Named("a\\b")
    backup.create(warehouse, "odd.zip")
    assert "SELECT engine FROM system.tables WHERE database = 'raw' AND name = 'a\\\\b'" in warehouse.queries
    assert "SELECT count() FROM `raw`.`a\\\\b`" in warehouse.queries


@pytest.mark.parametrize("table", ["semi;colon", "new\nline", "x'); DROP DATABASE raw; --", "`"])
def test_a_hostile_table_name_stays_inside_its_quotes(table: str) -> None:
    warehouse = _Named(table)
    assert backup.create(warehouse, "odd.zip").rows == 7
    [count] = [sql for sql in warehouse.queries if sql.startswith("SELECT count()")]
    quoted = count.removeprefix("SELECT count() FROM `raw`.`").removesuffix("`")
    assert quoted.replace("``", "`") == table and "`" not in quoted.replace("``", "")
    [engine] = [sql for sql in warehouse.queries if sql.startswith("SELECT engine")]
    literal = engine.removeprefix("SELECT engine FROM system.tables WHERE database = 'raw' AND name = '")
    assert re.fullmatch(r"(?:[^'\\]|\\.)*'", literal), engine  # one literal, closed by the final quote


# --- a drill with very many problems ------------------------------------------------------------------------


def test_a_drill_keeps_every_problem_but_logs_at_most_2000_characters() -> None:
    manifest: list[list[Any]] = [["raw", f"table_{i:03d}", "table", 1] for i in range(200)]
    stack = Stack({}, {}, manifest)
    drill = backup.verify(stack, NAME)
    assert len(drill.problems) == 200 and drill.tables == 0
    detail = stack.logged()[-1][6]
    assert len(detail) == 2000 and detail.startswith("raw.table_000 is in the manifest but not in the backup")
    assert "; ".join(drill.problems).startswith(detail)


# --- the bookkeeping DDL and the code that writes it --------------------------------------------------------


def _columns(statement: str) -> list[str]:
    body = statement[statement.index("(") + 1 : statement.rindex(")\nENGINE")]
    return [line.split()[0] for line in body.splitlines() if line.strip()]


def test_the_backup_ddl_splits_into_its_two_tables_with_the_columns_the_code_inserts() -> None:
    found = statements(BACKUP_SQL.read_text())
    assert [s.split("(")[0].strip() for s in found] == [
        "CREATE TABLE IF NOT EXISTS ops.backup_manifest",
        "CREATE TABLE IF NOT EXISTS ops.backup_log",
    ]
    assert _columns(found[0]) == MANIFEST_COLUMNS
    assert _columns(found[1]) == LOG_COLUMNS
    warehouse = FakeWarehouse()
    assert apply_ops_sql(warehouse, BACKUP_SQL) == 2  # type: ignore[arg-type]
    assert not any("--" in line.strip()[:2] for sql in warehouse.commands for line in sql.splitlines())


def test_every_event_the_code_logs_is_one_the_ddl_documents(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(core, "instant", Clock(datetime(2026, 11, 18, 6, 0, tzinfo=UTC)))
    comment = re.search(r"event LowCardinality\(String\) COMMENT '([^']*)'", BACKUP_SQL.read_text())
    assert comment is not None
    documented = set(re.findall(r"\b[a-z_]+\b", re.sub(r"\([^)]*\)", "", comment.group(1)))) - {"or"}
    stack = SqlStack(SQL_LIVE, tmp_path)
    old = backup.create(stack, now=datetime(2026, 11, 17, 6, 0, tzinfo=UTC))
    with pytest.raises(backup.BackupError):
        backup.create(stack, old.name)  # failed
    backup.create(stack, now=datetime(2026, 11, 18, 6, 0, tzinfo=UTC))
    backup.verify(stack)  # verified
    backup.prune(tmp_path, 1, stack)  # pruned
    backup.verify(stack, old.name)  # verify_failed
    seen = {row[2] for row in stack.logged()}
    newest = backup.latest(stack)
    assert newest is not None
    backup.restore(stack, newest, force=True)  # restored
    seen |= {row[2] for row in stack.logged()}
    assert seen == documented == {"created", "failed", "verified", "verify_failed", "restored", "pruned"}
    assert not stack.rows("backup_manifest", f"{SCRATCH_PREFIX}ops")


# --- the round-1 fix: comment lines dropped before the statements are split ---------------------------------


def test_comments_ending_in_semicolons_between_statements_add_no_statement() -> None:
    text = "-- a;\r\nSELECT 1;\r\n  -- b;\r\n-- c ;  \r\nSELECT '--x;' AS s -- d\r\nFROM t;\r\n-- end;"
    assert statements(text) == ["SELECT 1", "SELECT '--x;' AS s -- d\nFROM t"]


@pytest.mark.xfail(
    strict=True,
    reason="BUG: the round-1 fix drops only comment-only lines; a trailing comment that ends in ';' after "
    "code still ends the statement there (omw/pipelines/marts.py statements)",
)
def test_a_trailing_comment_ending_in_a_semicolon_does_not_end_the_statement() -> None:
    text = "CREATE OR REPLACE VIEW marts.a AS\nSELECT spend -- minor units; see below;\nFROM raw.a;\n"
    assert statements(text) == [
        "CREATE OR REPLACE VIEW marts.a AS\nSELECT spend -- minor units; see below;\nFROM raw.a"
    ]


@pytest.mark.parametrize("path", sorted(SQL_DIR.glob("*.sql")), ids=lambda path: path.name)
def test_every_shipped_sql_file_splits_the_same_after_a_second_pass(path: Path) -> None:
    """Splitting what the splitter produced, rejoined, gives it back: no comment line survives to end a
    statement, and no statement is empty or a comment alone."""
    found = statements(path.read_text())
    assert found, path.name
    assert statements("".join(f"{statement};\n" for statement in found)) == found
    for statement in found:
        assert not any(line.strip().startswith("--") for line in statement.splitlines()), statement[:80]
        assert not re.search(r";\s*$", statement, re.MULTILINE), statement[:80]
