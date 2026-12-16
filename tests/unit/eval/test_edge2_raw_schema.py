"""Round 2 of the ``raw`` column lists: the module's promise that the ``marts`` views in ``sql/`` apply to the
seed unchanged, checked against the SQL files themselves, and the column splitter on nested types the
current lists do not use yet."""

from __future__ import annotations

import re
from pathlib import Path

import pytest

from omw.eval import raw_schema
from omw.eval.raw_schema import RAW_TABLES, columns

SQL_DIR = Path(__file__).resolve().parents[3] / "sql"
RAW_NAME = re.compile(r"\braw\.`?(\w+___\w+)`?")
KEYWORDS = {
    "and", "or", "not", "null", "case", "when", "then", "else", "end", "in", "is", "if", "true", "false",
    "interval", "day", "distinct", "where", "like", "between", "over", "partition", "by", "order", "desc",
    "asc", "nulls", "first", "last", "date", "utc",
}  # fmt: skip
# A view that reads one raw table and nothing else: ``... ) DEFINER ... AS SELECT <list> FROM raw.<t> [...];``
SIMPLE_VIEW = re.compile(
    r"\)\s*DEFINER[^;]*?\bAS\s+SELECT\s+(?P<select>.*?)\s+FROM\s+raw\.(?P<table>\w+)(?P<rest>[^;]*);", re.S
)


def _sql_files() -> list[Path]:
    return sorted(SQL_DIR.glob("*.sql"))


def _without_comments(path: Path) -> str:
    return re.sub(r"--[^\n]*", "", path.read_text())


def test_every_raw_table_a_view_reads_is_one_the_seed_creates() -> None:
    named = {name for path in _sql_files() for name in RAW_NAME.findall(_without_comments(path))}
    assert named, "no raw table found in sql/: the pattern no longer matches the files"
    assert sorted(named - RAW_TABLES.keys()) == []


def _simple_views() -> list[tuple[str, str, str]]:
    found: list[tuple[str, str, str]] = []
    for path in _sql_files():
        for match in SIMPLE_VIEW.finditer(_without_comments(path)):
            select, rest = match["select"], match["rest"]
            if re.search(r"\b(SELECT|JOIN)\b", f"{select} {rest}", re.I):
                continue  # a subquery or a join: more than one table in scope
            found.append((path.name, match["table"], f"{select} {rest}"))
    return found


SIMPLE = _simple_views()


def test_the_simple_view_check_covers_most_sources() -> None:
    sources = {raw_schema.source_of(table) for _, table, _ in SIMPLE}
    assert len(SIMPLE) >= 15 and len(sources) >= 5, (len(SIMPLE), sources)


@pytest.mark.parametrize(("file", "table", "body"), SIMPLE, ids=[f"{f}:{t}" for f, t, _ in SIMPLE])
def test_a_view_over_one_raw_table_reads_only_columns_the_seed_creates(
    file: str, table: str, body: str
) -> None:
    have = dict(columns(table))
    text = re.sub(r"'[^']*'", "''", body)  # literals are not columns
    text = re.sub(r"\bAS\s+\w+", "", text, flags=re.I)  # nor output or table aliases
    # Bare identifiers: not a function name, not a qualifier, not a member after a dot.
    names = set(re.findall(r"(?<![\w.])([a-z_][a-z0-9_]*)\b(?!\s*[(.])", text))
    qualified = set(re.findall(r"\b\w+\.([a-z_][a-z0-9_]*)\b", text))
    missing = {n for n in names | qualified if n not in have and n.lower() not in KEYWORDS}
    assert not missing, f"{file}: raw.{table} has no column {sorted(missing)}"


@pytest.mark.xfail(
    strict=True,
    reason="BUG: _TOP_LEVEL_COMMA only looks ahead to the next parenthesis, so a comma inside a type whose "
    "next parenthesis opens another level (Map(String, Array(String)), Tuple(a Int64, b Nullable(String))) "
    "splits one column into two: a nested column added to RAW_TABLES would seed a broken table",
)
def test_a_comma_inside_a_doubly_nested_type_does_not_split_the_column(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setitem(
        RAW_TABLES,
        "x___nested",
        "tags Map(String, Array(String)), pair Tuple(a Int64, b Nullable(String)), n Int64",
    )
    assert columns("x___nested") == [
        ("tags", "Map(String, Array(String))"),
        ("pair", "Tuple(a Int64, b Nullable(String))"),
        ("n", "Int64"),
    ]


def test_columns_returns_a_fresh_list_each_time() -> None:
    first = columns("ga4___core")
    first.append(("injected", "String"))
    assert ("injected", "String") not in columns("ga4___core")
