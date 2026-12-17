"""``sql/*.sql``, round 2: the migration path against a fresh install, the campaign-key table against the code
and CLI that write it, the bootstrap placeholders against the script that fills them, and the statement
splitter on text an editor may have saved differently."""

from __future__ import annotations

import re
from pathlib import Path

import pytest

from omw.metrics.campaign_keys import CAMPAIGN_KEYS, CAMPAIGN_TABLES, COLUMNS, METRIC_LAYER_SQL
from omw.metrics.setup import METRIC_LAYER_SQL as SETUP_SQL
from omw.pipelines.marts import statements

REPO = Path(__file__).resolve().parents[3]
SQL = REPO / "sql"
ALL_FILES = sorted(SQL.glob("*.sql"))
BOOTSTRAP_SCRIPT = REPO / "deploy/clickhouse/initdb/00_omw_bootstrap.sh"
CREATE_TABLE = re.compile(r"^CREATE TABLE IF NOT EXISTS (\w+\.\w+)\s*\(")
ADD_COLUMN = re.compile(
    r"^ALTER TABLE (\w+\.\w+) ADD COLUMN IF NOT EXISTS (\w+) (.*?)(?: AFTER (\w+))?$", re.DOTALL
)


def _flat(text: str) -> str:
    return " ".join(text.split())


def _columns(stmt: str) -> dict[str, str]:
    """Column name -> its whole definition (type, default, comment), from a CREATE TABLE statement."""
    start = stmt.index("(")
    depth, quoted, i, items, current = 0, False, start, [], start + 1
    while i < len(stmt):
        ch = stmt[i]
        if quoted:
            if ch == "\\":
                i += 2
                continue
            quoted = ch != "'"
        elif ch == "'":
            quoted = True
        elif ch == "(":
            depth += 1
        elif ch == ")":
            depth -= 1
            if depth == 0:
                items.append(stmt[current:i])
                break
        elif ch == "," and depth == 1:
            items.append(stmt[current:i])
            current = i + 1
        i += 1
    found = {}
    for item in items:
        name, _, definition = item.strip().partition(" ")
        found[name] = _flat(definition)
    return found


def _tables() -> dict[str, str]:
    return {
        match.group(1): stmt
        for path in ALL_FILES
        for stmt in statements(path.read_text())
        if (match := CREATE_TABLE.match(stmt))
    }


def _migrations() -> list[tuple[str, str, str, str, str | None]]:
    found = []
    for path in ALL_FILES:
        for stmt in statements(path.read_text()):
            match = ADD_COLUMN.match(_flat(stmt))
            if match:
                found.append((path.name, *match.groups()))
    return found


# --- a migrated table equals a fresh one --------------------------------------------------------------------


def test_there_is_at_least_one_migration_to_check() -> None:
    assert _migrations()


@pytest.mark.parametrize(
    ("file", "table", "column", "definition", "after"), _migrations(), ids=lambda v: str(v)[:40]
)
def test_an_added_column_is_defined_exactly_as_a_fresh_create_defines_it(
    file: str, table: str, column: str, definition: str, after: str | None
) -> None:
    """An install that predates the column gets it from the ``ALTER``; a fresh one from the ``CREATE``. Both
    must end with the same type, default and comment (the agent reads the comment), in the same place."""
    created = _tables()
    assert table in created, f"{file}: {table} is altered but never created"
    columns = _columns(created[table])
    assert column in columns, f"{file}: the CREATE of {table} has no {column}"
    assert columns[column] == _flat(definition)
    if after is not None:
        names = list(columns)
        assert names.index(column) == names.index(after) + 1


# --- marts.campaign_keys against the code and the CLI -------------------------------------------------------


def _campaign_keys() -> dict[str, str]:
    return _columns(_tables()[CAMPAIGN_KEYS])


def test_the_campaign_key_writers_name_only_columns_the_table_has() -> None:
    assert set(COLUMNS) == set(_campaign_keys())


def test_the_source_comment_names_exactly_the_sources_set_accepts() -> None:
    """The agent reads the comment as the closed list; ``omw campaign-keys set`` takes exactly the
    ``CAMPAIGN_TABLES`` sources since the round-1 fix. The two lists must not drift apart."""
    comment = re.search(r"COMMENT '([^']*)'", _campaign_keys()["source"])
    assert comment
    named = set(re.findall(r"\b[a-z0-9_]+\b", comment.group(1))) & {
        "meta_ads", "google_ads", "linkedin_ads", "ga4", "stripe", "twenty", "search_console",
    }  # fmt: skip
    assert named == {table.source for table in CAMPAIGN_TABLES}


def test_the_origin_comment_names_the_two_origins_the_code_writes() -> None:
    origin = _campaign_keys()["origin"]
    assert "DEFAULT 'manual'" in origin
    comment = origin.split("COMMENT", 1)[1]
    assert "manual" in comment and "derived" in comment


def test_the_table_keeps_the_latest_row_per_source_and_native_id() -> None:
    """``list``, ``manual_keys`` and the compiler read ``FINAL``: that is only 'latest row per campaign'
    with a ``ReplacingMergeTree`` versioned by ``updated_at`` and keyed by exactly (source, native_id)."""
    stmt = _flat(_tables()[CAMPAIGN_KEYS])
    assert re.search(r"ENGINE = ReplacingMergeTree\(updated_at\) ORDER BY \(source, native_id\)", stmt), stmt


def test_setup_and_the_sync_apply_the_same_file() -> None:
    assert METRIC_LAYER_SQL == SETUP_SQL
    assert METRIC_LAYER_SQL.parent == SQL


# --- bootstrap placeholders ---------------------------------------------------------------------------------


def test_every_placeholder_is_a_whole_string_literal_the_script_fills() -> None:
    """The script escapes each password for a string literal; that is only safe when the placeholder is the
    whole literal (``'__OMW_X__'``), never part of a longer literal or bare SQL, and every placeholder in the
    files has a substitution in the script."""
    script = BOOTSTRAP_SCRIPT.read_text()
    seen = set()
    for path in sorted(SQL.glob("00_*.sql")):
        text = path.read_text()
        for match in re.finditer(r"__OMW_\w+?__", text):
            before, after = text[match.start() - 1], text[match.end()]
            assert (before, after) == ("'", "'"), f"{path.name}: {match.group(0)} is not a whole literal"
            seen.add(match.group(0))
    assert seen == {"__OMW_PIPELINE_PASSWORD__", "__OMW_AGENT_PASSWORD__"}
    for placeholder in seen:
        assert re.search(rf"sql//{placeholder}/", script), placeholder
    assert not re.findall(r"__OMW_\w+__", "\n".join(p.read_text() for p in SQL.glob("[1-9]*.sql")))


# --- the splitter on differently saved text -----------------------------------------------------------------


@pytest.mark.parametrize("path", ALL_FILES, ids=lambda p: p.name)
def test_a_file_saved_with_crlf_line_ends_splits_into_the_same_statements(path: Path) -> None:
    text = path.read_text()
    assert statements(text.replace("\n", "\r\n")) == statements(text)


@pytest.mark.parametrize("path", ALL_FILES, ids=lambda p: p.name)
def test_trailing_blank_lines_and_spaces_after_a_semicolon_change_nothing(path: Path) -> None:
    text = path.read_text()
    padded = re.sub(r";[ \t]*$", ";   \t", text, flags=re.MULTILINE) + "\n\n   \n"
    assert statements(padded) == statements(text)


def test_statements_of_a_concatenation_are_the_concatenated_statements() -> None:
    """``omw eval seed`` and the checks apply files one after another; a file whose last statement lacks a
    final newline must still not merge with the next file's first statement when read on its own."""
    for first, second in zip(ALL_FILES, ALL_FILES[1:], strict=False):
        a, b = first.read_text(), second.read_text()
        assert statements(a + b) == statements(a) + statements(b), (first.name, second.name)
