"""Apply a ``sql/*.sql`` file of ``marts`` view definitions through a dlt pipeline's SQL client.

Views over ``raw`` can only be created once dlt has made the tables, so each pipeline applies its own
``sql/<NN>_<source>_marts.sql`` after a successful load. Statements are separated by ``;`` at line end and
must be idempotent (``CREATE OR REPLACE VIEW``).
"""

from __future__ import annotations

import logging
from collections.abc import Callable
from pathlib import Path

import dlt

log = logging.getLogger(__name__)

SQL_DIR = Path(__file__).resolve().parents[2] / "sql"
_QUOTES = "'\"`"


def _split_comment(line: str, quote: str) -> tuple[str, str, str]:
    """``line`` as (code, comment, the quote still open at its end). A ``--`` inside a string literal or a
    quoted identifier starts no comment; ``quote`` is the one left open by the line before."""
    i = 0
    while i < len(line):
        char = line[i]
        if quote:
            if char == "\\":
                i += 1
            elif char == quote:
                quote = ""
        elif char in _QUOTES:
            quote = char
        elif line.startswith("--", i):
            return line[:i], line[i:], quote
        i += 1
    return line, "", quote


def statements(sql_text: str) -> list[str]:
    """Statements of a file. A statement ends at a ``;`` that closes a line (a ``;`` inside a comment or a
    string does not end it); comment-only lines are dropped, empty statements skipped."""
    found: list[str] = []
    current: list[str] = []
    quote = ""
    for line in sql_text.splitlines():
        code, comment, opened = _split_comment(line, quote)
        if not quote and comment and not code.strip():
            continue  # a comment line
        if not opened and code.rstrip().endswith(";"):
            current.append(code.rstrip()[:-1])
            statement = "\n".join(current).strip()
            if statement:
                found.append(statement)
            current = []
        else:
            current.append(line)
        quote = opened
    statement = "\n".join(current).strip()
    if statement:
        found.append(statement)
    return found


def apply_marts(pipeline: dlt.Pipeline, sql_file: Path, render: Callable[[str], str] | None = None) -> int:
    """Run every statement of ``sql_file`` as the pipeline's warehouse user. Returns the count.

    ``render`` rewrites the file's text first, for the few views that carry deployment configuration
    (the Twenty closed-won stages). The file as committed is always valid SQL with the defaults.
    """
    text = sql_file.read_text()
    stmts = statements(render(text) if render else text)
    with pipeline.sql_client() as client:
        for statement in stmts:
            client.execute_sql(statement)
    log.info("applied %s statements from %s", len(stmts), sql_file.name)
    return len(stmts)


def raw_table_exists(pipeline: dlt.Pipeline, table: str) -> bool:
    """Whether ``table`` (without the dataset prefix) exists in the pipeline's raw dataset."""
    with pipeline.sql_client() as client:
        rows = client.execute_sql(
            "SELECT count() FROM system.tables WHERE database = currentDatabase() AND name = %s",
            f"{pipeline.dataset_name}___{table}",
        )
    return bool(rows and rows[0][0])
