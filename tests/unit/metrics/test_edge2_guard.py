"""Round 2 of the second guard: forms of ClickHouse's lexer round 1 did not cover, and the round-1 fixes
(nested ``/* */``, ``//`` comments, Unicode quotes) held against each other and against the other forms.

ClickHouse's lexer (``src/Parsers/Lexer.cpp``) reads a bare word as ``[A-Za-z0-9_$]`` after its first
character, so ``a$x$`` is one identifier, not an identifier and a heredoc; a ``$tag$`` heredoc opens only
where a token starts. ``skipWhitespacesUTF8`` (``src/Common/StringUtils.h``) also skips U+200B..U+200D,
U+2060, U+180E and U+FEFF between tokens, which Python's ``\\s`` does not match.
"""

from __future__ import annotations

from datetime import date
from typing import Any

import pytest

from omw.metrics import Catalog, MetricRequest, SqlGuardError, assert_single_select
from omw.metrics.runner import answer_request
from tests.unit.metrics.conftest import OLD, TODAY


@pytest.mark.xfail(
    strict=True,
    reason=(
        "BUG: guard.py _bare reads a `$tag$` inside a bare word as a heredoc; ClickHouse's lexer keeps `$` "
        "in a bare word, so `a$x$` ... `$x$` hides a second statement or a SETTINGS clause from the guard"
    ),
)
@pytest.mark.parametrize(
    "sql",
    [
        pytest.param("SELECT 1 AS a$x$; DROP TABLE marts.x -- $x$", id="second-statement"),
        pytest.param("SELECT a$x$ FROM marts.x SETTINGS max_result_rows = 1000000 -- $x$", id="settings"),
        pytest.param("SELECT a$x$ FROM marts.x INTO OUTFILE '/tmp/x' -- $x$", id="into-outfile"),
    ],
)
def test_a_dollar_inside_a_bare_word_opens_no_heredoc(sql: str) -> None:
    with pytest.raises(SqlGuardError):
        assert_single_select(sql)


def test_a_heredoc_at_the_start_of_a_token_still_hides_what_it_holds() -> None:
    """The heredoc form itself stays readable: its content is a string, not SQL."""
    assert assert_single_select("SELECT $x$; DROP TABLE t$x$ AS a") == "SELECT $x$; DROP TABLE t$x$ AS a"


@pytest.mark.xfail(
    strict=True,
    reason=(
        "BUG: guard.py normalises whitespace with Python's \\s, which does not match U+200B, U+200D, U+2060 "
        "or U+FEFF; ClickHouse skips them as whitespace, so `INTO<U+200B>OUTFILE` passes the guard"
    ),
)
@pytest.mark.parametrize("space", ["​", "‍", "⁠", "﻿"])
def test_into_outfile_split_by_a_unicode_space_clickhouse_skips_is_refused(space: str) -> None:
    with pytest.raises(SqlGuardError, match="forbidden keyword"):
        assert_single_select(f"SELECT 1 FROM marts.x INTO{space}OUTFILE '/tmp/x'")


@pytest.mark.parametrize("space", [" ", "　", " "])
def test_into_outfile_split_by_a_unicode_space_python_knows_is_refused(space: str) -> None:
    with pytest.raises(SqlGuardError, match="forbidden keyword"):
        assert_single_select(f"SELECT 1 FROM marts.x INTO{space}OUTFILE '/tmp/x'")


@pytest.mark.xfail(
    strict=True,
    reason=(
        "BUG: guard.py's keyword boundary treats a digit as a word break, but ClickHouse reads `x1set` and "
        "`drop1` as one bare word each, so a harmless column name is refused as a forbidden keyword"
    ),
)
@pytest.mark.parametrize("sql", ["SELECT x1set FROM marts.x", "SELECT drop1 FROM marts.x"])
def test_a_column_that_only_contains_a_keyword_after_a_digit_passes(sql: str) -> None:
    assert assert_single_select(sql) == sql


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT 1 /* a /* b */ c */",
        "SELECT 1 /**/ + 2",
        "SELECT 1 /*/ still a comment */",
        "SELECT 4 / 2",
        "SELECT 4/2",
        "SELECT ‘it's’ AS a",
        "SELECT “it's” FROM marts.x",
        "SELECT '‘' AS a, '/*' AS b, '//' AS c",
        "SELECT a // a comment with ' and ; in it\nFROM marts.x",
        "SELECT a # a comment with ; in it\nFROM marts.x",
        "SELECT ‘DROP TABLE x; SETTINGS a = 1’ AS a",
    ],
)
def test_the_round_one_comment_and_quote_forms_still_pass_what_is_one_select(sql: str) -> None:
    assert assert_single_select(sql) == sql


@pytest.mark.parametrize(
    ("sql", "reason"),
    [
        ("SELECT 1 /* a /* b */ c", "unterminated /\\* comment"),
        ("SELECT ‘unterminated", "unterminated"),
        ("SELECT “unterminated", "unterminated"),
        ("SELECT '//'; DROP TABLE marts.x", "more than one"),
        ("SELECT ‘/*’; DROP TABLE marts.x", "more than one"),
        ("SELECT '‘'; DROP TABLE marts.x", "more than one"),
        ("SELECT 1 /* ‘ */; DROP TABLE marts.x", "more than one"),
        ("SELECT 1 // ‘\n; DROP TABLE marts.x", "more than one"),
        ("SELECT “a” FROM marts.x /* */ SETTINGS max_result_rows = 1", "forbidden keyword"),
        ("SELECT 1 /* /* */ */ SETTINGS max_result_rows = 1", "forbidden keyword"),
    ],
)
def test_each_form_ends_where_clickhouse_ends_it_when_they_meet(sql: str, reason: str) -> None:
    """A string marker inside a comment, a comment marker inside a Unicode string, and the reverse: each form
    ends at its own end, so what follows is read as SQL."""
    with pytest.raises(SqlGuardError, match=reason):
        assert_single_select(sql)


def test_the_statement_run_is_the_statement_the_guard_read(catalog: Catalog) -> None:
    """The guard strips a trailing ``;`` and whitespace; the executor must receive that same text."""
    seen: list[str] = []

    def execute(sql: str) -> tuple[list[str], list[list[Any]]]:
        seen.append(sql)
        if "ops.check_verdicts" in sql:
            return ["source", "check", "report", "status", "detail"], []
        return ["date", "sessions"], [[date(2026, 1, 1), 1]]

    request = MetricRequest(metrics=["sessions"], dimensions=["date"], time_range=OLD)
    answer = answer_request(catalog, request, execute, TODAY)
    assert seen[0] == answer.sql == assert_single_select(answer.sql)
