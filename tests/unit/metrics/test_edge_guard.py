"""Edge cases of the second guard: it must read a statement the way ClickHouse's lexer does.

The guard's docstring promises that a string, a quoted identifier, a heredoc and a comment each end only where
ClickHouse ends them. ClickHouse's lexer (``src/Parsers/Lexer.cpp``) also has nested ``/* */`` comments,
``//`` line comments and Unicode-quoted strings (‘...’) and identifiers (“...”). A guard that reads any of
these differently can be made to see one statement where ClickHouse runs two, or to miss a forbidden clause.
"""

from __future__ import annotations

import pytest

from omw.metrics import SqlGuardError, assert_single_select

_LEXER = "guard.py _bare reads it differently from ClickHouse's lexer"


@pytest.mark.parametrize(
    "sql",
    [
        pytest.param(
            # ClickHouse: the comment nests and ends at the second */; `; DROP ...` is a second statement.
            # The guard: the comment ends at the first */, and the quote opens a string that hides the rest.
            "SELECT 1 /* /* */ ' */; DROP TABLE marts.x -- '",
            marks=pytest.mark.xfail(strict=True, reason=f"BUG: nested /* */ comments: {_LEXER}"),
            id="nested-comment-hides-second-statement",
        ),
        pytest.param(
            "SELECT 1 /* /* */ ' */ SETTINGS max_result_rows = 100000 -- '",
            marks=pytest.mark.xfail(strict=True, reason=f"BUG: nested /* */ comments: {_LEXER}"),
            id="nested-comment-hides-settings",
        ),
        pytest.param(
            # ClickHouse: `//` starts a line comment, so the quote is inside it.
            "SELECT 1 // '\n; DROP TABLE marts.x // '",
            marks=pytest.mark.xfail(strict=True, reason=f"BUG: // line comments: {_LEXER}"),
            id="slash-slash-comment",
        ),
        pytest.param(
            # ClickHouse: ‘'’ is a whole string literal; the ASCII quote inside it opens nothing.
            "SELECT ‘'’; DROP TABLE marts.x; SELECT ‘'’",
            marks=pytest.mark.xfail(strict=True, reason=f"BUG: Unicode quoted strings: {_LEXER}"),
            id="unicode-single-quotes",
        ),
        pytest.param(
            # ClickHouse: “'” is a whole quoted identifier.
            "SELECT “'”; DROP TABLE marts.x; SELECT “'”",
            marks=pytest.mark.xfail(strict=True, reason=f"BUG: Unicode quoted identifiers: {_LEXER}"),
            id="unicode-double-quotes",
        ),
    ],
)
def test_clickhouse_comment_and_quote_forms_cannot_hide_a_statement(sql: str) -> None:
    with pytest.raises(SqlGuardError, match="more than one|forbidden keyword|unterminated"):
        assert_single_select(sql)


@pytest.mark.parametrize(
    "sql",
    [
        "   SELECT 1   ",
        "SELECT 1;;",
        "\n\tWITH x AS (SELECT 1) SELECT * FROM x;\n",
        "SELECT 'a;b' AS c",
        'SELECT "set" FROM marts.x',
        "SELECT asset_group_id, created_at, offset_x FROM marts.x",
    ],
)
def test_harmless_shapes_still_pass(sql: str) -> None:
    stripped = assert_single_select(sql)
    assert stripped == stripped.strip() and not stripped.endswith(";")


@pytest.mark.parametrize(
    "sql",
    [
        "   ",
        ";",
        ";;;",
        "/* only a comment */",
        "-- only a comment",
        "(SELECT 1); DROP TABLE marts.x",
        "SELECT 1 ; ; SELECT 2",
        "SELECT 1 /* unterminated",
        "SELECT 'unterminated",
        "SELECT `unterminated",
        "SELECT 1 FROM t INTO   OUTFILE '/tmp/x'",
        "SELECT 1 FROM t INTO/**/OUTFILE '/tmp/x'",
        "SELECT 1 FROM t INTO\nOUTFILE '/tmp/x'",
        "select 1 Settings max_rows_to_read = 1",
    ],
)
def test_odd_or_empty_input_is_refused(sql: str) -> None:
    with pytest.raises(SqlGuardError):
        assert_single_select(sql)
