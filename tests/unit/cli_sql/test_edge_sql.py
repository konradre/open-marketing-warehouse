"""Text-level edge checks of ``sql/*.sql``: every file is safe to apply again, applies in file order, and the
agent's boundary (DESIGN.md §1, §7) is drawn only by the bootstrap files.

The bootstrap (``00_*``) goes through ``clickhouse-client --multiquery``; every later file goes through
``omw.pipelines.marts.statements`` (the pipelines, ``omw check``, ``omw eval seed`` in file order), so the
splitter must cut each file into whole statements.
"""

from __future__ import annotations

import re
from pathlib import Path

import pytest

from omw.checks.freshness import DEFAULT_BUDGET_HOURS, INTRADAY_CHECK
from omw.checks.runner import OPS_SQL
from omw.pipelines.marts import statements
from omw.scheduler.jobs import SOURCES

REPO = Path(__file__).resolve().parents[3]
SQL = REPO / "sql"
ALL_FILES = sorted(SQL.glob("*.sql"))
BOOTSTRAP = sorted(SQL.glob("00_*.sql"))
LATER = sorted(SQL.glob("[1-9]*.sql"))

# Every statement form that is a no-op (or a same-result replace) when it runs a second time.
IDEMPOTENT = re.compile(
    r"^(CREATE DATABASE IF NOT EXISTS"
    r"|CREATE USER IF NOT EXISTS"
    r"|ALTER USER \w+ IDENTIFIED WITH"
    r"|CREATE SETTINGS PROFILE OR REPLACE"
    r"|CREATE QUOTA OR REPLACE"
    r"|GRANT \w[\w ,]* ON \S+ TO \w+$"
    r"|CREATE OR REPLACE VIEW"
    r"|CREATE TABLE IF NOT EXISTS"
    r"|ALTER TABLE \S+ ADD COLUMN IF NOT EXISTS)\b"
)
ACCESS_CONTROL = re.compile(
    r"\b(GRANT|REVOKE|CREATE USER|ALTER USER|DROP USER|SETTINGS PROFILE|CREATE QUOTA|ALTER QUOTA|CREATE ROLE"
    r"|SET ROLE|SET DEFAULT ROLE|ROW POLICY)\b",
    re.IGNORECASE,
)
CREATED = re.compile(r"^CREATE (?:OR REPLACE VIEW|TABLE IF NOT EXISTS) (\w+)\.(\w+)")
REFERENCED = re.compile(r"\b(?:FROM|JOIN)\s+(marts|ops)\.(\w+)")


def _statements(path: Path) -> list[str]:
    return statements(path.read_text())


def _all_statements(files: list[Path]) -> list[tuple[str, str]]:
    return [(path.name, stmt) for path in files for stmt in _statements(path)]


def _column_block(stmt: str) -> str:
    """The text between the parenthesis that opens the column list and the one that closes it, skipping
    quoted comments (which hold parentheses and commas of their own)."""
    start = stmt.index("(")
    depth, quoted, i = 0, False, start
    while i < len(stmt):
        ch = stmt[i]
        if quoted:
            if ch == "\\":
                i += 2
                continue
            if ch == "'":
                quoted = False
        elif ch == "'":
            quoted = True
        elif ch == "(":
            depth += 1
        elif ch == ")":
            depth -= 1
            if depth == 0:
                return stmt[start + 1 : i]
        i += 1
    raise AssertionError(f"unbalanced column list: {stmt[:80]}")


def _top_level_items(block: str) -> list[str]:
    items, depth, quoted, current, i = [], 0, False, [], 0
    while i < len(block):
        ch = block[i]
        if quoted:
            if ch == "\\":
                current.append(block[i : i + 2])
                i += 2
                continue
            if ch == "'":
                quoted = False
        elif ch == "'":
            quoted = True
        elif ch == "(":
            depth += 1
        elif ch == ")":
            depth -= 1
        elif ch == "," and depth == 0:
            items.append("".join(current).strip())
            current = []
            i += 1
            continue
        current.append(ch)
        i += 1
    if "".join(current).strip():
        items.append("".join(current).strip())
    return items


def _column_comment(stmt: str, column: str) -> str:
    for item in _top_level_items(_column_block(stmt)):
        if item.split()[0] == column:
            found = re.search(r"COMMENT '((?:[^'\\]|\\.)*)'", item)
            assert found, item
            return found.group(1)
    raise AssertionError(f"no column {column}")


def _created(name: str) -> str:
    for _file, stmt in _all_statements(ALL_FILES):
        match = CREATED.match(stmt)
        if match and f"{match.group(1)}.{match.group(2)}" == name:
            return stmt
    raise AssertionError(f"{name} is not created by any sql/ file")


# --- splitting ------------------------------------------------------------------------------------------


@pytest.mark.parametrize("path", LATER, ids=lambda p: p.name)
def test_every_later_file_splits_into_whole_statements(path: Path) -> None:
    """A ``;`` at the end of a comment line, or a statement whose ``;`` is followed by a comment, would cut
    a statement in two (or glue two together) in ``statements``; each piece must be one whole statement."""
    stmts = _statements(path)
    assert stmts, path.name
    for stmt in stmts:
        assert re.match(r"^(CREATE|ALTER)\b", stmt), (path.name, stmt[:80])
        assert stmt.count("(") == stmt.count(")"), (path.name, stmt[:80])
        assert not re.search(r";\s*\S", stmt), (path.name, "two statements glued together")


@pytest.mark.parametrize("path", ALL_FILES, ids=lambda p: p.name)
def test_no_statement_end_is_followed_by_text_on_its_line(path: Path) -> None:
    for number, line in enumerate(path.read_text().splitlines(), 1):
        if line.lstrip().startswith("--"):
            continue
        assert not re.search(r";\s*\S", line), f"{path.name}:{number}: {line}"


# --- idempotence ----------------------------------------------------------------------------------------


@pytest.mark.parametrize("path", ALL_FILES, ids=lambda p: p.name)
def test_every_statement_is_safe_to_run_again(path: Path) -> None:
    """``make bootstrap`` re-applies ``00_*`` to a live server, and every pipeline re-applies its own file
    after each load: no statement may fail, duplicate rows or drop data on a second run."""
    for stmt in _statements(path):
        head = " ".join(stmt.split())
        assert IDEMPOTENT.match(head), (path.name, head[:100])


@pytest.mark.parametrize("path", ALL_FILES, ids=lambda p: p.name)
def test_no_statement_drops_truncates_inserts_or_mutates(path: Path) -> None:
    """The clickhouse-agent-query-safety skill: replace whole slices, never mutate; and a file applied after
    every load must never remove data."""
    for stmt in _statements(path):
        code = re.sub(r"'(?:[^'\\]|\\.)*'", "''", stmt)  # ignore words inside COMMENT strings
        assert not re.search(r"\b(DROP|TRUNCATE|INSERT|DELETE|OPTIMIZE|RENAME|EXCHANGE|DETACH)\b", code), (
            path.name,
            stmt[:80],
        )
        assert not re.search(r"\bALTER TABLE \S+ (UPDATE|DELETE)\b", code), (path.name, stmt[:80])


# --- ordering -------------------------------------------------------------------------------------------


def test_every_view_reads_only_objects_created_before_it_in_file_order() -> None:
    """``omw eval seed`` applies every ``sql/[1-9]*.sql`` in sorted order; a view over a marts or ops object
    that a later file creates fails on a fresh warehouse."""
    created: set[str] = set()
    for name, stmt in _all_statements(LATER):
        match = CREATED.match(stmt)
        assert match or stmt.startswith("ALTER TABLE"), (name, stmt[:80])
        for database, table in REFERENCED.findall(stmt):
            assert f"{database}.{table}" in created, f"{name}: reads {database}.{table} before it exists"
        if match:
            created.add(f"{match.group(1)}.{match.group(2)}")


def test_users_and_databases_exist_before_the_bootstrap_files_that_name_them() -> None:
    """The profile, quota and grants name ``agent``/``pipeline`` and the three databases; the files run in
    sorted order, so each must be created by an earlier file."""
    users: set[str] = set()
    databases: set[str] = set()
    for path in BOOTSTRAP:
        text = "\n".join(_statements(path))
        for user in re.findall(r"\bTO (\w+);?$", text, re.MULTILINE):
            assert user in users, f"{path.name}: {user} is not created yet"
        for database in re.findall(r"\bON (raw|marts|ops)\.", text):
            assert database in databases, f"{path.name}: {database} is not created yet"
        users |= set(re.findall(r"CREATE USER IF NOT EXISTS (\w+)", text))
        databases |= set(re.findall(r"CREATE DATABASE IF NOT EXISTS (\w+)", text))
    assert users == {"pipeline", "agent"} and databases == {"raw", "marts", "ops"}


# --- the agent's boundary -------------------------------------------------------------------------------


@pytest.mark.parametrize("path", LATER, ids=lambda p: p.name)
def test_only_the_bootstrap_files_touch_users_grants_profiles_or_quotas(path: Path) -> None:
    """Later files run as the pipeline user on every load; the boundary lives in ``00_*`` alone."""
    for stmt in _statements(path):
        code = re.sub(r"'(?:[^'\\]|\\.)*'", "''", stmt)
        assert not ACCESS_CONTROL.search(code), (path.name, stmt[:80])


def test_grants_are_object_grants_without_grant_option_roles_or_revokes() -> None:
    """A role granted to the agent, ``WITH GRANT OPTION`` or ``ALL`` to the agent would widen its rights past
    the three objects the existing grant test lists."""
    stmts = [" ".join(s.split()) for path in BOOTSTRAP for s in _statements(path)]
    grants = [s for s in stmts if s.startswith("GRANT")]
    assert grants
    for grant in grants:
        assert re.fullmatch(r"GRANT (ALL|SELECT) ON [\w.*]+ TO (pipeline|agent)", grant), grant
        assert "GRANT OPTION" not in grant and "ADMIN OPTION" not in grant
    assert not [s for s in grants if s.endswith("TO agent") and not s.startswith("GRANT SELECT ")]
    assert not [s for s in stmts if s.startswith("REVOKE")]


def test_no_agent_setting_is_left_changeable() -> None:
    """Every line of the profile's SETTINGS list ends in CONST; a bare value, a MIN/MAX range, WRITABLE or
    CHANGEABLE_IN_READONLY would let a session move it."""
    sql = "\n".join(_statements(SQL / "00_03_profile_agent.sql"))
    body = sql.split("agent_profile SETTINGS", 1)[1].rsplit("TO agent", 1)[0]
    lines = [line.strip() for line in body.splitlines() if line.strip()]
    assert lines
    for line in lines:
        assert re.fullmatch(r"\w+ = \S+ CONST,?", line), line
    assert not re.search(r"\b(MIN|MAX|WRITABLE|CHANGEABLE_IN_READONLY|INHERIT|PROFILE)\b", body)


def test_the_quota_applies_to_the_agent_alone_and_bounds_both_resources() -> None:
    sql = " ".join("\n".join(_statements(SQL / "00_04_quota_agent.sql")).split())
    assert sql.endswith("TO agent")
    assert "TO ALL" not in sql and "TO pipeline" not in sql
    assert re.search(r"MAX queries = [1-9]\d*, read_bytes = [1-9]\d*", sql)


@pytest.mark.parametrize("path", LATER, ids=lambda p: p.name)
def test_every_view_runs_as_its_definer_so_raw_stays_invisible(path: Path) -> None:
    """The agent has no grant on raw (or on the ops tables): a marts view over raw, or an ops verdict view
    over ``ops.check_results``, only works for it as ``SQL SECURITY DEFINER``."""
    for stmt in _statements(path):
        if stmt.startswith("CREATE OR REPLACE VIEW"):
            assert ") DEFINER = CURRENT_USER SQL SECURITY DEFINER AS" in stmt, (path.name, stmt[:80])
            assert "SQL SECURITY INVOKER" not in stmt and "SQL SECURITY NONE" not in stmt


@pytest.mark.parametrize("path", LATER, ids=lambda p: p.name)
def test_later_files_create_objects_in_marts_or_ops_only(path: Path) -> None:
    """``raw`` is dlt's (the agent cannot see it, the seed and backup treat it as source data); objects in
    the default database would be outside every grant."""
    for stmt in _statements(path):
        if stmt.startswith("CREATE"):
            match = CREATED.match(stmt)
            assert match, (path.name, stmt[:80])
            assert match.group(1) in {"marts", "ops"}, (path.name, match.group(0))


def test_the_ops_objects_granted_to_the_agent_are_views_the_checks_create() -> None:
    """``00_05_grants.sql`` grants the agent two ops objects; both must exist after ``omw check`` applies its
    ops file, and both must be views (a table grant would expose raw check rows, not verdicts)."""
    grants = (SQL / "00_05_grants.sql").read_text()
    granted = set(re.findall(r"^GRANT SELECT ON (ops\.\w+) TO agent;", grants, re.MULTILINE))
    assert granted == {"ops.freshness", "ops.check_verdicts"}
    ops_created = {f"{m.group(1)}.{m.group(2)}": s for s in _statements(OPS_SQL) if (m := CREATED.match(s))}
    for name in granted:
        assert name in ops_created, name
        assert ops_created[name].startswith("CREATE OR REPLACE VIEW"), name


@pytest.mark.xfail(
    strict=True, reason="BUG: the ops database COMMENT says the agent reads ops.freshness only"
)
def test_the_ops_database_comment_names_every_ops_object_the_agent_reads() -> None:
    """The agent lists databases with their comments. ``ops`` says which of its objects the agent may read,
    so it must name every one the grants give it."""
    sql = (SQL / "00_01_databases.sql").read_text()
    comment = re.search(r"CREATE DATABASE IF NOT EXISTS ops COMMENT '([^']*)'", sql)
    assert comment
    grants = (SQL / "00_05_grants.sql").read_text()
    for name in re.findall(r"^GRANT SELECT ON ops\.(\w+) TO agent;", grants, re.MULTILINE):
        assert name in comment.group(1), name


# --- what the agent reads in the schema -----------------------------------------------------------------


def _agent_readable() -> list[tuple[str, str]]:
    found = []
    for _name, stmt in _all_statements(LATER):
        match = CREATED.match(stmt)
        if match and (
            match.group(1) == "marts" or match.group(0).endswith(("ops.freshness", "check_verdicts"))
        ):
            found.append((f"{match.group(1)}.{match.group(2)}", stmt))
    return found


@pytest.mark.parametrize(("name", "stmt"), _agent_readable(), ids=[n for n, _ in _agent_readable()])
def test_every_column_the_agent_can_read_carries_a_comment(name: str, stmt: str) -> None:
    """DESIGN.md §4: every marts column carries a COMMENT; the agent reads them. Same for the ops views it
    is granted."""
    items = _top_level_items(_column_block(stmt))
    assert items, name
    for item in items:
        assert re.search(r"\bCOMMENT '(?:[^'\\]|\\.)+'", item), f"{name}: {item.split()[0]} has no comment"
        assert "Nullable(" not in item, f"{name}: {item.split()[0]} is Nullable"


@pytest.mark.parametrize("path", LATER, ids=lambda p: p.name)
def test_every_table_has_an_order_by_and_every_ops_table_a_retention(path: Path) -> None:
    for stmt in _statements(path):
        if stmt.startswith("CREATE TABLE"):
            assert re.search(r"\bORDER BY\b", stmt), (path.name, stmt[:80])
            if stmt.startswith("CREATE TABLE IF NOT EXISTS ops."):
                assert re.search(r"\bTTL \w+ \+ INTERVAL \d+ DAY\b", stmt), (path.name, stmt[:80])


@pytest.mark.xfail(
    strict=True,
    reason="BUG: ops.check_verdicts / ops.freshness comments omit intraday_freshness and linkedin_ads/twenty",
)
def test_agent_readable_ops_comments_list_every_check_and_source_they_hold() -> None:
    """The agent reads column comments as the closed list of values. ``check`` in ``ops.check_verdicts`` also
    holds ``intraday_freshness`` (T16), and ``ops.freshness`` holds a row for every source with a budget."""
    checks = _column_comment(_created("ops.check_verdicts"), "check")
    for check in ("overcount", "freshness", "rowcount", "expiry", INTRADAY_CHECK):
        assert check in checks, check
    sources = _column_comment(_created("ops.freshness"), "source")
    for source in sorted(set(DEFAULT_BUDGET_HOURS) | set(SOURCES)):
        assert source in sources, source
