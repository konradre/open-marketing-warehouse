"""Round 2 edge cases of the two arms' plumbing: what round 1 left out. The failure split when the agent's
own words carry an infra marker, the metric arm's cut reason, the round-1 ``limit`` fix against hostile
text, cells nested in arrays, a second identical call through the caches, the toolbox's own ``today`` across
month, leap-day and restatement-window edges, and the ``.env`` reader against compose's syntax."""

from __future__ import annotations

import json
import uuid
from datetime import date, datetime
from decimal import Decimal
from ipaddress import IPv4Address
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

import pytest
from clickhouse_connect.driver.exceptions import DatabaseError

from omw.eval import connect
from omw.eval.report import write_json
from omw.eval.tools import (
    InfraError,
    MetricsToolbox,
    SqlToolbox,
    ToolError,
    cached,
    cached_executor,
    direct_runner,
)

VERDICT_COLUMNS = ["source", "check", "report", "status", "detail"]


class FakeResult:
    def __init__(self, columns: list[str], rows: list[tuple[Any, ...]]) -> None:
        self.column_names = columns
        self.result_rows = rows


class FakeClient:
    def __init__(self, result: FakeResult | Exception) -> None:
        self.result = result
        self.queries: list[str] = []

    def query(self, sql: str) -> FakeResult:
        self.queries.append(sql)
        if isinstance(self.result, Exception):
            raise self.result
        return self.result


class CountingExecutor:
    """The metric layer's executor: sessions for any compiled query, no check verdicts; counts each SQL."""

    def __init__(self) -> None:
        self.seen: list[str] = []
        self.rows: list[list[Any]] = [[Decimal("12.500000000")]]

    def __call__(self, sql: str) -> tuple[list[str], list[list[Any]]]:
        self.seen.append(sql)
        if "ops.check_verdicts" in sql:
            return VERDICT_COLUMNS, []
        return ["sessions"], self.rows


def _quiet(sql: str) -> tuple[list[str], list[list[Any]]]:
    if "ops.check_verdicts" in sql:
        return VERDICT_COLUMNS, []
    return ["sessions"], [[Decimal("12")]]


# --- the failure split: the agent's own words are never the plumbing ----------


@pytest.mark.xfail(
    strict=True,
    reason="BUG: INFRA_MARKERS are matched anywhere in the warehouse error, so an identifier the agent typed "
    "and ClickHouse echoes back ('unreachable') turns the agent's mistake into an InfraError: an error row "
    "left out of scoring instead of an error the agent reads (tools.py raise_for)",
)
def test_an_identifier_the_agent_typed_is_never_read_as_the_plumbing_failing() -> None:
    echoed = RuntimeError(
        "Code: 47. DB::Exception: Unknown expression identifier `unreachable` in scope "
        "SELECT unreachable FROM marts.ga4_core. (UNKNOWN_IDENTIFIER)"
    )
    box = SqlToolbox(direct_runner(FakeClient(echoed)))
    with pytest.raises(ToolError) as info:
        box.call("run_query", {"query": "SELECT unreachable FROM marts.ga4_core"})
    assert type(info.value) is ToolError


@pytest.mark.xfail(
    strict=True,
    reason="BUG: MetricsToolbox raises InfraError when a refusal's reason holds an infra marker, and the "
    "reason echoes the agent's own metric or dimension name: a metric the agent called 'unreachable' is "
    "the plumbing's failure (tools.py MetricsToolbox._dispatch)",
)
@pytest.mark.parametrize(
    "arguments",
    [
        {"metrics": ["unreachable"], "time_range": "last_7_days"},
        {"metrics": ["sessions"], "time_range": "last_7_days", "dimensions": ["QUOTA_EXCEEDED"]},
        {"metrics": ["sessions"], "time_range": "last_7_days", "filters": {"Connection refused": "x"}},
    ],
)
def test_a_metric_or_dimension_the_agent_named_is_never_read_as_the_plumbing_failing(
    arguments: dict[str, Any],
) -> None:
    box = MetricsToolbox(_quiet)
    answer = box.call("query_metrics", arguments)
    assert answer["mood"] == "refuse" and not box.calls[-1].error


@pytest.mark.xfail(
    strict=True,
    reason="BUG: the metric arm looks for an infra marker in the refusal reason, which refusal_reason has "
    "already cut to 300 characters: the round-1 fix (whole message decides) reached direct_runner and "
    "mcp_runner but not MetricsToolbox, so a long quota error reads as a refusal",
)
def test_a_long_quota_error_in_the_metric_arm_is_still_the_plumbings() -> None:
    long = "HTTPDriver for http://warehouse.example:8123 received ClickHouse error code 201\n " + "x" * 400

    def exhausted(sql: str) -> tuple[list[str], list[list[Any]]]:
        raise DatabaseError(
            f"{long} Code: 201. DB::Exception: Quota for user `agent` exceeded. (QUOTA_EXCEEDED)"
        )

    with pytest.raises(InfraError):
        MetricsToolbox(exhausted).call("query_metrics", {"metrics": ["sessions"], "time_range": "last_month"})


def test_a_short_connection_failure_in_the_metric_arm_is_the_plumbings() -> None:
    def down(sql: str) -> tuple[list[str], list[list[Any]]]:
        raise DatabaseError("HTTPConnectionPool(host='warehouse.example', port=8123): Max retries exceeded")

    box = MetricsToolbox(down)
    with pytest.raises(InfraError, match="Max retries exceeded"):
        box.call("query_metrics", {"metrics": ["sessions"], "time_range": "last_month"})
    assert "Max retries exceeded" in box.calls[-1].error and box.calls[-1].result is None


# --- the round-1 limit fix against hostile text ----------


@pytest.mark.xfail(
    strict=True,
    reason="BUG: _limit accepts any text whose digits survive lstrip('+-') and isdigit(), then int() raises "
    "ValueError on '+-5', '--3' or a superscript digit: it escapes MetricsToolbox.call unrecorded instead "
    "of the ToolError the round-1 fix promises (tools.py _limit)",
)
@pytest.mark.parametrize("limit", ["+-5", "--3", "-+1", "²"])
def test_a_limit_of_signs_or_odd_digits_is_the_agents_error(limit: str) -> None:
    box = MetricsToolbox(_quiet)
    with pytest.raises(ToolError, match="limit must be an integer"):
        box.call("query_metrics", {"metrics": ["sessions"], "time_range": "last_7_days", "limit": limit})
    assert box.calls[-1].error


@pytest.mark.parametrize(("limit", "sql_limit"), [(" 25 ", "LIMIT 25"), ("+7", "LIMIT 7"), (3.0, "LIMIT 3")])
def test_a_whole_number_limit_in_any_spelling_reaches_the_sql(limit: Any, sql_limit: str) -> None:
    answer = MetricsToolbox(_quiet).call(
        "query_metrics", {"metrics": ["sessions"], "time_range": "last_7_days", "limit": limit}
    )
    assert answer["sql"].endswith(sql_limit)


def test_the_limit_bounds_are_the_servers_and_a_full_page_says_it_was_cut() -> None:
    box = MetricsToolbox(_quiet)
    base = {"metrics": ["sessions"], "time_range": "last_7_days"}
    assert box.call("query_metrics", base | {"limit": 10_000})["sql"].endswith("LIMIT 10000")
    for limit in (0, -1, 10_001, 1e300):
        refused = box.call("query_metrics", base | {"limit": limit})
        assert refused["mood"] == "refuse" and refused["reason"].startswith("invalid request")
    cut = box.call("query_metrics", base | {"limit": 1})  # one row back at a limit of one
    assert any("cut at the limit of 1 rows" in caveat for caveat in cut["caveats"])
    assert cut["mood"] == "disclose"


# --- cells: what the run file can hold ----------


@pytest.mark.xfail(
    strict=True,
    reason="BUG: _plain converts only top-level cells, so a date or Decimal inside an Array or Tuple cell "
    "stays a Python object in the recorded call and json.dumps fails when the run is written: the whole "
    "(possibly paid) run is lost at the end (tools.py _plain, report.write_json)",
)
def test_a_date_inside_an_array_cell_is_text_and_the_run_file_can_be_written(tmp_path: Path) -> None:
    row = ([date(2026, 9, 1), date(2026, 9, 2)], (Decimal("1.50"), date(2026, 9, 3)))
    box = SqlToolbox(direct_runner(FakeClient(FakeResult(["days", "pair"], [row]))))
    result = box.call("run_query", {"query": "SELECT groupArray(date), (1.5, today()) FROM marts.ga4_core"})
    assert result["rows"] == [[["2026-09-01", "2026-09-02"], ["1.50", "2026-09-03"]]]
    write_json(tmp_path / "run.json", {"calls": [call.to_dict() for call in box.calls]})


@pytest.mark.xfail(
    strict=True,
    reason="BUG: a UUID or IPv4 cell (clickhouse-connect returns uuid.UUID and IPv4Address) is left as an "
    "object by _plain, unlike mcp-clickhouse which sends text; the recorded run cannot be written as JSON",
)
def test_uuid_and_ip_cells_are_text_like_mcp_clickhouse_sends_them() -> None:
    ident = uuid.UUID("12345678-1234-5678-1234-567812345678")
    client = FakeClient(FakeResult(["id", "ip"], [(ident, IPv4Address("192.0.2.1"))]))
    result = direct_runner(client)("SELECT generateUUIDv4(), toIPv4('192.0.2.1')")
    assert json.loads(json.dumps(result))["rows"] == [[str(ident), "192.0.2.1"]]


def test_a_local_time_on_the_dst_fold_keeps_the_offset_that_tells_its_two_instants_apart() -> None:
    london = ZoneInfo("Europe/London")
    first = datetime(2026, 10, 25, 1, 30, tzinfo=london)
    second = datetime(2026, 10, 25, 1, 30, fold=1, tzinfo=london)
    rows = direct_runner(FakeClient(FakeResult(["at", "at2"], [(first, second)])))("SELECT 1")["rows"]
    assert rows == [["2026-10-25T01:30:00+01:00", "2026-10-25T01:30:00+00:00"]]


def test_large_decimals_keep_every_digit_through_both_arms() -> None:
    huge = Decimal("99999999999999999999999999999.999999999")  # Decimal(38, 9) at its widest
    sql = direct_runner(FakeClient(FakeResult(["spend"], [(huge,)])))("SELECT 1")
    assert Decimal(sql["rows"][0][0]) == huge

    def wide(query: str) -> tuple[list[str], list[list[Any]]]:
        return (VERDICT_COLUMNS, []) if "ops.check_verdicts" in query else (["sessions"], [[huge]])

    answer = MetricsToolbox(wide).call("query_metrics", {"metrics": ["sessions"], "time_range": "last_month"})
    assert Decimal(answer["rows"][0][0]) == huge


# --- a second identical call ----------


def test_a_plumbing_failure_is_not_remembered_and_the_retry_after_it_is() -> None:
    attempts: list[str] = []

    def run(query: str) -> dict[str, Any]:
        attempts.append(query)
        if len(attempts) == 1:
            raise InfraError("Code: 201. (QUOTA_EXCEEDED)")
        return {"columns": ["n"], "rows": [[len(attempts)]]}

    box = SqlToolbox(cached(run))
    with pytest.raises(InfraError):
        box.call("run_query", {"query": "SELECT 1"})
    first = box.call("run_query", {"query": "SELECT 1"})
    again = box.call("run_query", {"query": "SELECT 1"})
    assert first == again == {"columns": ["n"], "rows": [[2]]} and attempts == ["SELECT 1", "SELECT 1"]
    assert [bool(call.error) for call in box.calls] == [True, False, False]


def test_the_schema_is_read_again_after_a_plumbing_failure() -> None:
    attempts = 0

    def run(query: str) -> dict[str, Any]:
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            raise InfraError("mcp-clickhouse unreachable at http://mcp.example:8000/mcp")
        return {"columns": [], "rows": [["marts", "t", "a", "String", "the a"]]}

    box = SqlToolbox(cached(run))
    with pytest.raises(InfraError):
        box.context()
    assert "marts.t\n  a String -- the a" in box.context() and attempts == 2


def test_a_second_identical_metric_call_reads_the_cache_and_leaves_its_rows_untouched() -> None:
    execute = CountingExecutor()
    box = MetricsToolbox(cached_executor(execute))
    arguments = {"metrics": ["sessions"], "time_range": "last_month", "compare": "month"}
    first = box.call("query_metrics", arguments)
    second = box.call("query_metrics", dict(arguments))
    assert first == second and len(execute.seen) == len(set(execute.seen)) == 2
    assert first["rows"] == [["12.500000000"]]
    assert execute.rows == [[Decimal("12.500000000")]]  # the cached cells are not rewritten as text
    json.dumps(first)  # the whole answer, comparison windows included, is plain JSON


# --- the toolbox's own today: month, leap day and restatement edges ----------


def _window(answer: dict[str, Any]) -> str:
    sql: str = answer["sql"]
    start = sql.index("date BETWEEN")
    return sql[start : sql.index("'", sql.index("AND '", start) + 5) + 1]


@pytest.mark.parametrize(
    ("today", "named", "window"),
    [
        (date(2028, 3, 1), "yesterday", "date BETWEEN '2028-02-29' AND '2028-02-29'"),
        (date(2028, 3, 1), "last_month", "date BETWEEN '2028-02-01' AND '2028-02-29'"),
        (date(2028, 3, 1), "last_7_days", "date BETWEEN '2028-02-23' AND '2028-02-29'"),
        (date(2027, 3, 1), "last_month", "date BETWEEN '2027-02-01' AND '2027-02-28'"),
        (date(2028, 1, 1), "last_month", "date BETWEEN '2027-12-01' AND '2027-12-31'"),
        (date(2028, 1, 1), "year_to_date", "date BETWEEN '2028-01-01' AND '2028-01-01'"),
        (date(2028, 1, 1), "month_to_date", "date BETWEEN '2028-01-01' AND '2028-01-01'"),
    ],
)
def test_named_ranges_resolve_on_the_toolboxs_own_today_across_month_and_year_edges(
    today: date, named: str, window: str
) -> None:
    answer = MetricsToolbox(_quiet, today=today).call(
        "query_metrics", {"metrics": ["sessions"], "time_range": named}
    )
    assert _window(answer) == window


def test_a_leap_day_compared_with_the_year_before_is_the_last_day_of_that_february() -> None:
    answer = MetricsToolbox(_quiet, today=date(2028, 3, 1)).call(
        "query_metrics",
        {
            "metrics": ["sessions"],
            "time_range": {"start": "2028-02-29", "end": "2028-02-29"},
            "compare": "year",
        },
    )
    assert answer["comparison"]["previous"] == {"start": "2027-02-28", "end": "2027-02-28", "days": 1}


def test_a_leap_day_that_does_not_exist_is_the_agents_error_to_read() -> None:
    answer = MetricsToolbox(_quiet).call(
        "query_metrics", {"metrics": ["sessions"], "time_range": {"start": "2027-02-29", "end": "2027-03-01"}}
    )
    assert answer["mood"] == "refuse" and answer["reason"].startswith("invalid request")


def test_the_restatement_caveat_starts_exactly_at_the_window_edge() -> None:
    box = MetricsToolbox(_quiet, today=date(2026, 10, 1))
    reports = box.call("list_dimensions", {})["reports"]
    days = next(r["restatement_days"] for r in reports if r["report"].startswith("meta_ads"))
    assert days == 28  # SEMANTICS.md: Meta restates for up to 28 days
    edge = date(2026, 10, 1).toordinal() - days

    def restated(end: date) -> bool:
        answer = box.call(
            "query_metrics",
            {"metrics": ["meta_spend"], "time_range": {"start": "2026-08-01", "end": end.isoformat()},
             "dimensions": ["currency"]},
        )  # fmt: skip
        assert answer["mood"] in ("serve", "disclose"), answer["reason"]
        return any("restatement window" in caveat for caveat in answer["caveats"])

    assert restated(date.fromordinal(edge)) and not restated(date.fromordinal(edge - 1))


# --- the .env reader against compose's syntax ----------


@pytest.mark.xfail(
    strict=True,
    reason="BUG: an inline ' # comment' after an unquoted value stays in the value; docker compose reads the "
    "same .env and drops it, so the evaluation would connect with another password than the stack has "
    "(connect.py dotenv)",
)
def test_an_inline_comment_after_an_unquoted_value_is_not_part_of_it(tmp_path: Path) -> None:
    env = tmp_path / ".env"
    env.write_text("OMW_AGENT_PASSWORD=s3cret # rotated in October\nOMW_MCP_AUTH_TOKEN='tok # kept'\n")
    assert connect.dotenv(env) == {"OMW_AGENT_PASSWORD": "s3cret", "OMW_MCP_AUTH_TOKEN": "tok # kept"}


def test_a_blank_environment_variable_defers_to_the_dotenv_value(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(connect, "dotenv", lambda: {"OMW_AGENT_PASSWORD": "from-file"})
    monkeypatch.setenv("OMW_AGENT_PASSWORD", "")
    assert connect.setting("OMW_AGENT_PASSWORD", "agent-dev-password") == "from-file"


@pytest.mark.parametrize("raw", ['"', "'", "\"'", "''", '""'])
def test_a_lone_or_mismatched_quote_is_kept_and_an_empty_pair_is_empty(tmp_path: Path, raw: str) -> None:
    env = tmp_path / ".env"
    env.write_text(f"OMW_MCP_AUTH_TOKEN={raw}\n")
    want = "" if raw in ("''", '""') else raw
    assert connect.dotenv(env) == {"OMW_MCP_AUTH_TOKEN": want}
