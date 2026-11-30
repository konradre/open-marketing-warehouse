"""Edge cases of the two arms' plumbing: cell serialisation, the failure split between the agent's mistakes
and the plumbing's, the mcp-clickhouse runner (with its MCP client faked, no network), malformed tool input
and the warehouse settings."""

from __future__ import annotations

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import UTC, date, datetime
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from omw.eval import connect
from omw.eval.tools import (
    INFRA_MARKERS,
    InfraError,
    MetricsToolbox,
    SqlToolbox,
    ToolError,
    cached,
    direct_runner,
    mcp_runner,
    raise_for,
    schema_text,
)


class FakeResult:
    def __init__(self, columns: list[str] | tuple[str, ...], rows: list[tuple[Any, ...]]) -> None:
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


# --- cells ----------


def test_a_utc_instant_keeps_its_time_and_offset_and_odd_cells_pass_through() -> None:
    instant = datetime(2026, 9, 30, 23, 59, 59, 123456, tzinfo=UTC)
    client = FakeClient(
        FakeResult(
            ("at", "d", "n", "flag", "none", "neg"),
            [(instant, date(2026, 2, 28), 0, True, None, Decimal("-0.000000001"))],
        )
    )
    result = direct_runner(client)("SELECT 1")
    # A datetime is a date subclass: it must keep its clock time and its offset, not collapse to a day.
    *cells, tiny = result["rows"][0]
    assert cells == ["2026-09-30T23:59:59.123456+00:00", "2026-02-28", 0, True, None]
    # The smallest Decimal(38, 9) step is text that reads back exactly (no float rounding on the way).
    assert isinstance(tiny, str) and Decimal(tiny) == Decimal("-0.000000001")
    assert result["columns"] == ["at", "d", "n", "flag", "none", "neg"]  # a tuple becomes a list


def test_an_empty_result_keeps_its_columns() -> None:
    result = direct_runner(FakeClient(FakeResult(["spend"], [])))("SELECT spend FROM marts.t WHERE 0")
    assert result == {"columns": ["spend"], "rows": []}


# --- failures: the agent's or the plumbing's ----------


@pytest.mark.parametrize("marker", INFRA_MARKERS)
def test_every_infra_marker_is_the_plumbings(marker: str) -> None:
    assert isinstance(raise_for(f"Code: 1. {marker} somewhere"), InfraError)


@pytest.mark.parametrize("message", ["", "Code: 62. SYNTAX_ERROR", "quota", "connection refused"])
def test_anything_else_is_the_agents_to_read(message: str) -> None:
    error = raise_for(message)
    assert type(error) is ToolError and str(error) == message


@pytest.mark.xfail(
    strict=True,
    reason="BUG: direct_runner cuts the warehouse message to 400 chars before it looks for an infra marker",
)
def test_a_long_quota_error_is_still_the_plumbings() -> None:
    long = "HTTPDriver for http://warehouse.example:8123 received ClickHouse error " + "x" * 400
    exhausted = RuntimeError(f"{long} Code: 201. Quota for user `agent` exceeded. (QUOTA_EXCEEDED)")
    with pytest.raises(InfraError):
        direct_runner(FakeClient(exhausted))("SELECT 1")


def test_a_warehouse_error_shown_to_the_agent_is_bounded() -> None:
    with pytest.raises(ToolError) as info:
        direct_runner(FakeClient(RuntimeError("Code: 47. " + "y" * 5000)))("SELECT 1")
    assert len(str(info.value)) <= len("Query execution failed: ") + 400


# --- the mcp-clickhouse runner, with its MCP client faked --------------------------------------------------


def _fake_mcp(
    monkeypatch: pytest.MonkeyPatch, reply: Any = None, *, connect_error: BaseException | None = None
) -> dict[str, Any]:
    """Replace the three MCP client pieces ``mcp_runner`` imports; ``reply`` is the ``call_tool`` result."""
    import mcp
    import mcp.client.streamable_http as streamable
    import mcp.shared._httpx_utils as httpx_utils

    seen: dict[str, Any] = {"calls": []}

    @asynccontextmanager
    async def http_client(headers: dict[str, str]) -> AsyncIterator[str]:
        seen["headers"] = headers
        yield "http"

    @asynccontextmanager
    async def stream(url: str, **options: Any) -> AsyncIterator[tuple[str, str]]:
        seen["url"] = url
        if connect_error is not None:
            raise connect_error
        yield ("read", "write")

    class Session:
        def __init__(self, read: str, write: str) -> None:
            pass

        async def __aenter__(self) -> Session:
            return self

        async def __aexit__(self, *exc: Any) -> None:
            return None

        async def initialize(self) -> None:
            seen["initialized"] = True

        async def call_tool(self, name: str, arguments: dict[str, Any]) -> Any:
            seen["calls"].append((name, arguments))
            if isinstance(reply, BaseException):
                raise reply
            return reply

    monkeypatch.setattr(mcp, "ClientSession", Session)
    monkeypatch.setattr(streamable, "streamable_http_client", stream)
    monkeypatch.setattr(httpx_utils, "create_mcp_http_client", http_client)
    return seen


def _tool_result(*texts: str, is_error: bool = False) -> Any:
    return SimpleNamespace(content=[SimpleNamespace(text=t) for t in texts], is_error=is_error)


URL = "http://mcp.example:8000/mcp"


def test_the_mcp_runner_calls_run_query_with_the_bearer_token_and_returns_the_payload(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    seen = _fake_mcp(monkeypatch, _tool_result('{"columns": ["n"],', '"rows": [[1]]}'))
    assert mcp_runner(URL, "tok-1")("SELECT 1") == {"columns": ["n"], "rows": [[1]]}
    assert seen["headers"] == {"Authorization": "Bearer tok-1"} and seen["url"] == URL
    assert seen["initialized"] and seen["calls"] == [("run_query", {"query": "SELECT 1"})]


@pytest.mark.parametrize(
    ("reply", "match"),
    [
        (_tool_result("not json at all"), "unreadable result"),
        (_tool_result("[1, 2, 3]"), "unexpected result"),
        (_tool_result('{"columns": ["n"]}'), "unexpected result"),
        (_tool_result(), "unreadable result"),
    ],
)
def test_an_odd_mcp_payload_is_the_agents_error_not_a_crash(
    monkeypatch: pytest.MonkeyPatch, reply: Any, match: str
) -> None:
    _fake_mcp(monkeypatch, reply)
    with pytest.raises(ToolError, match=match) as info:
        mcp_runner(URL, "tok")("SELECT 1")
    assert type(info.value) is ToolError


def test_an_mcp_error_result_is_split_like_a_warehouse_error(monkeypatch: pytest.MonkeyPatch) -> None:
    _fake_mcp(monkeypatch, _tool_result("Query execution failed: UNKNOWN_IDENTIFIER nope", is_error=True))
    with pytest.raises(ToolError, match="UNKNOWN_IDENTIFIER") as info:
        mcp_runner(URL, "tok")("SELECT nope")
    assert type(info.value) is ToolError

    _fake_mcp(monkeypatch, _tool_result("Code: 201. (QUOTA_EXCEEDED)", is_error=True))
    with pytest.raises(InfraError):
        mcp_runner(URL, "tok")("SELECT 1")


@pytest.mark.xfail(
    strict=True,
    reason="BUG: mcp_runner cuts an error result to 600 chars before it looks for an infra marker",
)
def test_a_long_mcp_quota_error_is_still_the_plumbings(monkeypatch: pytest.MonkeyPatch) -> None:
    text = "Query execution failed: " + "z" * 700 + " (QUOTA_EXCEEDED)"
    _fake_mcp(monkeypatch, _tool_result(text, is_error=True))
    with pytest.raises(InfraError):
        mcp_runner(URL, "tok")("SELECT 1")


@pytest.mark.parametrize(
    "failure",
    [
        ConnectionError("[Errno 111] Connection refused"),
        ExceptionGroup("unhandled errors in a TaskGroup", [OSError("network down")]),
        RuntimeError("session dropped"),
    ],
)
def test_an_unreachable_mcp_server_is_the_plumbings(
    monkeypatch: pytest.MonkeyPatch, failure: BaseException
) -> None:
    _fake_mcp(monkeypatch, connect_error=failure)
    with pytest.raises(InfraError, match="unreachable") as info:
        mcp_runner(URL, "tok")("SELECT 1")
    assert len(str(info.value)) <= 400


def test_a_stop_request_is_never_swallowed_as_unreachable(monkeypatch: pytest.MonkeyPatch) -> None:
    _fake_mcp(monkeypatch, SystemExit(3))
    with pytest.raises(SystemExit):
        mcp_runner(URL, "tok")("SELECT 1")


# --- the SQL arm with malformed input ----------


@pytest.mark.parametrize(
    "arguments", [{}, {"query": None}, {"query": 42}, {"query": "  ;  "}, {"sql": "SELECT 1"}]
)
def test_malformed_run_query_input_is_a_recorded_tool_error(arguments: dict[str, Any]) -> None:
    client = FakeClient(FakeResult([], []))
    box = SqlToolbox(direct_runner(client))
    with pytest.raises(ToolError, match="rejected"):
        box.call("run_query", arguments)
    assert client.queries == [] and box.calls[-1].error and box.calls[-1].arguments == arguments


def test_a_plumbing_failure_is_recorded_on_the_call_and_reaches_the_planner() -> None:
    box = SqlToolbox(direct_runner(FakeClient(RuntimeError("Max retries exceeded with url: /"))))
    with pytest.raises(InfraError):
        box.call("run_query", {"query": "SELECT 1"})
    assert "Max retries exceeded" in box.calls[0].error and box.calls[0].result is None
    assert box.calls[0].to_dict()["name"] == "run_query"


def test_an_empty_schema_reads_as_empty_text() -> None:
    assert schema_text(lambda query: {"columns": [], "rows": []}) == ""


def test_a_null_comment_is_left_out_of_the_schema() -> None:
    rows = [["marts", "t", "a", "String", None], ["marts", "t", "b", "Int64", "the b"]]
    assert (
        schema_text(lambda query: {"columns": [], "rows": rows}) == "marts.t\n  a String\n  b Int64 -- the b"
    )


def test_a_query_that_differs_by_whitespace_is_a_different_query() -> None:
    seen: list[str] = []

    def run(query: str) -> dict[str, Any]:
        seen.append(query)
        return {"columns": [], "rows": []}

    lookup = cached(run)
    lookup("SELECT 1")
    lookup("SELECT  1")
    assert seen == ["SELECT 1", "SELECT  1"]


# --- the metric arm with malformed input ----------


def _sessions(sql: str) -> tuple[list[str], list[list[Any]]]:
    if "ops.check_verdicts" in sql:
        return ["source", "check", "report", "status", "detail"], []
    return ["sessions"], [[Decimal("12")]]


@pytest.mark.parametrize(
    "arguments",
    [
        {"metrics": "sessions", "time_range": "last_7_days"},
        {"metrics": [], "time_range": "last_7_days"},
        {"metrics": ["sessions"], "time_range": {"start": "2026-09-01"}},
        {"metrics": ["sessions"], "time_range": "the_other_week"},
        {"metrics": ["sessions"], "time_range": "last_7_days", "compare": "fortnight"},
        {"metrics": ["sessions"], "time_range": "last_7_days", "dimensions": "date"},
    ],
)
def test_malformed_query_metrics_input_is_an_answer_the_agent_can_read(arguments: dict[str, Any]) -> None:
    box = MetricsToolbox(_sessions)
    try:
        answer = box.call("query_metrics", arguments)
    except InfraError:  # pragma: no cover - would be the wrong failure
        pytest.fail("a malformed request is the agent's mistake, not the plumbing's")
    except ToolError:
        return
    assert answer["mood"] in ("refuse", "clarify") and answer["reason"]


@pytest.mark.xfail(
    strict=True,
    reason="BUG: MetricsToolbox runs int() on the limit unguarded; a null or text limit escapes as TypeError",
)
@pytest.mark.parametrize("limit", [None, "ten"])
def test_a_malformed_limit_is_the_agents_error_not_a_crash(limit: Any) -> None:
    box = MetricsToolbox(_sessions)
    arguments = {"metrics": ["sessions"], "time_range": "last_7_days", "limit": limit}
    try:
        answer = box.call("query_metrics", arguments)
    except ToolError:
        assert box.calls[-1].error
        return
    assert answer["mood"] == "refuse"


# --- warehouse settings ----------


def test_dotenv_keeps_values_with_equals_signs_spaces_and_crlf(tmp_path: Path) -> None:
    env = tmp_path / ".env"
    env.write_bytes(
        b"OMW_MCP_AUTH_TOKEN=abc==\r\n  OMW_CLICKHOUSE_HOST = db.example  \r\n"
        b'OMW_AGENT_PASSWORD="has # hash"\r\nOMW_AGENT_PASSWORD=last-wins\r\nOMW_BLANK=\r\n'
    )
    assert connect.dotenv(env) == {
        "OMW_MCP_AUTH_TOKEN": "abc==",
        "OMW_CLICKHOUSE_HOST": "db.example",
        "OMW_AGENT_PASSWORD": "last-wins",
        "OMW_BLANK": "",
    }


@pytest.mark.xfail(
    strict=True,
    reason="BUG: dotenv strips every quote character off both ends, eating a quote inside a quoted value",
)
def test_dotenv_removes_only_the_matching_outer_quotes(tmp_path: Path) -> None:
    env = tmp_path / ".env"
    env.write_text("OMW_AGENT_PASSWORD=\"it's'\"\nOMW_PIPELINE_PASSWORD='say \"hi\"'\n")
    assert connect.dotenv(env) == {"OMW_AGENT_PASSWORD": "it's'", "OMW_PIPELINE_PASSWORD": 'say "hi"'}


def test_a_blank_dotenv_value_falls_back_to_the_dev_default(monkeypatch: pytest.MonkeyPatch) -> None:
    # A .env copied from .env.example leaves optional keys blank: blank means unset.
    monkeypatch.setattr(connect, "dotenv", lambda: {"OMW_MCP_AUTH_TOKEN": ""})
    monkeypatch.delenv("OMW_MCP_AUTH_TOKEN", raising=False)
    monkeypatch.delenv("OMW_MCP_URL", raising=False)
    assert connect.mcp_endpoint() == ("http://127.0.0.1:8000/mcp", "mcp-dev-token")


def test_the_client_is_built_from_the_settings_for_the_named_user(monkeypatch: pytest.MonkeyPatch) -> None:
    made: list[dict[str, Any]] = []
    monkeypatch.setattr(connect.clickhouse_connect, "get_client", lambda **kwargs: made.append(kwargs))
    monkeypatch.setattr(connect, "dotenv", lambda: {"OMW_CLICKHOUSE_HTTP_PORT": "18123"})
    for name in ("OMW_CLICKHOUSE_HOST", "OMW_CLICKHOUSE_HTTP_PORT", "OMW_PIPELINE_PASSWORD"):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv("OMW_AGENT_PASSWORD", "from-env")
    connect.client("agent")
    connect.client("pipeline")
    assert made[0] == {
        "host": "127.0.0.1",
        "port": 18123,
        "username": "agent",
        "password": "from-env",
        "connect_timeout": 5,
        "send_receive_timeout": 60,
    }
    assert made[1]["username"] == "pipeline" and made[1]["password"] == "pipeline-dev-password"
    with pytest.raises(KeyError):
        connect.client("admin")  # only the two evaluation users have a dev default
