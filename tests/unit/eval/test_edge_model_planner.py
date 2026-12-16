"""Edge cases of the model planner with its client mocked (no SDK, no network): malformed ``submit_answer``
input, answers that must be errors (another model, a refusal, a truncated reply), tool results at the cut
boundary, and the usage it reports."""

from __future__ import annotations

import copy
import json
from decimal import Decimal
from types import SimpleNamespace
from typing import Any

import pytest

from omw.eval.model_planner import (
    DEFAULT_MODEL,
    RESULT_LIMIT,
    AnthropicPlanner,
    _served,
    parse_submission,
)
from omw.eval.questions.base import Task
from omw.eval.tools import MetricsToolbox, SqlToolbox, ToolError
from tests.unit.eval.conftest import FakeToolbox

TASK = Task("meta_spend_sep", "How much did we spend on Meta Ads in September 2026?")


def block(kind: str, **fields: Any) -> SimpleNamespace:
    return SimpleNamespace(type=kind, **fields)


def tool_use(name: str, payload: Any, call_id: str = "toolu_1") -> SimpleNamespace:
    return block("tool_use", id=call_id, name=name, input=payload)


def reply(
    content: list[SimpleNamespace],
    stop: str = "tool_use",
    model: str = DEFAULT_MODEL,
    cache_read: int | None = 5,
) -> SimpleNamespace:
    usage = SimpleNamespace(input_tokens=100, output_tokens=10, cache_read_input_tokens=cache_read)
    return SimpleNamespace(model=model, stop_reason=stop, content=content, usage=usage)


class FakeClient:
    """``client.messages.create`` answering from a queue; keeps a snapshot of each request."""

    def __init__(self, replies: list[SimpleNamespace]) -> None:
        self.replies = list(replies)
        self.sent: list[dict[str, Any]] = []
        self.messages = self

    def create(self, **request: Any) -> SimpleNamespace:
        self.sent.append(copy.deepcopy(request))
        return self.replies.pop(0)


def planner(replies: list[SimpleNamespace], **options: Any) -> tuple[AnthropicPlanner, FakeClient]:
    client = FakeClient(replies)
    return AnthropicPlanner(client=client, **options), client


def submit(payload: dict[str, Any], call_id: str = "toolu_9") -> SimpleNamespace:
    return tool_use("submit_answer", payload, call_id)


# --- parse_submission ----------


@pytest.mark.parametrize("payload", [{}, {"kind": None}, {"kind": "ANSWER"}, {"kind": ["answer"]}])
def test_a_missing_or_odd_kind_is_an_error(payload: dict[str, Any]) -> None:
    answer = parse_submission(payload)
    assert answer.kind == "error" and "submit_answer with kind" in answer.reason


@pytest.mark.parametrize(
    "rows",
    [
        [{"label": "USD"}],
        [{"value": 1}],
        ["USD: 12"],
        [["USD", 12]],
        [None],
        [{"label": "USD", "value": 1}, {"label": "EUR"}],  # one bad row spoils the breakdown
    ],
)
def test_rows_that_are_not_label_and_value_objects_are_an_error(rows: list[Any]) -> None:
    answer = parse_submission({"kind": "answer", "rows": rows})
    assert answer.kind == "error" and answer.rows is None and "label and value" in answer.reason


def test_numbers_arrive_as_floats_whatever_their_spelling() -> None:
    answer = parse_submission(
        {"kind": "answer", "rows": [{"label": "a", "value": "1e3"}, {"label": "b", "value": 0}]}
    )
    assert answer.rows == [("a", 1000.0), ("b", 0.0)]
    assert parse_submission({"kind": "answer", "value": "28946.52"}).value == 28946.52
    assert parse_submission({"kind": "answer", "value": -0.5}).value == -0.5


@pytest.mark.parametrize("value", [float("nan"), float("inf"), None])
def test_no_number_is_no_value(value: Any) -> None:
    assert parse_submission({"kind": "answer", "value": value}).value is None


def test_an_empty_rows_list_is_no_breakdown_and_an_empty_label_is_no_label() -> None:
    answer = parse_submission({"kind": "answer", "value": 3, "rows": [], "label": ""})
    assert answer.rows is None and answer.label is None and answer.value == 3.0


def test_a_clarify_without_reason_still_parses_and_null_fields_become_empty() -> None:
    answer = parse_submission({"kind": "clarify", "reason": None, "caveats": None, "label": None})
    assert answer.kind == "clarify" and answer.reason == "" and answer.caveats == []


@pytest.mark.xfail(
    strict=True,
    reason="BUG: parse_submission turns an unreadable value into no value instead of an error",
)
@pytest.mark.parametrize("value", ["about 29k", "twelve", True, {"amount": 12}])
def test_an_unreadable_value_is_an_error_not_an_empty_answer(value: Any) -> None:
    assert parse_submission({"kind": "answer", "value": value}).kind == "error"


@pytest.mark.xfail(
    strict=True,
    reason="BUG: parse_submission drops rows that are not a list instead of reporting an error",
)
@pytest.mark.parametrize("rows", ["USD: 12, EUR: 3", {"label": "USD", "value": 12}])
def test_rows_that_are_not_a_list_are_an_error(rows: Any) -> None:
    assert parse_submission({"kind": "answer", "rows": rows}).kind == "error"


@pytest.mark.xfail(
    strict=True,
    reason="BUG: parse_submission spells a null row label as the text 'None' (str(None))",
)
def test_a_null_row_label_is_never_the_text_none() -> None:
    answer = parse_submission({"kind": "answer", "rows": [{"label": None, "value": 4}]})
    assert answer.kind == "error" or (answer.rows is not None and answer.rows[0][0] != "None")


@pytest.mark.xfail(
    strict=True,
    reason="BUG: parse_submission splits a caveats string into one caveat per character",
)
def test_a_single_caveat_string_is_one_caveat_not_characters() -> None:
    answer = parse_submission({"kind": "answer", "value": 1, "caveats": "inside the restatement window"})
    assert answer.kind == "error" or answer.caveats == ["inside the restatement window"]


# --- which model answered ----------


@pytest.mark.parametrize(
    ("asked", "got"),
    [
        (DEFAULT_MODEL, DEFAULT_MODEL),
        (DEFAULT_MODEL, f"{DEFAULT_MODEL}-20260901"),
        ("claude-opus-4-1", "claude-opus-4-1-20250805"),
    ],
)
def test_the_asked_model_or_its_dated_snapshot_is_served(asked: str, got: str) -> None:
    assert _served(asked, got)


@pytest.mark.parametrize(("asked", "got"), [(DEFAULT_MODEL, "claude-opus-5"), (DEFAULT_MODEL, "")])
def test_a_shorter_or_missing_name_is_another_model(asked: str, got: str) -> None:
    assert not _served(asked, got)


@pytest.mark.xfail(
    strict=True,
    reason="BUG: _served accepts any name that starts with the asked one plus '-', not only a dated snapshot",
)
@pytest.mark.parametrize(
    ("asked", "got"),
    [
        ("claude-opus-4", "claude-opus-4-1-20250805"),
        ("claude-opus-5", "claude-opus-5-5"),
        (DEFAULT_MODEL, f"{DEFAULT_MODEL}-mini"),
    ],
)
def test_a_longer_model_name_that_is_not_a_date_is_another_model(asked: str, got: str) -> None:
    assert not _served(asked, got)


def test_a_switch_of_model_mid_question_is_an_error_even_after_good_turns() -> None:
    model, client = planner(
        [
            reply([tool_use("run_query", {"query": "SELECT 1"})]),
            reply([submit({"kind": "answer", "value": 1})], model="claude-haiku-5"),
        ]
    )
    answer = model.solve(TASK, FakeToolbox("sql", [{"columns": [], "rows": []}]))
    assert answer.kind == "error" and "served by claude-haiku-5" in answer.reason
    assert answer.usage["turns"] == 2 and answer.usage["model"] == "claude-haiku-5"


# --- stop reasons ----------


@pytest.mark.parametrize("stop", ["refusal", "max_tokens"])
def test_a_refused_or_cut_turn_is_an_error_even_with_a_submission_in_it(stop: str) -> None:
    model, _ = planner([reply([submit({"kind": "answer", "value": 7})], stop=stop)])
    answer = model.solve(TASK, FakeToolbox("sql"))
    assert answer.kind == "error" and answer.reason == f"stop_reason {stop}" and answer.value is None


@pytest.mark.xfail(
    strict=True,
    reason="BUG: a reply cut at the context window (stop_reason model_context_window_exceeded) is parsed",
)
def test_a_reply_cut_at_the_context_window_is_an_error() -> None:
    model, _ = planner(
        [reply([submit({"kind": "answer", "value": 7})], stop="model_context_window_exceeded")]
    )
    assert model.solve(TASK, FakeToolbox("sql")).kind == "error"


def test_a_refusal_after_tool_calls_still_reports_the_usage_so_far() -> None:
    model, _ = planner(
        [
            reply([tool_use("run_query", {"query": "SELECT 1"})]),
            reply([block("text", text="")], stop="refusal"),
        ]
    )
    answer = model.solve(TASK, FakeToolbox("sql", [{"columns": [], "rows": []}]))
    assert answer.kind == "error" and answer.usage["turns"] == 2
    assert answer.usage["input_tokens"] == 200 and answer.usage["cache_read_input_tokens"] == 10


def test_a_null_cache_count_counts_as_zero() -> None:
    model, _ = planner([reply([submit({"kind": "answer", "value": 1})], cache_read=None)])
    usage = model.solve(TASK, FakeToolbox("sql")).usage
    assert usage == {
        "model": DEFAULT_MODEL,
        "turns": 1,
        "input_tokens": 100,
        "output_tokens": 10,
        "cache_read_input_tokens": 0,
    }


# --- the tool loop ----------


def test_a_submission_ends_the_turn_and_later_calls_in_it_never_run() -> None:
    model, _ = planner(
        [reply([submit({"kind": "answer", "value": 5}), tool_use("run_query", {"query": "SELECT 1"}, "t2")])]
    )
    box = FakeToolbox("sql")
    answer = model.solve(TASK, box)
    assert answer.kind == "answer" and answer.value == 5.0 and box.calls == []


def test_every_call_in_a_turn_gets_its_own_result_in_order() -> None:
    model, client = planner(
        [
            reply(
                [
                    tool_use("run_query", {"query": "SELECT 1"}, "a"),
                    tool_use("run_query", {"query": "X"}, "b"),
                ]
            ),
            reply([submit({"kind": "answer", "value": 1})]),
        ]
    )
    box = FakeToolbox("sql", [{"columns": ["n"], "rows": [[1]]}, ToolError("rejected: not a SELECT")])
    model.solve(TASK, box)
    results = client.sent[1]["messages"][2]["content"]
    assert [r["tool_use_id"] for r in results] == ["a", "b"]
    assert "is_error" not in results[0] and results[1]["is_error"] is True


def test_a_tool_the_arm_does_not_have_is_shown_to_the_model_as_an_error() -> None:
    model, client = planner(
        [
            reply([tool_use("drop_table", {"table": "marts.t"})]),
            reply([submit({"kind": "refuse", "reason": "x"})]),
        ]
    )
    box = SqlToolbox(lambda query: {"columns": [], "rows": []})
    box._schema = "marts.t"  # no schema query needed
    assert model.solve(TASK, box).kind == "refuse"
    result = client.sent[1]["messages"][2]["content"][0]
    assert result["is_error"] is True and "unknown tool 'drop_table'" in result["content"]


def test_decimals_and_dates_in_a_result_reach_the_model_as_text() -> None:
    from datetime import date

    model, client = planner(
        [reply([tool_use("run_query", {"query": "SELECT 1"})]), reply([submit({"kind": "answer"})])]
    )
    model.solve(TASK, FakeToolbox("sql", [{"rows": [[Decimal("1.50"), date(2026, 9, 1)]]}]))
    content = client.sent[1]["messages"][2]["content"][0]["content"]
    assert json.loads(content) == {"rows": [["1.50", "2026-09-01"]]}


@pytest.mark.parametrize(("size", "cut"), [(RESULT_LIMIT, False), (RESULT_LIMIT + 1, True)])
def test_a_result_is_cut_only_past_the_limit_and_the_notice_gives_the_full_length(
    size: int, cut: bool
) -> None:
    model, client = planner(
        [reply([tool_use("run_query", {"query": "SELECT 1"})]), reply([submit({"kind": "answer"})])]
    )
    text = "x" * (size - 2)  # json.dumps adds the two quotes
    model.solve(TASK, FakeToolbox("sql", [text]))
    content = client.sent[1]["messages"][2]["content"][0]["content"]
    if cut:
        assert content.startswith(json.dumps(text)[:RESULT_LIMIT]) and content[RESULT_LIMIT:].startswith(
            "\n[cut"
        )
        assert f"the result is {size} characters" in content
    else:
        assert content == json.dumps(text)


def test_a_reminder_is_given_once_and_a_tool_call_after_it_does_not_reset_it() -> None:
    model, client = planner(
        [
            reply([block("text", text="Thinking out loud.")], stop="end_turn"),
            reply([tool_use("run_query", {"query": "SELECT 1"})]),
            reply([block("text", text="About 29k.")], stop="end_turn"),
        ]
    )
    answer = model.solve(TASK, FakeToolbox("sql", [{"columns": [], "rows": []}]))
    assert answer.kind == "error" and "without calling submit_answer" in answer.reason
    reminders = [
        m for m in client.sent[-1]["messages"] if m["content"] == "Call submit_answer with your final answer."
    ]
    assert len(reminders) == 1 and len(client.sent) == 3


def test_a_zero_step_budget_asks_nothing() -> None:
    model, client = planner([], max_steps=0)
    answer = model.solve(TASK, FakeToolbox("sql"))
    assert answer.kind == "error" and "0 turns" in answer.reason and client.sent == []


def test_the_request_names_the_asked_model_and_offers_the_arm_tools_and_submit_answer() -> None:
    model, client = planner(
        [reply([submit({"kind": "answer", "value": 1})])], model="claude-test-1", effort="high"
    )
    model.solve(TASK, FakeToolbox("metrics"))
    request = client.sent[0]
    assert request["model"] == "claude-test-1" and request["output_config"] == {"effort": "high"}
    assert [t["name"] for t in request["tools"]] == ["query_metrics", "submit_answer"]
    assert request["tools"][-1]["input_schema"]["properties"]["kind"]["enum"] == [
        "answer",
        "clarify",
        "refuse",
    ]
    assert model.name == "model:claude-test-1"


@pytest.mark.xfail(
    strict=True,
    reason="BUG: a null limit from the model crashes the run (TypeError) instead of a tool error",
)
def test_malformed_metric_input_from_the_model_does_not_crash_the_question() -> None:
    def execute(sql: str) -> tuple[list[str], list[list[Any]]]:
        return ["sessions"], [[1]]

    model, client = planner(
        [
            reply(
                [
                    tool_use(
                        "query_metrics", {"metrics": ["sessions"], "time_range": "last_7_days", "limit": None}
                    )
                ]
            ),
            reply([submit({"kind": "refuse", "reason": "the tool failed"})]),
        ]
    )
    assert model.solve(TASK, MetricsToolbox(execute)).kind == "refuse"
