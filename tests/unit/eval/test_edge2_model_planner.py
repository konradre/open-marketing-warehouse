"""Round 2 edge cases of the model planner (client mocked, no SDK, no network): what round 1 left out.
Numbers too large for a float, labels and caveats of the wrong type, the round-1 dated-snapshot fix against
eight digits that are no date, the agent's words carrying an infra marker, and a run that loses the
warehouse mid-way, resumes, and is run a second time over the same caches."""

from __future__ import annotations

import copy
from types import SimpleNamespace
from typing import Any

import pytest

from omw.eval.model_planner import DEFAULT_MODEL, AnthropicPlanner, _served, parse_submission
from omw.eval.questions.base import Question, Task
from omw.eval.runner import run_eval
from omw.eval.tools import InfraError, MetricsToolbox, SqlToolbox, cached
from omw.eval.world import World

TASK = Task("meta_spend_sep", "How much did we spend on Meta Ads in September 2026?")
VERDICT_COLUMNS = ["source", "check", "report", "status", "detail"]


def tool_use(name: str, payload: Any, call_id: str = "toolu_1") -> SimpleNamespace:
    return SimpleNamespace(type="tool_use", id=call_id, name=name, input=payload)


def submit(payload: dict[str, Any]) -> SimpleNamespace:
    return tool_use("submit_answer", payload, "toolu_9")


def reply(content: list[SimpleNamespace], stop: str = "tool_use") -> SimpleNamespace:
    usage = SimpleNamespace(input_tokens=100, output_tokens=10, cache_read_input_tokens=5)
    return SimpleNamespace(model=DEFAULT_MODEL, stop_reason=stop, content=content, usage=usage)


class FakeClient:
    def __init__(self, replies: list[SimpleNamespace]) -> None:
        self.replies = list(replies)
        self.sent: list[dict[str, Any]] = []
        self.messages = self

    def create(self, **request: Any) -> SimpleNamespace:
        self.sent.append(copy.deepcopy(request))
        return self.replies.pop(0)


# --- numbers, labels and caveats of the wrong size or type ----------


@pytest.mark.xfail(
    strict=True,
    reason="BUG: _value calls float() and catches only ValueError: an integer too large for a float raises "
    "OverflowError out of parse_submission, and the question loses its usage instead of becoming an error "
    "row or no value (model_planner.py _value, planner.number)",
)
@pytest.mark.parametrize(
    "payload",
    [{"kind": "answer", "value": 10**400}, {"kind": "answer", "rows": [{"label": "USD", "value": 10**400}]}],
)
def test_a_number_too_large_for_a_float_is_no_value_or_an_error_never_a_crash(
    payload: dict[str, Any],
) -> None:
    answer = parse_submission(payload)
    assert answer.kind == "error" or (answer.value is None and answer.rows in (None, [("USD", None)]))


def test_a_large_number_a_float_can_hold_keeps_its_magnitude() -> None:
    assert parse_submission({"kind": "answer", "value": 10**300}).value == 1e300
    assert parse_submission({"kind": "answer", "value": "1e308"}).value == 1e308
    assert parse_submission({"kind": "answer", "value": "1e309"}).value is None  # inf is no value


@pytest.mark.xfail(
    strict=True,
    reason="BUG: a top-level label that is not text (a year as a number) is silently dropped to no label, "
    "while the same label in a row is read as text: the answer scores as empty instead of carrying it",
)
def test_a_numeric_label_is_read_like_a_numeric_row_label() -> None:
    assert parse_submission({"kind": "answer", "rows": [{"label": 2026, "value": 1}]}).rows == [("2026", 1.0)]
    answer = parse_submission({"kind": "answer", "label": 2026})
    assert answer.kind == "error" or answer.label == "2026"


@pytest.mark.xfail(
    strict=True,
    reason="BUG: an object or list as the label is silently no label, an answer that scores as empty; "
    "parse_submission promises that anything malformed is an error, not a guess",
)
@pytest.mark.parametrize("label", [{"name": "Brand"}, ["Brand"], True])
def test_a_label_that_is_an_object_a_list_or_a_flag_is_an_error(label: Any) -> None:
    assert parse_submission({"kind": "answer", "label": label}).kind == "error"


@pytest.mark.xfail(
    strict=True,
    reason="BUG: _caveats turns a null caveat into the text 'None' (the same guess round 1 removed from row "
    "labels)",
)
def test_a_null_caveat_is_never_the_text_none() -> None:
    answer = parse_submission({"kind": "answer", "value": 1, "caveats": [None, "stale ga4"]})
    assert answer.kind == "error" or "None" not in answer.caveats


def test_a_malformed_submission_still_reports_the_usage_of_its_question() -> None:
    model = AnthropicPlanner(client=FakeClient([reply([submit({"kind": "answer", "value": "about 29k"})])]))
    answer = model.solve(TASK, SqlToolbox(lambda query: {"columns": [], "rows": []}, _schema="marts.t"))
    assert answer.kind == "error" and answer.usage["turns"] == 1 and answer.usage["input_tokens"] == 100


# --- the round-1 served-model fix ----------


@pytest.mark.xfail(
    strict=True,
    reason="BUG: DATED_SNAPSHOT is r'-\\d{8}', so any eight digits pass as a date (a 13th month, or "
    "full-width digits that \\d also matches): another model's name is read as the asked model's snapshot",
)
@pytest.mark.parametrize("suffix", ["-99999999", "-20261340", "-２０２６０９０１"])
def test_eight_digits_that_are_not_a_date_are_another_model(suffix: str) -> None:
    assert not _served(DEFAULT_MODEL, f"{DEFAULT_MODEL}{suffix}")


@pytest.mark.parametrize(
    "got", [f"{DEFAULT_MODEL}-2026090", f"{DEFAULT_MODEL}-202609011", f"{DEFAULT_MODEL}-"]
)
def test_a_suffix_of_the_wrong_length_is_another_model(got: str) -> None:
    assert not _served(DEFAULT_MODEL, got)


def test_the_asked_name_is_matched_literally_not_as_a_pattern() -> None:
    assert not _served("claude.opus", "claudeXopus") and not _served("claude-opus-5-5", "Claude-Opus-5-5")


# --- the agent's own words reach the model as a result, never as a dead warehouse ----------


@pytest.mark.xfail(
    strict=True,
    reason="BUG: a metric the model named 'unreachable' makes MetricsToolbox raise InfraError, which solve "
    "lets through: the model's own mistake ends the question as an error row (left out of scoring) "
    "instead of a refusal it can read and recover from",
)
def test_a_metric_named_like_an_outage_is_shown_to_the_model_and_the_question_goes_on() -> None:
    def execute(sql: str) -> tuple[list[str], list[list[Any]]]:
        return (VERDICT_COLUMNS, []) if "ops.check_verdicts" in sql else (["sessions"], [[1]])

    client = FakeClient(
        [
            reply([tool_use("query_metrics", {"metrics": ["unreachable"], "time_range": "last_7_days"})]),
            reply([submit({"kind": "refuse", "reason": "no such metric"})]),
        ]
    )
    answer = AnthropicPlanner(client=client).solve(TASK, MetricsToolbox(execute))
    assert answer.kind == "refuse" and len(client.sent) == 2


# --- a run that loses the warehouse mid-way, then a second identical run ----------


def _model_turns(*queries: str) -> list[SimpleNamespace]:
    """For each question: one run_query, then a refusal (any scorable answer will do)."""
    turns: list[SimpleNamespace] = []
    for index, query in enumerate(queries):
        turns.append(reply([tool_use("run_query", {"query": query}, f"toolu_q{index}")]))
        turns.append(reply([submit({"kind": "refuse", "reason": "checked"})]))
    return turns


def test_a_plumbing_failure_mid_run_is_one_error_row_and_the_run_resumes_then_reruns_from_cache(
    world: World, questions: list[Question]
) -> None:
    picked = questions[:3]
    ran: list[str] = []
    down = {"SELECT 2"}

    def warehouse(query: str) -> dict[str, Any]:
        ran.append(query)
        if query in down:
            down.discard(query)  # the quota resets after this one failure
            raise InfraError("Code: 201. Quota for user `agent` exceeded. (QUOTA_EXCEEDED)")
        return {"columns": ["n"], "rows": [[len(ran)]]}

    box = SqlToolbox(cached(warehouse), _schema="marts.t\n  n UInt64")
    # Question 2 dies on its tool call: its refusal is never asked for.
    client = FakeClient(_model_turns("SELECT 1", "SELECT 2")[:3] + _model_turns("SELECT 3"))
    first = run_eval(AnthropicPlanner(client=client), [box], picked, world, stamp=False)

    kinds = [row.answer.kind for row in first.rows]
    assert kinds == ["refuse", "error", "refuse"] and client.replies == []
    assert first.rows[1].score.outcome == "error" and first.rows[1].answer.reason.startswith("InfraError")
    assert [c["error"] != "" for c in first.rows[1].calls] == [True]  # the failed call is kept on its row
    assert [c["arguments"]["query"] for c in first.rows[2].calls] == ["SELECT 3"]  # calls never leak over

    client.replies = _model_turns("SELECT 1", "SELECT 2", "SELECT 3")
    second = run_eval(AnthropicPlanner(client=client), [box], picked, world, stamp=False)
    assert [row.answer.kind for row in second.rows] == ["refuse", "refuse", "refuse"]
    assert ran == ["SELECT 1", "SELECT 2", "SELECT 3", "SELECT 2"]  # only the failed query is run again
    assert second.rows[0].to_dict() == first.rows[0].to_dict()
    assert second.rows[2].to_dict() == first.rows[2].to_dict()
