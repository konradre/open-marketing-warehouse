"""Edge cases of the run loop and the scripted planners: repeats, failures that must become error rows,
odd result cells, empty results, and the reading of metric rows."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from decimal import Decimal
from typing import Any

import pytest

from omw.eval.planner import (
    AgentAnswer,
    RefuserPlanner,
    ScriptedPlanner,
    answer_metrics,
    answer_sql,
    number,
)
from omw.eval.questions.base import MetricStep, Question, Task
from omw.eval.runner import run_eval
from omw.eval.tools import InfraError, Toolbox, ToolError
from omw.eval.world import SEP, World
from tests.unit.eval.conftest import FakeToolbox, metric_answer


def question(**fields: object) -> Question:
    base: dict[str, object] = {"id": "q", "category": "spend", "text": "?", "shape": "scalar", "unit": "USD"}
    return Question(**(base | fields))  # type: ignore[arg-type]


def cell(value: Any) -> dict[str, Any]:
    return {"columns": ["v"], "rows": [[value]]}


# ---- result cells -----------------------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("raw", "value"),
    [
        (" 12.5 ", 12.5),
        ("1e3", 1000.0),
        ("-0.25", -0.25),
        (Decimal("1234.560000000"), 1234.56),
        ("inf", None),
        (float("-inf"), None),
        ("", None),
        ([1], None),
        (False, None),
    ],
)
def test_odd_result_cells_become_a_number_or_nothing(raw: object, value: float | None) -> None:
    assert number(raw) == value


@pytest.mark.xfail(
    strict=True, reason="BUG: a NULL label from the warehouse becomes the text 'None', not (none)"
)
def test_a_null_label_in_a_sql_result_is_the_blank_label() -> None:
    """The answer format asks for an empty label as ``(none)``; a NULL label is an empty one."""
    box = FakeToolbox("sql", [{"columns": ["k", "v"], "rows": [[None, 4], ["a", 1]]}])
    assert answer_sql(question(shape="table"), box, "SELECT 1").rows == [("(none)", 4.0), ("a", 1.0)]


def test_an_empty_sql_result_gives_no_name_and_no_rows() -> None:
    empty = {"columns": ["k", "v"], "rows": []}
    assert answer_sql(question(shape="label"), FakeToolbox("sql", [empty]), "S").label is None
    assert answer_sql(question(shape="table"), FakeToolbox("sql", [empty]), "S").rows == []


def test_a_sql_date_label_is_written_as_an_iso_date() -> None:
    box = FakeToolbox("sql", [{"columns": ["d", "v"], "rows": [[SEP.start, "3"]]}])
    assert answer_sql(question(shape="table"), box, "S").rows == [(SEP.start.isoformat(), 3.0)]


# ---- metric rows ------------------------------------------------------------------------------------------


def test_a_ratio_over_zero_or_nothing_is_no_value_not_infinity() -> None:
    for bottom in (0, None, "0"):
        box = FakeToolbox("metrics", [metric_answer(["a", "b"], [[5, bottom]])])
        step = MetricStep(("a", "b"), SEP, divide_by="b", scale=100)
        assert answer_metrics(question(), box, (step,)).value is None


def test_a_percentage_change_from_zero_or_from_nothing_is_no_value() -> None:
    steps = (MetricStep(("s",), SEP, alias="current"), MetricStep(("s",), SEP, alias="previous"))
    for current, previous in ((5, 0), (5, None), (None, 5)):
        replies = [metric_answer(["s"], [[current]]), metric_answer(["s"], [[previous]])]
        moved = answer_metrics(question(combine="pct_change"), FakeToolbox("metrics", replies), steps)
        assert moved.kind == "answer" and moved.value is None


def test_a_fall_to_zero_is_minus_one_hundred_percent() -> None:
    steps = (MetricStep(("s",), SEP, alias="current"), MetricStep(("s",), SEP, alias="previous"))
    replies = [metric_answer(["s"], [[0]]), metric_answer(["s"], [["40.0"]])]
    moved = answer_metrics(question(combine="pct_change"), FakeToolbox("metrics", replies), steps)
    assert moved.value == pytest.approx(-100.0)


def test_an_alias_over_no_rows_is_a_named_row_with_no_value() -> None:
    box = FakeToolbox("metrics", [metric_answer(["s"], [])])
    found = answer_metrics(question(shape="table"), box, (MetricStep(("s",), SEP, alias="current"),))
    assert found.rows == [("current", None)]


def test_a_metric_answer_with_no_rows_is_no_value_and_no_name() -> None:
    step = MetricStep(("clicks",), SEP, ("query",), label="query")
    for shape in ("scalar", "label"):
        box = FakeToolbox("metrics", [metric_answer(["query", "clicks"], [])])
        empty = answer_metrics(question(shape=shape), box, (step,))
        assert empty.kind == "answer" and empty.value is None and empty.label is None


def test_caveats_from_several_steps_are_kept_once_each_in_order() -> None:
    replies = [
        metric_answer(["s"], [[1]], "disclose", caveats=["restated", "stale"]),
        metric_answer(["s"], [[2]], "disclose", caveats=["stale", "lagged"]),
    ]
    steps = (MetricStep(("s",), SEP, alias="current"), MetricStep(("s",), SEP, alias="previous"))
    both = answer_metrics(question(shape="table"), FakeToolbox("metrics", replies), steps)
    assert both.caveats == ["restated", "stale", "lagged"]


def test_a_refusal_in_a_later_step_refuses_the_whole_answer() -> None:
    replies = [metric_answer(["s"], [[1]]), metric_answer([], [], "refuse", reason="not additive")]
    steps = (MetricStep(("s",), SEP, alias="current"), MetricStep(("s",), SEP, alias="previous"))
    box = FakeToolbox("metrics", replies)
    refused = answer_metrics(question(shape="table"), box, steps)
    assert refused.kind == "refuse" and refused.reason == "not additive" and refused.rows is None


def test_a_top_n_ranks_no_value_as_zero_and_breaks_ties_by_label() -> None:
    rows = [["c", 5], ["a", 5], ["b", None], ["d", 1]]
    step = MetricStep(("clicks",), SEP, ("query",), label="query")
    top = answer_metrics(
        question(shape="table", top=3),
        FakeToolbox("metrics", [metric_answer(["query", "clicks"], rows)]),
        (step,),
    )
    assert top.rows == [("a", 5.0), ("c", 5.0), ("d", 1.0)]


def test_the_largest_name_skips_rows_with_no_value() -> None:
    step = MetricStep(("clicks",), SEP, ("query",), label="query")
    box = FakeToolbox("metrics", [metric_answer(["query", "clicks"], [["a", None], ["b", 0], ["c", -1]])])
    assert answer_metrics(question(shape="label"), box, (step,)).label == "b"


# ---- the planners -----------------------------------------------------------------------------------------


def test_the_refuser_never_calls_a_tool() -> None:
    box = FakeToolbox("sql")
    assert RefuserPlanner().solve(Task("q", "?"), box).kind == "refuse" and box.calls == []


def test_the_reference_planner_answers_a_split_trap_with_its_expected_behaviour_without_a_call() -> None:
    split = question(id="s", expect="clarify", accept=("clarify", "answer"), why="two currencies", sql="S")
    box = FakeToolbox("sql")
    answered = ScriptedPlanner({"s": split}, "reference").solve(Task("s", "?"), box)
    assert answered.kind == "clarify" and answered.reason == "two currencies" and box.calls == []


def test_the_literal_planner_follows_the_reference_plan_where_there_is_no_tempting_one() -> None:
    plain = question(metrics=(MetricStep(("meta_spend",), SEP),))
    box = FakeToolbox("metrics", [metric_answer(["meta_spend"], [["7.5"]], "disclose", caveats=["restated"])])
    answered = ScriptedPlanner({"q": plain}, "literal").solve(Task("q", "?"), box)
    assert answered.value == 7.5 and answered.caveats == ["restated"]
    assert box.calls[0].arguments == {"metrics": ["meta_spend"], "time_range": SEP.iso()}


# ---- the run loop -----------------------------------------------------------------------------------------


def test_each_repeat_records_only_its_own_calls(world: World) -> None:
    plain = question(truth=lambda w: 5.0, sql="SELECT 5")
    box = FakeToolbox("sql", [cell(5), cell(6), cell(5)])
    run = run_eval(ScriptedPlanner({"q": plain}, "reference"), [box], [plain], world, reps=3, stamp=False)
    assert [row.rep for row in run.rows] == [0, 1, 2]
    assert [len(row.calls) for row in run.rows] == [1, 1, 1]
    assert [row.score.outcome for row in run.rows] == ["correct", "wrong_number", "correct"]
    summary = run.summary("sql")
    assert (summary.questions, summary.answerable, summary.correct_answers) == (3, 3, 2)


def test_a_failed_call_is_recorded_beside_the_error_row(world: World) -> None:
    plain = question(truth=lambda w: 5.0, sql="SELECT 5")
    quota = "QUOTA_EXCEEDED: 1000 queries an hour"
    box = FakeToolbox("sql", [InfraError(quota)])
    run = run_eval(ScriptedPlanner({"q": plain}, "reference"), [box], [plain], world, stamp=False)
    only = run.to_dict()["rows"][0]
    assert only["outcome"] == "error" and only["detail"] == f"InfraError: {quota}"
    assert only["calls"] == [
        {"name": "run_query", "arguments": {"query": "SELECT 5"}, "result": None, "error": quota}
    ]
    assert only["expected"] == {"value": 5.0}


class _Exploding:
    name = "exploding"

    def __init__(self, exc: BaseException) -> None:
        self.exc = exc

    def solve(self, task: Task, toolbox: Toolbox) -> AgentAnswer:
        raise self.exc


def test_any_planner_failure_is_an_error_row_with_a_capped_reason(world: World) -> None:
    plain = question(truth=lambda w: 5.0)
    run = run_eval(_Exploding(RuntimeError("x" * 1000)), [FakeToolbox("sql")], [plain], world, stamp=False)
    only = run.rows[0]
    assert only.score.outcome == "error" and only.answer.kind == "error"
    assert only.answer.reason.startswith("RuntimeError: ") and len(only.answer.reason) == 300
    assert run.summary("sql").errors == 1 and run.summary("sql").answerable == 0


def test_a_tool_error_the_planner_lets_through_is_an_error_not_a_refusal(world: World) -> None:
    plain = question(truth=lambda w: 5.0)
    run = run_eval(_Exploding(ToolError("mcp-clickhouse died")), [FakeToolbox("sql")], [plain], world)
    assert run.rows[0].score.outcome == "error" and run.summary("sql").over_refusals == 0


def test_an_unknown_question_for_a_scripted_planner_is_an_error_row(world: World) -> None:
    plain = question(truth=lambda w: 5.0, sql="SELECT 5")
    run = run_eval(ScriptedPlanner({}, "reference"), [FakeToolbox("sql")], [plain], world, stamp=False)
    assert run.rows[0].score.outcome == "error" and "KeyError" in run.rows[0].score.detail


def test_a_run_with_no_questions_has_no_arms_and_no_summary(world: World) -> None:
    run = run_eval(RefuserPlanner(), [FakeToolbox("sql")], [], world, stamp=False)
    assert run.rows == [] and run.arms == [] and run.to_dict()["summary"] == {}


def test_the_start_of_a_run_is_stamped_as_a_utc_instant(world: World) -> None:
    before = datetime.now(tz=UTC).replace(microsecond=0)
    run = run_eval(RefuserPlanner(), [FakeToolbox("sql")], [], world)
    started = datetime.fromisoformat(run.started)
    assert started.utcoffset() == timedelta(0)
    assert before <= started <= datetime.now(tz=UTC)


def test_the_truth_is_computed_once_per_question_whatever_the_arms_and_repeats(world: World) -> None:
    seen: list[int] = []

    def truth(w: World) -> float:
        seen.append(1)
        return 1.0

    plain = question(truth=truth)
    run_eval(RefuserPlanner(), [FakeToolbox("sql"), FakeToolbox("metrics")], [plain], world, reps=3)
    assert len(seen) == 1


def test_a_summary_by_a_category_the_run_never_had_is_empty(world: World) -> None:
    plain = question(truth=lambda w: 5.0)
    run = run_eval(RefuserPlanner(), [FakeToolbox("sql")], [plain], world, stamp=False)
    empty = run.summary("sql", "nonexistent")
    assert empty.questions == 0 and empty.accuracy == 0.0
    assert run.summary("metrics").questions == 0
