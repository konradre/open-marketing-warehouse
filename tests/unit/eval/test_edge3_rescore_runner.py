"""Offline re-scoring (omw/eval/runner.py ``answer_of`` and ``rescore``), round 3: recorded answers read back
exactly, every row scored again against today's truth (never copied from the recording), questions that are
gone named once, questions that are new never invented, and a re-scored run that re-scores to itself."""

from __future__ import annotations

from typing import Any

import pytest

from omw.eval import runner
from omw.eval.planner import AgentAnswer
from omw.eval.questions.base import Question
from omw.eval.report import slim
from omw.eval.runner import answer_of, rescore
from omw.eval.truth import Expected, expected
from omw.eval.world import SEED, TODAY, World

# ---- helpers ----------------------------------------------------------------------------------------------


def _answerable(questions: list[Question], world: World, shape: str) -> tuple[Question, Expected]:
    """The first answerable question of ``shape`` whose truth holds something to compare against."""
    for question in questions:
        if question.is_trap or question.shape != shape or "answer" not in question.accepted:
            continue
        want = expected(question, world)
        if want is None:
            continue
        if shape == "scalar" and want.value not in (None, 0):
            return question, want
        if shape == "label" and want.label:
            return question, want
        if shape not in ("scalar", "label") and want.rows and any(value for _, value in want.rows):
            return question, want
    raise AssertionError(f"no answerable {shape} question")


def _rows_question(questions: list[Question], world: World) -> tuple[Question, Expected]:
    shapes = {q.shape for q in questions} - {"scalar", "label"}
    for shape in sorted(shapes):
        try:
            return _answerable(questions, world, shape)
        except AssertionError:
            continue
    raise AssertionError("no answerable rows question")


def _trap(questions: list[Question]) -> Question:
    return next(q for q in questions if q.is_trap and q.accepted)


def _right(question: Question, want: Expected) -> AgentAnswer:
    """The answer the truth itself gives, carrying every caveat the question asks for."""
    caveats = list(question.caveat_terms)
    if want.rows is not None:
        return AgentAnswer("answer", rows=list(want.rows), caveats=caveats)
    if want.label is not None:
        return AgentAnswer("answer", label=want.label, caveats=caveats)
    return AgentAnswer("answer", value=want.value, caveats=caveats)


def _row(qid: str, answer: dict[str, Any], arm: str = "sql", rep: int = 0, **more: Any) -> dict[str, Any]:
    return {"id": qid, "arm": arm, "rep": rep, "answer": answer} | more


def _recording(rows: list[dict[str, Any]], **head: Any) -> dict[str, Any]:
    return {"planner": "model:x", "model": "x", "started": "2026-11-01T00:00:00+00:00", "rows": rows} | head


# ---- answer_of --------------------------------------------------------------------------------------------


@pytest.mark.parametrize(
    "answer",
    [
        AgentAnswer("answer", value=0.0),
        AgentAnswer("answer", value=0),
        AgentAnswer("answer", label=""),
        AgentAnswer("answer", rows=[]),
        AgentAnswer("answer", rows=[("a", None), ("", 0.0)]),
        AgentAnswer("answer", value=2.5, label="spend", rows=[("x", 1.0)], caveats=["c1", "c2"]),
        AgentAnswer("refuse", reason="not in the data"),
        AgentAnswer("clarify", reason="which month?", usage={"turns": 3, "model": "m"}),
        AgentAnswer("error", reason="RuntimeError: gone"),
        AgentAnswer("answer"),
    ],
    ids=[
        "zero-float",
        "zero-int",
        "blank-label",
        "empty-rows",
        "rows-none-and-blank",
        "value-label-rows",
        "refuse",
        "clarify-usage",
        "error",
        "bare-answer",
    ],
)
def test_every_answer_shape_round_trips_through_its_recorded_form(answer: AgentAnswer) -> None:
    """A falsy but present field (0, "", []) is part of the answer: it must not come back as absent."""
    assert answer_of(answer.to_dict()) == answer


def test_empty_rows_and_absent_rows_stay_apart() -> None:
    """``rows: []`` is an answer with no rows; no ``rows`` key is an answer of another shape."""
    assert answer_of({"kind": "answer", "rows": []}).rows == []
    assert answer_of({"kind": "answer"}).rows is None


def test_recorded_row_labels_are_read_as_text() -> None:
    """A model may submit a number as a row's label (a year, an id); the planner reads it as text, and the
    recorded form must read back the same way."""
    answer = answer_of({"kind": "answer", "rows": [[2026, 1.5], ["7", None]]})
    assert answer.rows == [("2026", 1.5), ("7", None)]


def test_a_minimal_recorded_answer_takes_the_defaults() -> None:
    answer = answer_of({"kind": "refuse"})
    assert answer == AgentAnswer("refuse")
    assert answer.caveats == [] and answer.usage == {} and answer.reason == ""


def test_the_answer_read_back_shares_no_list_or_dict_with_the_recording() -> None:
    recorded: dict[str, Any] = {"kind": "answer", "value": 1.0, "caveats": ["c"], "usage": {"turns": 1}}
    answer = answer_of(recorded)
    answer.caveats.append("added")
    answer.usage["turns"] = 9
    assert recorded["caveats"] == ["c"] and recorded["usage"] == {"turns": 1}


@pytest.mark.parametrize(
    "recorded",
    [{}, {"value": 1.0}, {"kind": "answer", "rows": [["a", 1.0, "extra"]]}, {"kind": "answer", "rows": [["a"]]}],
    ids=["empty", "no-kind", "three-cell-row", "one-cell-row"],
)
def test_a_malformed_recorded_answer_is_an_error_not_a_guess(recorded: dict[str, Any]) -> None:
    with pytest.raises((KeyError, ValueError, TypeError)):
        answer_of(recorded)
