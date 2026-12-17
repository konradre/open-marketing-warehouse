"""`omw eval rescore`: a recorded run scored again, with no model call."""

from __future__ import annotations

from omw.eval.generate import build_world
from omw.eval.planner import AgentAnswer
from omw.eval.questions import all_questions
from omw.eval.runner import answer_of, rescore


def test_a_recorded_answer_reads_back_as_the_answer_it_was() -> None:
    original = AgentAnswer(
        "answer",
        value=1.5,
        label="x",
        rows=[("a", 1.0), ("b", None)],
        caveats=["c"],
        reason="r",
        usage={"turns": 2},
    )
    assert answer_of(original.to_dict()) == original


def test_rescore_judges_recorded_answers_again_and_names_questions_that_are_gone() -> None:
    question = all_questions()[0]
    recorded = {
        "planner": "model:x",
        "model": "x",
        "started": "",
        "rows": [
            {"id": question.id, "arm": "sql", "rep": 0, "answer": {"kind": "refuse", "reason": "no"}},
            {"id": "no_such_question", "arm": "sql", "rep": 0, "answer": {"kind": "refuse"}},
        ],
    }
    run, dropped = rescore(recorded, all_questions(), build_world())
    assert dropped == ["no_such_question"]
    assert [row.question.id for row in run.rows] == [question.id]
    assert run.rows[0].score.outcome  # scored against today's truth, not copied from the recording
