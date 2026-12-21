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
    [
        {},
        {"value": 1.0},
        {"kind": "answer", "rows": [["a", 1.0, "extra"]]},
        {"kind": "answer", "rows": [["a"]]},
    ],
    ids=["empty", "no-kind", "three-cell-row", "one-cell-row"],
)
def test_a_malformed_recorded_answer_is_an_error_not_a_guess(recorded: dict[str, Any]) -> None:
    with pytest.raises((KeyError, ValueError, TypeError)):
        answer_of(recorded)


# ---- rescore: what is scored, and against what -----------------------------------------------------------


def test_the_truths_own_answers_rescore_correct_in_every_shape(
    questions: list[Question], world: World
) -> None:
    picked = [
        _answerable(questions, world, "scalar"),
        _answerable(questions, world, "label"),
        _rows_question(questions, world),
    ]
    recorded = _recording([_row(q.id, _right(q, want).to_dict()) for q, want in picked])
    run, dropped = rescore(recorded, questions, world)
    assert dropped == []
    assert [(row.question.id, row.score.outcome) for row in run.rows] == [
        (q.id, "correct") for q, _ in picked
    ]
    assert [row.want for row in run.rows] == [want for _, want in picked]


def test_the_recorded_outcome_and_detail_are_ignored(questions: list[Question], world: World) -> None:
    """A recording that claims ``correct`` for a wrong number, and ``wrong_number`` for the right one, is
    judged on the answers alone."""
    question, want = _answerable(questions, world, "scalar")
    assert want.value is not None
    wrong = AgentAnswer("answer", value=want.value * 3 + 1).to_dict()
    right = _right(question, want).to_dict()
    recorded = _recording(
        [
            _row(question.id, wrong, outcome="correct", detail="", disclosed=True),
            _row(question.id, right, rep=1, outcome="wrong_number", detail="stale"),
        ]
    )
    run, _ = rescore(recorded, questions, world)
    assert [row.score.outcome for row in run.rows] == ["wrong_number", "correct"]


def test_refusals_errors_and_trap_moods_are_scored_by_todays_question(
    questions: list[Question], world: World
) -> None:
    trap = _trap(questions)
    answerable, _ = _answerable(questions, world, "scalar")
    accepted = sorted(trap.accepted)[0]
    recorded = _recording(
        [
            _row(trap.id, {"kind": accepted, "reason": "r"}),
            _row(answerable.id, {"kind": "refuse", "reason": "no"}),
            _row(answerable.id, {"kind": "error", "reason": "TimeoutError"}, arm="metrics"),
            _row(trap.id, {"kind": "answer", "value": 12.0}, arm="metrics"),
        ]
    )
    run, _ = rescore(recorded, questions, world)
    assert [row.score.outcome for row in run.rows] == ["correct", "over_refusal", "error", "wrong_number"]
    assert run.rows[2].score.detail == "TimeoutError"


def test_the_recorded_answers_are_kept_exactly_as_they_were(questions: list[Question], world: World) -> None:
    """No model is called and nothing is rounded or normalised in the run itself."""
    question, _ = _answerable(questions, world, "scalar")
    answer = {"kind": "answer", "value": 1 / 3, "label": " x ", "caveats": ["a"], "usage": {"turns": 4}}
    run, _ = rescore(_recording([_row(question.id, answer)]), questions, world)
    assert run.rows[0].answer.to_dict() == answer
    assert run.to_dict()["rows"][0]["answer"] == answer


# ---- rescore: rows that no longer match the question set -------------------------------------------------


def test_a_gone_question_is_named_once_however_many_arms_and_reps_held_it(
    questions: list[Question], world: World
) -> None:
    kept, _ = _answerable(questions, world, "scalar")
    rows = [
        _row(qid, {"kind": "refuse"}, arm=arm, rep=rep)
        for rep in range(3)
        for arm in ("sql", "metrics")
        for qid in ("zz_gone", kept.id, "aa_gone")
    ]
    run, dropped = rescore(_recording(rows), questions, world)
    assert dropped == ["aa_gone", "zz_gone"]
    assert len(run.rows) == 6 and {row.question.id for row in run.rows} == {kept.id}


def test_a_run_whose_every_question_is_gone_is_empty_and_names_them_all(
    questions: list[Question], world: World
) -> None:
    recorded = _recording(
        [_row("gone_b", {"kind": "refuse"}), _row("gone_a", {"kind": "answer", "value": 1})]
    )
    run, dropped = rescore(recorded, questions, world)
    assert run.rows == [] and dropped == ["gone_a", "gone_b"]
    assert run.arms == [] and run.to_dict()["summary"] == {}


def test_questions_new_since_the_recording_are_not_invented(questions: list[Question], world: World) -> None:
    """The reverse case: today's set holds questions the recording never asked. Nothing was answered for
    them, so the re-scored run holds only the recorded rows, and nothing is reported as dropped."""
    question, want = _answerable(questions, world, "scalar")
    run, dropped = rescore(
        _recording([_row(question.id, _right(question, want).to_dict())]), questions, world
    )
    assert dropped == [] and [row.question.id for row in run.rows] == [question.id]
    assert run.summary("sql").questions == 1


def test_a_question_set_narrowed_to_one_question_drops_the_rest(
    questions: list[Question], world: World
) -> None:
    first, second = questions[0], questions[1]
    recorded = _recording([_row(first.id, {"kind": "refuse"}), _row(second.id, {"kind": "refuse"})])
    run, dropped = rescore(recorded, [second], world)
    assert dropped == [first.id] and [row.question.id for row in run.rows] == [second.id]


def test_an_empty_recorded_run_rescores_to_an_empty_run(questions: list[Question], world: World) -> None:
    run, dropped = rescore({"planner": "model:x", "rows": []}, questions, world)
    assert (run.rows, dropped, run.model, run.started) == ([], [], "", "")
    assert run.to_dict()["rows"] == []


# ---- rescore: what is carried over -----------------------------------------------------------------------


def test_order_arm_rep_calls_and_the_head_are_carried_over(questions: list[Question], world: World) -> None:
    a, b = questions[2], questions[0]
    calls = [{"name": "run_query", "arguments": {"sql": "SELECT 1"}, "error": ""}]
    rows = [
        _row(a.id, {"kind": "refuse"}, arm="metrics", rep=2, calls=calls),
        _row(b.id, {"kind": "refuse"}, arm="sql", rep=0),
        _row(a.id, {"kind": "clarify"}, arm="sql", rep=1),
    ]
    run, _ = rescore(_recording(rows, planner="model:y", model="m-1", started="2026-01-02"), questions, world)
    assert [(r.question.id, r.arm, r.rep) for r in run.rows] == [
        (a.id, "metrics", 2),
        (b.id, "sql", 0),
        (a.id, "sql", 1),
    ]
    assert run.rows[0].calls == calls and run.rows[1].calls == []
    assert (run.planner, run.model, run.started) == ("model:y", "m-1", "2026-01-02")
    assert run.arms == ["metrics", "sql"]


def test_the_head_is_restamped_with_todays_seed_and_date(questions: list[Question], world: World) -> None:
    """The recording's own seed, date and summary are what it was scored against then; the re-scored run
    states what it is scored against now, and its summary is recomputed from its rows."""
    question = questions[0]
    recorded = _recording(
        [_row(question.id, {"kind": "refuse"})],
        seed=1,
        today="1999-01-01",
        summary={"sql": {"questions": 99}},
    )
    head = rescore(recorded, questions, world)[0].to_dict()
    assert (head["seed"], head["today"]) == (SEED, TODAY.isoformat())
    assert head["summary"]["sql"]["questions"] == 1


def test_the_truth_is_computed_once_per_question(
    questions: list[Question], world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    seen: list[str] = []

    def counting(question: Question, w: World) -> Expected | None:
        seen.append(question.id)
        return expected(question, w)

    monkeypatch.setattr(runner, "expected", counting)
    a, b = questions[0], questions[1]
    rows = [
        _row(q.id, {"kind": "refuse"}, arm=arm, rep=rep)
        for q in (a, b)
        for arm in ("sql", "metrics")
        for rep in range(3)
    ]
    rescore(_recording(rows + [_row("gone", {"kind": "refuse"})]), questions, world)
    assert sorted(seen) == sorted([a.id, b.id])


def test_rescoring_does_not_change_the_recording(questions: list[Question], world: World) -> None:
    import copy

    question, want = _answerable(questions, world, "scalar")
    recorded = _recording(
        [_row(question.id, _right(question, want).to_dict(), calls=[]), _row("gone", {"kind": "refuse"})]
    )
    before = copy.deepcopy(recorded)
    run, _ = rescore(recorded, questions, world)
    run.rows[0].answer.caveats.append("x")
    run.rows[0].answer.usage["turns"] = 1
    assert recorded == before


# ---- rescore: malformed rows -----------------------------------------------------------------------------


@pytest.mark.parametrize("missing", ["id", "arm", "rep", "answer"])
def test_a_row_missing_a_required_field_is_an_error_not_a_skipped_row(
    questions: list[Question], world: World, missing: str
) -> None:
    """A partial row must not vanish from the run: the run would then cover fewer questions silently."""
    row = _row(questions[0].id, {"kind": "refuse"})
    del row[missing]
    with pytest.raises(KeyError):
        rescore(_recording([row]), questions, world)


def test_a_recording_with_no_planner_or_rows_is_an_error(questions: list[Question], world: World) -> None:
    with pytest.raises(KeyError):
        rescore({"rows": []}, questions, world)
    with pytest.raises(KeyError):
        rescore({"planner": "p"}, questions, world)


# ---- rescore: idempotence ---------------------------------------------------------------------------------


def test_rescoring_a_rescored_run_gives_the_same_run(questions: list[Question], world: World) -> None:
    trap = _trap(questions)
    scalar, want = _answerable(questions, world, "scalar")
    rows_q, rows_want = _rows_question(questions, world)
    assert want.value is not None
    rows = [
        _row(scalar.id, AgentAnswer("answer", value=want.value * (1 + 1e-12) + 1e-13).to_dict()),
        _row(scalar.id, AgentAnswer("answer", value=want.value * 2).to_dict(), arm="metrics"),
        _row(rows_q.id, _right(rows_q, rows_want).to_dict(), rep=1),
        _row(trap.id, {"kind": "refuse", "reason": "no (version 26.1 (official build))"}),
        _row("gone", {"kind": "refuse"}),
    ]
    once = slim(rescore(_recording(rows), questions, world)[0])
    twice_run, dropped = rescore(once, questions, world)
    assert dropped == []
    assert slim(twice_run) == once


def test_a_fresh_recording_rescores_to_itself(questions: list[Question], world: World) -> None:
    """A run just recorded by today's code, against today's truth, holds nothing a re-score could change:
    its kept detail must describe the answer it keeps."""
    from omw.eval.runner import Row, Run
    from omw.eval.scoring import score

    question, want = _answerable(questions, world, "scalar")
    assert want.value is not None
    answer = AgentAnswer("answer", value=want.value * 1.2345678901234567)
    result = score(question, want, answer)
    assert result.outcome == "wrong_number"
    fresh = slim(Run("model:x", [Row(question, "sql", 0, answer, want, result, [])]))
    again, _ = rescore(fresh, questions, world)
    assert slim(again)["rows"] == fresh["rows"]


def test_a_fresh_recording_of_every_kind_of_answer_rescores_to_itself_summary_and_all(
    questions: list[Question], world: World
) -> None:
    """slim scores a rounded answer again; the summary it writes counts the outcomes it keeps, and an error
    row whose reason named the server keeps a reason and a detail with no server in them."""
    from omw.eval.runner import Row, Run
    from omw.eval.scoring import score

    scalar, want = _answerable(questions, world, "scalar")
    rows_q, rows_want = _rows_question(questions, world)
    trap = _trap(questions)
    assert want.value is not None and rows_want.rows is not None
    long_rows = [
        (label, None if value is None else value * 1.0000000000001) for label, value in rows_want.rows
    ]
    answers = [
        (scalar, want, AgentAnswer("answer", value=want.value * 3.141592653589793)),
        (scalar, want, AgentAnswer("answer", value=want.value * (1 + 1e-13))),
        (rows_q, rows_want, AgentAnswer("answer", rows=long_rows)),
        (trap, expected(trap, world), AgentAnswer("error", reason="boom (version 26.1.1 (official build))")),
    ]
    run = Run(
        "model:x",
        [Row(q, "sql", rep, a, w, score(q, w, a), []) for rep, (q, w, a) in enumerate(answers)],
    )
    fresh = slim(run)
    assert "version" not in fresh["rows"][3]["answer"]["reason"] + fresh["rows"][3]["detail"]
    again, dropped = rescore(fresh, questions, world)
    assert dropped == []
    assert slim(again) == fresh
