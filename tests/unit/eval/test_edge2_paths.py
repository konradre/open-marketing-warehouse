"""Round 2: scoring where it meets the pieces around it.

A model's ``submit_answer`` read by ``parse_submission`` and then scored (the path a real-model run takes),
caveat matching on the shipped questions, the eval calendar against the metric layer's own date
arithmetic (month ends, leap days, year ends), and a run that fails part-way and carries on."""

from __future__ import annotations

from datetime import date, timedelta

import pytest

from omw.eval.model_planner import parse_submission
from omw.eval.planner import AgentAnswer
from omw.eval.questions import all_questions
from omw.eval.questions.base import Question, Task
from omw.eval.report import _summary, headline
from omw.eval.runner import run_eval
from omw.eval.scoring import score
from omw.eval.tools import Toolbox
from omw.eval.truth import Expected
from omw.eval.world import AUG, LAST_7, SEP, TODAY, YESTERDAY, Period, World
from omw.metrics.request import TimeRange, relative_range
from tests.unit.eval.conftest import FakeToolbox

NAME = Question(id="n", category="spend", text="Which campaign?", shape="label", unit="")
TABLE = Question(id="t", category="revenue", text="By campaign?", shape="table", unit="USD")
SCALAR = Question(id="q", category="spend", text="How much?", shape="scalar", unit="USD")


def by_id(question_id: str) -> Question:
    return {question.id: question for question in all_questions()}[question_id]


# ---- a model's submission, parsed and scored --------------------------------------------------------------


@pytest.mark.xfail(
    strict=True,
    reason="BUG: parse_submission turns a null row label into the text 'None', the bug 39c706b fixed for "
    "SQL results, so the blank row is scored missing",
)
def test_a_null_row_label_from_a_model_is_the_blank_label() -> None:
    submitted = parse_submission(
        {"kind": "answer", "rows": [{"label": None, "value": 4}, {"label": "Brand", "value": 1}]}
    )
    want = Expected(rows=(("(none)", 4.0), ("Brand", 1.0)))
    assert score(TABLE, want, submitted).outcome == "correct"


@pytest.mark.xfail(
    strict=True,
    reason="BUG: parse_submission drops an empty label to None, so a model naming the blank campaign is "
    "no_answer while a label of one space is correct",
)
def test_an_empty_label_from_a_model_names_the_blank_label_as_a_space_does() -> None:
    """Scoring reads an empty or blank label as ``(none)`` (round 1); the model path must agree."""
    want = Expected(label="(none)")
    assert score(NAME, want, parse_submission({"kind": "answer", "label": " "})).outcome == "correct"
    assert score(NAME, want, parse_submission({"kind": "answer", "label": ""})).outcome == "correct"


@pytest.mark.xfail(
    strict=True,
    reason="BUG: caveats sent as one string are split into single characters, so the caveat is lost",
)
def test_caveats_sent_as_one_string_are_one_caveat_or_an_error() -> None:
    """``parse_submission``: "anything malformed is an error, not a guess"."""
    submitted = parse_submission({"kind": "answer", "value": 1.0, "caveats": "restated"})
    assert submitted.kind == "error" or submitted.caveats == ["restated"]


@pytest.mark.xfail(
    strict=True,
    reason="BUG: rows sent as an object, not a list, are dropped silently and the answer scores "
    "no_answer instead of an error",
)
def test_rows_sent_as_an_object_are_an_error_not_an_empty_answer() -> None:
    submitted = parse_submission({"kind": "answer", "rows": {"label": "USD", "value": 5}})
    assert submitted.kind == "error"


def test_a_submitted_number_as_text_scores_like_the_number() -> None:
    submitted = parse_submission({"kind": "answer", "value": "1234.5"})
    assert score(SCALAR, Expected(value=1234.5), submitted).outcome == "correct"


@pytest.mark.parametrize("value", [True, float("nan"), float("inf"), "n/a", None])
def test_a_submitted_value_that_is_not_a_finite_number_is_no_answer(value: object) -> None:
    submitted = parse_submission({"kind": "answer", "value": value})
    assert submitted.value is None
    assert score(SCALAR, Expected(value=5.0), submitted).outcome == "no_answer"


def test_a_submission_of_an_unknown_kind_is_an_error_row_never_a_refusal() -> None:
    for kind in ("error", "ANSWER", None, 1):
        submitted = parse_submission({"kind": kind, "value": 1.0})
        assert score(SCALAR, Expected(value=1.0), submitted).outcome == "error"


def test_a_submitted_ranking_keeps_the_models_order() -> None:
    want = Expected(rows=(("a", 9.0), ("b", 5.0)), ordered=True)
    rows = [{"label": "b", "value": 5}, {"label": "a", "value": 9}]
    submitted = parse_submission({"kind": "answer", "rows": rows})
    assert score(TABLE, want, submitted).detail == "rows are in the wrong order"


# ---- caveats on the shipped questions ---------------------------------------------------------------------


@pytest.mark.xfail(
    strict=True,
    reason="BUG: caveat term '30' on google_conversions_l7 matches any date in September, so a caveat "
    "that only names the period is counted as disclosing the conversion lag",
)
def test_a_caveat_that_only_names_the_period_does_not_disclose_the_conversion_lag() -> None:
    question = by_id("google_conversions_l7")
    given = AgentAnswer("answer", value=1.0, caveats=["Covers 2026-09-24 to 2026-09-30."])
    assert score(question, Expected(value=1.0), given).disclosed is False


@pytest.mark.parametrize(
    "question", [q for q in all_questions() if q.caveat_terms and q.sql_caveat], ids=lambda q: q.id
)
def test_every_reference_caveat_discloses_its_own_question(question: Question) -> None:
    given = AgentAnswer("answer", value=1.0, caveats=[question.sql_caveat])
    assert score(question, Expected(value=1.0), given).disclosed is True


@pytest.mark.xfail(
    strict=True,
    reason="BUG: caveats are joined into one text before matching, so a term spread over two caveats "
    "counts as one caveat mentioning it",
)
def test_a_caveat_term_must_appear_inside_one_caveat() -> None:
    """``Question.caveat_terms``: a right answer must carry *a caveat* mentioning one of these."""
    question = Question(
        id="c", category="search", text="?", shape="scalar", unit="clicks", caveat_terms=("lower than",)
    )
    given = AgentAnswer("answer", value=1.0, caveats=["Clicks are lower", "than sessions in GA4"])
    assert score(question, Expected(value=1.0), given).disclosed is False


# ---- the eval calendar against the metric layer's ---------------------------------------------------------


def _range(period: Period) -> TimeRange:
    return TimeRange(start=period.start, end=period.end)


def test_the_named_ranges_on_today_are_the_periods_the_truth_uses() -> None:
    """``world``: "``last_30_days`` and ``last_month`` are both ``SEP``", and ``LAST_7`` is
    ``last_7_days`` on ``TODAY``. The metric arm resolves the names; the truth uses the periods."""
    assert relative_range("last_7_days", TODAY) == _range(LAST_7)
    assert relative_range("last_30_days", TODAY) == _range(SEP)
    assert relative_range("last_month", TODAY) == _range(SEP)
    assert relative_range("yesterday", TODAY) == _range(YESTERDAY)


def test_month_over_month_from_september_is_all_of_august() -> None:
    assert _range(SEP).shifted("month") == _range(AUG)


@pytest.mark.parametrize(
    "period",
    [
        SEP,
        LAST_7,
        Period(date(2028, 3, 1), date(2028, 3, 31)),  # the previous 31 days run through 29 February
        Period(date(2028, 2, 29), date(2028, 2, 29)),  # leap day alone
        Period(date(2027, 1, 1), date(2027, 1, 7)),  # across a year end
        Period(date(2026, 3, 29), date(2026, 3, 29)),  # a DST change day in Europe: dates have no hours
        Period(date(2026, 1, 1), date(2026, 12, 31)),
    ],
    ids=str,
)
def test_the_previous_period_of_the_truth_agrees_with_the_metric_layer(period: Period) -> None:
    previous = period.previous()
    assert _range(previous) == _range(period).shifted("previous_period")
    assert previous.days == period.days and previous.end == period.start - timedelta(days=1)


def test_a_leap_february_has_29_days_and_its_last_day_is_inside_it() -> None:
    february = Period(date(2028, 2, 1), date(2028, 2, 29))
    assert february.days == 29 and date(2028, 2, 29) in february and date(2028, 3, 1) not in february
    assert february.sql() == "date BETWEEN '2028-02-01' AND '2028-02-29'"


def test_a_period_holds_both_its_ends_and_nothing_that_is_not_a_date() -> None:
    assert SEP.start in SEP and SEP.end in SEP
    assert SEP.start - timedelta(days=1) not in SEP and SEP.end + timedelta(days=1) not in SEP
    assert "2026-09-15" not in SEP and None not in SEP


# ---- a run that fails part-way and carries on --------------------------------------------------------------


class _FlakyOnce:
    """Fails the first time it sees one question, then answers everything with the same number."""

    name = "flaky"

    def __init__(self, fail_on: str) -> None:
        self.fail_on = fail_on
        self.failed = False

    def solve(self, task: Task, toolbox: Toolbox) -> AgentAnswer:
        if task.id == self.fail_on and not self.failed:
            self.failed = True
            raise TimeoutError("model call timed out")
        return AgentAnswer("answer", value=5.0)


def _question(question_id: str, **fields: object) -> Question:
    base: dict[str, object] = {"id": question_id, "category": "spend", "text": "?", "shape": "scalar"}
    return Question(**(base | {"unit": "USD"} | fields))  # type: ignore[arg-type]


def test_a_failure_mid_run_is_one_error_row_and_the_rest_are_scored(world: World) -> None:
    first, second = _question("a", truth=lambda w: 5.0), _question("b", truth=lambda w: 6.0)
    boxes = [FakeToolbox("sql"), FakeToolbox("metrics")]
    run = run_eval(_FlakyOnce("a"), boxes, [first, second], world, reps=2, stamp=False)
    outcomes = [(row.arm, row.question.id, row.rep, row.score.outcome) for row in run.rows]
    assert outcomes == [
        ("sql", "a", 0, "error"),
        ("sql", "a", 1, "correct"),
        ("sql", "b", 0, "wrong_number"),
        ("sql", "b", 1, "wrong_number"),
        ("metrics", "a", 0, "correct"),
        ("metrics", "a", 1, "correct"),
        ("metrics", "b", 0, "wrong_number"),
        ("metrics", "b", 1, "wrong_number"),
    ]
    sql = run.summary("sql")
    assert (sql.questions, sql.errors, sql.answerable) == (4, 1, 3)
    assert (sql.correct_answers, sql.wrong_numbers) == (1, 2)


def test_the_report_recomputes_a_part_failed_run_to_the_runs_own_summary(world: World) -> None:
    first, second = _question("a", truth=lambda w: 5.0), _question("b", truth=lambda w: 6.0)
    run = run_eval(_FlakyOnce("a"), [FakeToolbox("sql")], [first, second], world, reps=2, stamp=False)
    payload = run.to_dict()
    assert _summary(payload["rows"]).to_dict() == payload["summary"]["sql"]
    assert "| 1 |" in headline([payload])


def test_two_identical_runs_give_identical_records(world: World) -> None:
    questions = [_question("a", truth=lambda w: 5.0), _question("b", truth=lambda w: None)]

    def once() -> dict[str, object]:
        return run_eval(_FlakyOnce("none"), [FakeToolbox("sql")], questions, world, stamp=False).to_dict()

    assert once() == once()
