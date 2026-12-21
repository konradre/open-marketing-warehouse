"""Round 3 of the scoring edge cases: the number itself, and the path from a model's submission to a score.

Zero against no value, negative zero, NaN and infinity, the 0.5% tolerance at its boundary on both sides,
percent against ratio, money rounded to cents, very large totals, and numeric text sent through
``parse_submission`` (the model planner's reader) beside a label."""

from __future__ import annotations

import math
from decimal import Decimal
from typing import Any

import pytest

from omw.eval.model_planner import parse_submission
from omw.eval.planner import AgentAnswer
from omw.eval.questions.base import Question
from omw.eval.scoring import Score, score
from omw.eval.truth import Expected, change

SCALAR = Question(id="q", category="spend", text="How much?", shape="scalar", unit="USD")
PERCENT = Question(id="p", category="search", text="CTR?", shape="scalar", unit="percent")
RATIO = Question(id="r", category="spend", text="ROAS?", shape="scalar", unit="ratio")


def answer(**fields: object) -> AgentAnswer:
    return AgentAnswer("answer", **fields)  # type: ignore[arg-type]


def outcome(question: Question, want: float | None, **fields: object) -> str:
    return score(question, Expected(value=want), answer(**fields)).outcome


# ---- zero, negative zero and no value ---------------------------------------------------------------------


def test_negative_zero_with_a_label_matches_a_zero_truth() -> None:
    assert outcome(SCALAR, 0.0, value=-0.0, label="spend") == "correct"
    assert outcome(SCALAR, -0.0, value=0.0) == "correct"


def test_float_noise_around_zero_is_zero_but_a_cent_is_not() -> None:
    assert outcome(SCALAR, 0.0, value=1e-10) == "correct"
    assert outcome(SCALAR, 0.0, value=-1e-10) == "correct"
    assert outcome(SCALAR, 0.0, value=0.01) == "wrong_number"


def test_no_value_against_a_zero_truth_is_no_answer_not_a_match() -> None:
    """Zero is a value: an answer that leaves it out has not given it."""
    assert score(SCALAR, Expected(value=0.0), answer()) == Score("no_answer", "an answer with no value")


def test_a_zero_with_a_label_against_an_undefined_truth_is_a_wrong_number() -> None:
    assert outcome(RATIO, None, value=0.0, label="ROAS with no spend") == "wrong_number"


# ---- NaN and infinity -------------------------------------------------------------------------------------


def test_nan_beside_a_label_is_a_wrong_number_never_correct() -> None:
    assert outcome(SCALAR, 5.0, value=math.nan, label="spend") == "wrong_number"


def test_nan_does_not_match_an_undefined_truth() -> None:
    """Scoring takes the answer as given: NaN is a float, not "no value" (the planners read NaN as None
    before scoring; the scorer itself must not call NaN right)."""
    assert outcome(RATIO, None, value=math.nan) == "wrong_number"


@pytest.mark.parametrize("bad", [math.inf, -math.inf])
def test_an_infinite_answer_with_a_label_is_a_wrong_number(bad: float) -> None:
    assert outcome(SCALAR, 1e300, value=bad, label="spend") == "wrong_number"


# ---- the tolerance at its boundary -----------------------------------------------------------------------


@pytest.mark.parametrize(
    ("got", "verdict"),
    [(99.51, "correct"), (100.502, "correct"), (99.49, "wrong_number"), (100.503, "wrong_number")],
)
def test_half_a_percent_holds_on_both_sides_with_a_label_beside_the_number(got: float, verdict: str) -> None:
    """Relative to the larger number: 100.502 is within 0.5% of itself from 100, 99.49 is not of 100."""
    assert outcome(SCALAR, 100.0, value=got, label="spend") == verdict


def test_the_tolerance_scales_with_negative_numbers_and_never_crosses_the_sign() -> None:
    assert outcome(SCALAR, -100.0, value=-100.4) == "correct"
    assert outcome(SCALAR, -100.0, value=-99.4) == "wrong_number"
    assert outcome(SCALAR, 0.001, value=-0.001) == "wrong_number"


# ---- percent, ratio and money ------------------------------------------------------------------------------


def test_a_ratio_sent_for_a_percent_question_is_a_wrong_number() -> None:
    """A question's unit is part of it: ``percent`` truths are percent points, 12.5 not 0.125."""
    assert outcome(PERCENT, 12.5, value=0.125, label="CTR 12.5%") == "wrong_number"
    assert outcome(PERCENT, 12.5, value=12.5, label="12.5%") == "correct"


def test_a_percent_sent_for_a_ratio_question_is_a_wrong_number() -> None:
    assert outcome(RATIO, 3.2, value=320.0) == "wrong_number"


def test_a_percent_change_against_a_zero_base_is_undefined_and_matched_by_no_value() -> None:
    assert change(150.0, 0.0) is None
    assert outcome(PERCENT, change(150.0, 0.0)) == "correct"
    assert outcome(PERCENT, change(150.0, 100.0), value=50.0, label="up 50%") == "correct"
    assert outcome(PERCENT, change(150.0, 100.0), value=-50.0) == "wrong_number"


def test_a_money_total_rounded_to_cents_is_correct() -> None:
    assert outcome(SCALAR, 1234.5678, value=1234.57, label="USD") == "correct"
    assert outcome(SCALAR, 0.125, value=0.125) == "correct"


def test_a_small_amount_rounded_to_cents_beyond_half_a_percent_is_a_wrong_number() -> None:
    """Numbers match within 0.5% (eval/README.md, Scoring), and that is relative: a $0.126 cost per click
    rounded to $0.13 is 3% off. The question's text asks for the precision the scorer holds it to."""
    assert outcome(SCALAR, 0.126, value=0.13) == "wrong_number"


# ---- very large numbers -----------------------------------------------------------------------------------


def test_numbers_near_the_float_limit_match_within_the_tolerance() -> None:
    assert outcome(SCALAR, 1.7e308, value=1.7e308 * 1.004) == "correct"
    assert outcome(SCALAR, 1.7e308, value=1.7e308 * 0.99) == "wrong_number"


def test_integers_past_float_precision_still_match() -> None:
    assert outcome(SCALAR, float(2**63), value=float(2**63 + 1), label="events") == "correct"


# ---- a submission's numeric text, through the model planner's reader --------------------------------------


def submitted(**payload: Any) -> AgentAnswer:
    return parse_submission({"kind": "answer", **payload})


@pytest.mark.parametrize("value", ["28946.52", " 28946.52 ", "2.894652e4", Decimal("28946.52"), 28946.52])
def test_a_right_number_sent_as_text_with_a_label_is_correct(value: Any) -> None:
    got = submitted(value=value, label="Meta spend, Sep")
    assert score(SCALAR, Expected(value=28946.52), got) == Score("correct")


def test_a_number_given_as_a_label_alone_is_the_wrong_shape_not_read_as_the_number() -> None:
    got = submitted(label=28946)
    assert got.label == "28946" and got.value is None
    assert score(SCALAR, Expected(value=28946.0), got) == Score("wrong_number", "expected a number")


def test_negative_zero_sent_as_text_matches_a_zero_truth() -> None:
    assert score(SCALAR, Expected(value=0.0), submitted(value="-0", label="spend")).outcome == "correct"


def test_nan_sent_alone_is_no_value_and_scores_as_no_answer() -> None:
    assert score(SCALAR, Expected(value=5.0), submitted(value="NaN")).outcome == "no_answer"


def test_infinity_sent_for_a_ratio_over_zero_matches_the_undefined_truth() -> None:
    """A model that divides by zero spend sends Infinity; the truth (``ratio``) is undefined there."""
    assert score(RATIO, Expected(value=None), submitted(value="Infinity")).outcome == "correct"


@pytest.mark.parametrize("value", ["$28,946.52", "12.5%", "28946.52 USD", "n/a"])
def test_number_text_with_a_unit_or_separator_is_an_error_never_a_score(value: str) -> None:
    """Unreadable text is a malformed submission, so plumbing never reads as a wrong number."""
    got = submitted(value=value, label="spend")
    assert score(SCALAR, Expected(value=28946.52), got).outcome == "error"


def test_an_empty_rows_list_beside_a_label_is_dropped_and_the_label_alone_is_the_wrong_shape() -> None:
    got = submitted(rows=[], label="spend")
    assert got.rows is None
    assert score(SCALAR, Expected(value=1.0), got).detail == "expected a number"


def test_a_blank_label_beside_a_right_number_is_dropped_and_the_number_is_correct() -> None:
    got = submitted(value="1.0", label="  ")
    assert got.label is None
    assert score(SCALAR, Expected(value=1.0), got) == Score("correct")
