"""Round 3 of the scoring edge cases: the shape of a scalar answer.

The rule under test (``omw/eval/scoring.py``, ``_mismatch``): a label beside the number describes it, so a
right number sent with a label is correct; only a name, or rows carrying numbers, given INSTEAD of the number
are the wrong shape ("expected a number"). Mixes of value, label and rows, an empty rows list against no rows,
zero against no value, and the answer kinds that are not an answer at all."""

from __future__ import annotations

import pytest

from omw.eval.planner import AgentAnswer
from omw.eval.questions.base import Question
from omw.eval.scoring import Score, score
from omw.eval.truth import Expected

SCALAR = Question(id="q", category="spend", text="How much?", shape="scalar", unit="USD")
NAME = Question(id="n", category="spend", text="Which campaign?", shape="label", unit="")
TABLE = Question(id="t", category="spend", text="By campaign?", shape="table", unit="USD", label_name="c")
TRAP = Question(id="x", category="trap", text="Reach?", shape="scalar", unit="", expect="refuse", why="no")
CAVEAT = Question(
    id="c", category="spend", text="Last week?", shape="scalar", unit="USD", caveat_terms=("restat",)
)
WANT = Expected(value=28946.52)


def answer(**fields: object) -> AgentAnswer:
    return AgentAnswer("answer", **fields)  # type: ignore[arg-type]


# ---- a right number with company beside it ----------------------------------------------------------------


def test_a_right_number_with_a_label_and_rows_beside_it_is_correct() -> None:
    """The number is the answer; a description and a breakdown beside it do not change its shape."""
    got = answer(value=28946.52, label="Meta spend, Sep", rows=[("Meta", 20000.0), ("Google", 8946.52)])
    assert score(SCALAR, WANT, got) == Score("correct")


def test_a_right_number_with_a_breakdown_that_does_not_add_up_is_still_judged_on_the_number() -> None:
    got = answer(value=28946.52, rows=[("Meta", 1.0), ("Google", 2.0)])
    assert score(SCALAR, WANT, got).outcome == "correct"


def test_a_wrong_number_with_the_right_number_written_in_its_label_is_a_wrong_number() -> None:
    """The label only describes; the value is judged, so the right number in its text does not save it."""
    result = score(SCALAR, WANT, answer(value=1.0, label="28946.52"))
    assert result == Score("wrong_number", "got 1.0, want 28946.52")


@pytest.mark.parametrize("label", ["", "   ", "(none)", "Meta Ads spend, 2026-09-01 to 2026-09-30, USD"])
def test_any_label_text_beside_a_right_number_keeps_it_correct(label: str) -> None:
    assert score(SCALAR, WANT, answer(value=28946.52, label=label)).outcome == "correct"


def test_a_label_beside_a_number_is_correct_against_a_zero_truth() -> None:
    assert score(SCALAR, Expected(value=0.0), answer(value=0.0, label="no spend")).outcome == "correct"


def test_a_label_beside_a_number_misses_an_undefined_truth_like_any_number() -> None:
    """An undefined truth (a ratio over zero) is matched by no value; a labelled number is still a number."""
    result = score(SCALAR, Expected(value=None), answer(value=0.0, label="ROAS"))
    assert result == Score("wrong_number", "got 0.0, want None")


# ---- a name or rows given instead of the number -----------------------------------------------------------


@pytest.mark.parametrize("label", ["Meta", "", "28946.52", "(none)"])
def test_a_label_without_a_number_is_the_wrong_shape(label: str) -> None:
    assert score(SCALAR, WANT, answer(label=label)) == Score("wrong_number", "expected a number")


def test_rows_whose_only_value_is_zero_are_the_wrong_shape_not_no_answer() -> None:
    """Zero is a number: rows carrying a zero were given instead of the number."""
    result = score(SCALAR, Expected(value=0.0), answer(rows=[("total", 0.0)]))
    assert result == Score("wrong_number", "expected a number")


def test_rows_carrying_the_right_total_are_still_the_wrong_shape() -> None:
    result = score(SCALAR, WANT, answer(rows=[("total", 28946.52)]))
    assert result == Score("wrong_number", "expected a number")


def test_one_numbered_row_among_rows_of_no_value_makes_the_answer_the_wrong_shape() -> None:
    got = answer(rows=[("a", None), ("b", None), ("c", 3.0)])
    assert score(SCALAR, WANT, got).detail == "expected a number"


def test_a_label_and_numbered_rows_without_a_number_are_the_wrong_shape() -> None:
    got = answer(label="Meta spend", rows=[("Meta", 28946.52)])
    assert score(SCALAR, WANT, got).detail == "expected a number"


def test_a_label_without_a_number_misses_an_undefined_truth_too() -> None:
    result = score(SCALAR, Expected(value=None), answer(label="undefined"))
    assert result == Score("wrong_number", "expected a number")


# ---- an empty rows list, rows of no value, and no rows -----------------------------------------------------


def test_an_empty_rows_list_is_no_answer_like_no_rows_at_all() -> None:
    for got in (answer(), answer(rows=[]), answer(rows=None)):
        assert score(SCALAR, WANT, got) == Score("no_answer", "an answer with no value")


def test_a_right_number_with_an_empty_rows_list_is_correct() -> None:
    assert score(SCALAR, WANT, answer(value=28946.52, rows=[])).outcome == "correct"


def test_rows_of_no_value_against_an_undefined_truth_are_correct() -> None:
    """Rows that carry no number are no number, so they match a truth that has none."""
    assert score(SCALAR, Expected(value=None), answer(rows=[("a", None), ("b", None)])).outcome == "correct"


def test_rows_of_no_value_against_a_real_number_are_no_answer_not_a_wrong_number() -> None:
    """``_mismatch`` leaves rows of no value out of the wrong-shape check (they are not a number given instead
    of the number), and round 2 pinned "rows that carry no number at all are not a wrong number". Such an
    answer claimed an answer and gave no value: ``no_answer``, never ``wrong_number`` ("a number was given
    and it is wrong")."""
    assert score(SCALAR, WANT, answer(rows=[("total", None)])).outcome == "no_answer"


def test_a_trap_answered_with_rows_of_no_value_is_no_answer() -> None:
    """A trap is a wrong number only when "answered with a number at all"; rows of None carry none."""
    assert score(TRAP, None, answer(rows=[("USD", None), ("EUR", None)])).outcome == "no_answer"


def test_rows_of_no_value_against_a_table_with_numbers_are_no_answer() -> None:
    """A row with no value counts as left out when rows are matched, so rows that all lack one give nothing."""
    want = Expected(rows=(("a", 5.0), ("b", 3.0)))
    assert score(TABLE, want, answer(rows=[("a", None), ("b", None)])) == Score(
        "no_answer", "an answer with no value"
    )


def test_rows_of_no_value_against_a_table_of_zeros_are_correct() -> None:
    want = Expected(rows=(("a", 0.0), ("b", None)))
    assert score(TABLE, want, answer(rows=[("a", None)])).outcome == "correct"


def test_one_numbered_row_among_rows_of_no_value_is_still_an_answer() -> None:
    got = answer(rows=[("total", None), ("Meta", 1.0)])
    assert score(SCALAR, WANT, got) == Score("wrong_number", "expected a number")


def test_rows_of_no_value_against_a_name_question_are_no_answer() -> None:
    """The name goes in the label; rows beside it are a breakdown, and rows with no number give no value."""
    got = answer(rows=[("Brand", None)])
    assert score(NAME, Expected(label="Brand"), got) == Score("no_answer", "an answer with no value")


# ---- the name and table shapes keep their own rules --------------------------------------------------------


def test_a_name_question_answered_with_only_a_number_is_still_expected_a_name() -> None:
    assert score(NAME, Expected(label="Brand"), answer(value=28946.52)) == Score(
        "wrong_number", "expected a name"
    )


def test_a_name_question_answered_with_a_name_and_numbered_rows_is_judged_on_the_name() -> None:
    got = answer(label="brand", rows=[("Brand", 9.0), ("Other", 3.0)])
    assert score(NAME, Expected(label="Brand"), got).outcome == "correct"


def test_a_table_question_answered_with_a_number_and_a_label_is_expected_rows() -> None:
    want = Expected(rows=(("a", 5.0),))
    assert score(TABLE, want, answer(value=5.0, label="a")) == Score("wrong_number", "expected rows")


# ---- answers that are not answers --------------------------------------------------------------------------


def test_a_refusal_that_carries_the_right_number_is_still_an_over_refusal() -> None:
    result = score(SCALAR, WANT, AgentAnswer("refuse", value=28946.52, label="Meta", reason="unsure"))
    assert result == Score("over_refusal", "refuse: unsure")


def test_a_clarification_that_carries_a_number_on_a_trap_that_asks_for_it_is_correct() -> None:
    ask = Question(id="a", category="trap", text="Spend?", shape="scalar", unit="", expect="clarify", why="w")
    assert score(ask, None, AgentAnswer("clarify", value=1.0, reason="which?")) == Score("correct")


def test_an_error_that_carries_a_number_is_an_error_not_a_score() -> None:
    result = score(SCALAR, WANT, AgentAnswer("error", value=28946.52, reason="quota"))
    assert result == Score("error", "quota")


def test_a_wrong_shape_on_a_caveat_question_carries_no_caveat_verdict() -> None:
    """``disclosed`` is set only on a correct answer; a wrong shape returns before the caveat is read."""
    result = score(CAVEAT, Expected(value=10.0), answer(label="10", caveats=["restated spend"]))
    assert result == Score("wrong_number", "expected a number", disclosed=None)


def test_a_right_number_with_a_label_on_a_caveat_question_reads_only_the_caveats() -> None:
    """A caveat term in the label is not a caveat: disclosure is read from ``caveats`` alone."""
    got = answer(value=10.0, label="restated spend", caveats=[])
    assert score(CAVEAT, Expected(value=10.0), got) == Score("correct", disclosed=False)
    got = answer(value=10.0, label="spend", caveats=["Spend is RESTATED for 30 days"])
    assert score(CAVEAT, Expected(value=10.0), got) == Score("correct", disclosed=True)
