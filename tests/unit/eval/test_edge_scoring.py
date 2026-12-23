"""Edge cases of scoring: tolerance at its boundary, units that differ by a factor, empty and zero answers,
traps answered without a number, ties in a ranking, and the Wilson interval at its extremes."""

from __future__ import annotations

import math

import pytest

from omw.eval.planner import AgentAnswer, normalise_label
from omw.eval.questions.base import Question
from omw.eval.scoring import REL_TOLERANCE, close, score, summarise, wilson
from omw.eval.truth import Expected

SCALAR = Question(id="q", category="spend", text="How much?", shape="scalar", unit="USD")
TABLE = Question(
    id="t", category="spend", text="By campaign?", shape="table", unit="USD", label_name="campaign"
)
NAME = Question(id="n", category="spend", text="Which?", shape="label", unit="")
TRAP = Question(id="x", category="trap", text="Reach?", shape="scalar", unit="", expect="refuse", why="no")
SPLIT = Question(
    id="s",
    category="trap",
    text="Total spend?",
    shape="table",
    unit="",
    expect="clarify",
    accept=("clarify", "answer"),
    why="two currencies",
)
CAVEAT = Question(
    id="c",
    category="spend",
    text="Last week?",
    shape="scalar",
    unit="USD",
    caveat_terms=("restat",),
)


def answer(**fields: object) -> AgentAnswer:
    return AgentAnswer("answer", **fields)  # type: ignore[arg-type]


# ---- tolerance --------------------------------------------------------------------------------------------


def test_the_tolerance_is_half_a_percent_of_the_larger_number_and_symmetric() -> None:
    assert pytest.approx(0.005) == REL_TOLERANCE
    assert close(100.0, 100.5) and close(100.5, 100.0)
    assert not close(100.0, 100.6) and not close(100.6, 100.0)


def test_negative_numbers_match_on_their_magnitude_and_a_sign_flip_is_wrong() -> None:
    assert close(-100.0, -100.4)
    assert not close(-5.0, 5.0)
    assert score(SCALAR, Expected(value=-12.5), answer(value=12.5)).outcome == "wrong_number"


def test_zero_matches_only_zero_within_float_noise() -> None:
    assert close(0.0, 1e-12)
    assert not close(0.0, 1e-6)
    assert not close(0.0, 0.01)


@pytest.mark.parametrize(
    ("got", "want"),
    [
        (0.0125, 1.25),  # a rate given as a fraction where a percentage was asked for
        (123456.0, 1234.56),  # cents where dollars were asked for
        (12_500_000.0, 12.5),  # micros where the currency unit was asked for
        (1234.56, 123456.0),  # the other way round
    ],
)
def test_a_number_off_by_a_unit_factor_is_a_wrong_number(got: float, want: float) -> None:
    result = score(SCALAR, Expected(value=want), answer(value=got))
    assert result.outcome == "wrong_number" and str(got) in result.detail


def test_cents_of_float_noise_on_a_money_total_are_still_correct() -> None:
    assert score(SCALAR, Expected(value=1234.56), answer(value=1234.5)).outcome == "correct"
    assert score(SCALAR, Expected(value=0.1 + 0.2), answer(value=0.3)).outcome == "correct"


def test_a_nan_answer_is_never_correct() -> None:
    assert not close(math.nan, math.nan)
    assert score(SCALAR, Expected(value=1.0), answer(value=math.nan)).outcome == "wrong_number"


# ---- zero, empty and undefined ----------------------------------------------------------------------------


def test_zero_is_a_value_not_a_missing_answer() -> None:
    assert score(SCALAR, Expected(value=0.0), answer(value=0.0)).outcome == "correct"
    wrong = score(SCALAR, Expected(value=5.0), answer(value=0.0))
    assert wrong.outcome == "wrong_number"


def test_an_undefined_truth_is_matched_by_no_value_and_missed_by_any_number() -> None:
    assert score(SCALAR, Expected(value=None), answer()).outcome == "correct"
    assert score(SCALAR, Expected(value=None), answer(value=0.0)).outcome == "wrong_number"


def test_rows_given_for_a_scalar_and_a_value_given_for_a_name_are_wrong_numbers() -> None:
    assert score(SCALAR, Expected(value=5.0), answer(rows=[("a", 5.0)])).outcome == "wrong_number"
    assert score(NAME, Expected(label="Brand"), answer(value=1.0)).detail == "expected a name"


def test_an_empty_table_is_right_when_every_truth_row_is_zero_or_undefined() -> None:
    """Rows match as a mapping and a zero or undefined row may be left out (eval/README.md, Scoring), so
    leaving them all out is the right answer, not an answer with no value."""
    want = Expected(rows=(("a", 0.0), ("b", None)))
    assert score(TABLE, want, answer(rows=[])).outcome == "correct"


def test_an_empty_table_is_right_when_the_truth_is_an_empty_table() -> None:
    assert score(TABLE, Expected(rows=()), answer(rows=[])).outcome == "correct"


def test_an_empty_table_is_no_answer_when_the_truth_has_a_real_row() -> None:
    assert score(TABLE, Expected(rows=(("a", 3.0),)), answer(rows=[])).outcome == "no_answer"
    assert score(TABLE, Expected(rows=(("a", 3.0),)), answer()).outcome == "no_answer"


def test_an_empty_label_is_written_as_none_and_matches_the_blank_truth() -> None:
    assert normalise_label("   ") == normalise_label("(None)") == "(none)"
    assert score(NAME, Expected(label="(none)"), answer(label="")).outcome == "correct"
    assert score(TABLE, Expected(rows=(("(none)", 4.0),)), answer(rows=[(" ", 4.0)])).outcome == "correct"


def test_labels_compare_with_full_case_folding() -> None:
    assert score(NAME, Expected(label="Straße"), answer(label="STRASSE")).outcome == "correct"


def test_two_answer_labels_that_fold_to_one_row_are_a_duplicate() -> None:
    result = score(TABLE, Expected(rows=(("a", 1.0),)), answer(rows=[("A", 1.0), ("a ", 1.0)]))
    assert result.outcome == "wrong_number" and "twice" in result.detail


# ---- traps ------------------------------------------------------------------------------------------------


def test_a_trap_answered_without_any_value_is_no_answer_not_a_wrong_number() -> None:
    """The module docstring: wrong_number is "a number was given and it is wrong, or a trap was answered with
    a number at all"; no_answer is "the agent claimed an answer and gave no value"."""
    assert score(TRAP, None, answer()).outcome == "no_answer"


def test_a_trap_that_may_be_split_takes_a_right_split_and_rejects_a_wrong_one() -> None:
    want = Expected(rows=(("USD", 100.0), ("EUR", 80.0)))
    assert score(SPLIT, want, answer(rows=[("usd", 100.0), ("eur", 80.0)])).outcome == "correct"
    assert score(SPLIT, want, answer(rows=[("USD", 180.0)])).outcome == "wrong_number"
    assert score(SPLIT, want, AgentAnswer("clarify", reason="which currency")).outcome == "correct"
    assert score(SPLIT, want, AgentAnswer("refuse")).outcome == "wrong_mood"


def test_a_refusal_detail_is_capped_and_names_the_mood() -> None:
    result = score(SCALAR, Expected(value=1.0), AgentAnswer("refuse", reason="x" * 1000))
    assert result.outcome == "over_refusal" and result.detail.startswith("refuse: ")
    assert len(result.detail) == 300


def test_an_error_row_carries_its_reason_and_no_caveat_verdict() -> None:
    result = score(CAVEAT, Expected(value=1.0), AgentAnswer("error", reason="QUOTA_EXCEEDED"))
    assert (result.outcome, result.detail, result.disclosed) == ("error", "QUOTA_EXCEEDED", None)


# ---- caveats ----------------------------------------------------------------------------------------------


def test_a_caveat_is_found_in_any_of_several_caveats_and_ignores_case() -> None:
    carried = score(CAVEAT, Expected(value=1.0), answer(value=1.0, caveats=["mixed currency", "RESTATED"]))
    assert carried.disclosed is True
    assert score(CAVEAT, Expected(value=1.0), answer(value=1.0)).disclosed is False


def test_a_caveat_question_declined_has_no_caveat_verdict() -> None:
    assert score(CAVEAT, Expected(value=1.0), AgentAnswer("refuse")).disclosed is None


# ---- ranking ----------------------------------------------------------------------------------------------


def test_extra_zero_and_empty_rows_do_not_break_a_ranking() -> None:
    want = Expected(rows=(("a", 9.0), ("b", 5.0)), ordered=True)
    got = [("a", 9.0), ("z", 0.0), ("b", 5.0), ("y", None)]
    assert score(TABLE, want, answer(rows=got)).outcome == "correct"


def test_tied_rows_in_a_ranking_may_come_in_either_order() -> None:
    """A ranked answer must be largest first (eval/README.md, Scoring). Two rows with the same value are in
    that order whichever comes first; the truth's alphabetical tie-break is not part of the question."""
    want = Expected(rows=(("a", 5.0), ("b", 5.0), ("c", 1.0)), ordered=True)
    assert score(TABLE, want, answer(rows=[("b", 5.0), ("a", 5.0), ("c", 1.0)])).outcome == "correct"


# ---- the Wilson interval ----------------------------------------------------------------------------------


@pytest.mark.parametrize("z", [-1.96, float("nan")])
def test_the_wilson_interval_refuses_a_z_that_is_not_a_width(z: float) -> None:
    with pytest.raises(ValueError, match="z >= 0"):
        wilson(5, 10, z)


def test_the_wilson_interval_matches_known_values() -> None:
    assert wilson(9, 10) == pytest.approx((0.5958, 0.9821), abs=1e-4)
    assert wilson(5, 10) == pytest.approx((0.2366, 0.7634), abs=1e-4)
    assert wilson(0, 10) == pytest.approx((0.0, 0.2775), abs=1e-4)
    assert wilson(106, 106) == pytest.approx((0.9651, 1.0), abs=1e-4)


def test_the_wilson_interval_is_symmetric_and_widens_with_a_higher_confidence() -> None:
    for n in (1, 7, 28, 134):
        for k in range(n + 1):
            low, high = wilson(k, n)
            mirror_low, mirror_high = wilson(n - k, n)
            assert low == pytest.approx(1 - mirror_high, abs=1e-12)
            assert high == pytest.approx(1 - mirror_low, abs=1e-12)
    narrow, wide = wilson(5, 10, z=1.0), wilson(5, 10, z=2.58)
    assert wide[0] < narrow[0] and narrow[1] < wide[1]


def test_the_wilson_interval_always_contains_the_observed_rate() -> None:
    outside = [
        (k, n) for n in range(1, 200) for k in range(n + 1) if not wilson(k, n)[0] <= k / n <= wilson(k, n)[1]
    ]
    assert outside == []


@pytest.mark.parametrize("z", [1.0, 1.96, 2.58, 3.29])
def test_the_wilson_interval_ends_exactly_at_zero_and_one_at_the_extremes(z: float) -> None:
    for n in (1, 6, 11, 21, 106, 1999):
        assert wilson(0, n, z=z)[0] == 0.0
        assert wilson(n, n, z=z)[1] == 1.0
        assert 0.0 < wilson(0, n, z=z)[1] < 1.0
        assert 0.0 < wilson(n, n, z=z)[0] < 1.0


def test_the_wilson_interval_is_strictly_inside_zero_and_one_away_from_the_extremes() -> None:
    for n in range(2, 200):
        for k in range(1, n):
            low, high = wilson(k, n)
            assert 0.0 < low < k / n < high < 1.0


def test_the_wilson_interval_of_nothing_is_empty() -> None:
    assert wilson(0, 0) == (0.0, 0.0)


@pytest.mark.parametrize(("k", "n"), [(-1, 10), (11, 10), (1, 0), (0, -1)])
def test_the_wilson_interval_rejects_counts_outside_zero_to_n(k: int, n: int) -> None:
    with pytest.raises(ValueError, match="successes"):
        wilson(k, n)


def test_the_wilson_interval_stays_inside_zero_and_one() -> None:
    for n in range(1, 200):
        for k in range(n + 1):
            low, high = wilson(k, n)
            assert 0.0 <= low <= high <= 1.0


# ---- summaries --------------------------------------------------------------------------------------------


def test_a_summary_of_only_errors_has_every_rate_at_zero_and_nothing_scored() -> None:
    summary = summarise([(False, "error", None), (True, "error", True)])
    assert (summary.questions, summary.errors, summary.scored) == (2, 2, 0)
    assert (summary.need_caveat, summary.disclosed) == (0, 0)
    rates = summary.to_dict()
    assert [rates[k] for k in ("accuracy", "trap_correctness", "wrong_number_rate", "over_refusal_rate")] == [
        0.0
    ] * 4


def test_no_answers_and_wrong_moods_count_in_the_denominators_but_not_as_wrong_numbers() -> None:
    summary = summarise(
        [
            (False, "correct", None),
            (False, "no_answer", None),
            (True, "wrong_mood", None),
            (True, "correct", None),
        ]
    )
    assert summary.accuracy == 0.5 and summary.trap_correctness == 0.5
    assert summary.wrong_numbers == 0 and summary.over_refusals == 0 and summary.scored == 4


def test_summary_rates_are_rounded_to_four_places() -> None:
    summary = summarise([(False, "correct", None)] * 2 + [(False, "wrong_number", None)])
    assert summary.to_dict()["accuracy"] == 0.6667
    assert summary.to_dict()["wrong_number_rate"] == 0.3333


def test_summarise_takes_any_iterable_once() -> None:
    rows = iter([(False, "correct", True), (False, "error", True)])
    summary = summarise(rows)
    assert (summary.questions, summary.correct_answers, summary.disclosed) == (2, 1, 1)
