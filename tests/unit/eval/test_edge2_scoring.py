"""Round 2 of the scoring edge cases: what round 1 did not reach.

Answers of the wrong shape against an undefined truth, rankings cut at a tie, ties inside float noise,
truth labels that fold to one, regressions of the round-1 fixes (empty tables, empty trap answers, tied
rankings), purity and idempotence of scoring, large and noisy money totals, repeats in a summary, and the
Wilson interval over large counts."""

from __future__ import annotations

import copy
import math
from decimal import Decimal

import pytest

from omw.eval.planner import AgentAnswer, number
from omw.eval.questions.base import Question
from omw.eval.scoring import Score, close, score, summarise, wilson
from omw.eval.truth import Expected, expected
from omw.eval.world import World

SCALAR = Question(id="q", category="spend", text="How much?", shape="scalar", unit="USD")
TABLE = Question(id="t", category="spend", text="By page?", shape="table", unit="clicks", label_name="page")
NAME = Question(id="n", category="spend", text="Which?", shape="label", unit="")
TRAP = Question(id="x", category="trap", text="Reach?", shape="scalar", unit="", expect="refuse", why="no")
SPLIT_NO_TRUTH = Question(
    id="s",
    category="trap",
    text="Total spend?",
    shape="table",
    unit="",
    expect="clarify",
    accept=("clarify", "answer"),
    why="two currencies",
)
NO_WORLD = World(seed=0)


def answer(**fields: object) -> AgentAnswer:
    return AgentAnswer("answer", **fields)  # type: ignore[arg-type]


def ranked(top: int, raw: dict[str, float]) -> tuple[Question, Expected]:
    question = Question(
        id="r",
        category="search",
        text="Top pages?",
        shape="table",
        unit="clicks",
        label_name="page",
        top=top,
        truth=lambda w: raw,
    )
    want = expected(question, NO_WORLD)
    assert want is not None
    return question, want


# ---- an undefined truth answered in the wrong shape -------------------------------------------------------


def test_a_name_given_where_an_undefined_number_was_asked_is_not_correct() -> None:
    """Round 1 pinned "an undefined truth is matched by no value and missed by any number" for a value. A
    name is not "no value": the answer claimed something the truth does not hold."""
    assert score(SCALAR, Expected(value=None), answer(label="Brand - Search")).outcome == "wrong_number"


def test_rows_of_numbers_given_where_an_undefined_number_was_asked_are_a_wrong_number() -> None:
    assert score(SCALAR, Expected(value=None), answer(rows=[("a", 5.0)])).outcome == "wrong_number"


def test_rows_of_no_value_where_an_undefined_number_was_asked_are_still_no_number() -> None:
    """The companion that passes today: rows that carry no number at all are not a wrong number."""
    assert score(SCALAR, Expected(value=None), answer(rows=[])).outcome == "correct"


# ---- rankings cut at a tie --------------------------------------------------------------------------------


def test_a_top_n_that_picks_the_other_row_tied_at_the_cut_is_correct() -> None:
    """``ORDER BY clicks DESC LIMIT 2`` may return either of two rows tied at the cut. Both are the two
    largest; the README asks for the top N largest first, not for a tie-break by label."""
    question, want = ranked(2, {"a": 5.0, "b": 3.0, "c": 3.0})
    assert score(question, want, answer(rows=[("a", 5.0), ("b", 3.0)])).outcome == "correct"
    assert score(question, want, answer(rows=[("a", 5.0), ("c", 3.0)])).outcome == "correct"


def test_a_top_n_that_reaches_below_the_cut_is_still_a_wrong_number() -> None:
    """Whatever the fix for ties at the cut, a row that is not among the N largest stays wrong."""
    question, want = ranked(2, {"a": 5.0, "b": 3.0, "c": 3.0, "d": 1.0})
    result = score(question, want, answer(rows=[("a", 5.0), ("d", 1.0)]))
    assert result.outcome == "wrong_number"


def test_a_row_tied_at_the_cut_but_for_float_noise_may_be_the_one_picked() -> None:
    """The truth's tie at the cut uses the scorer's tolerance: 0.1 + 0.2 and 0.3 are one value to both."""
    question, want = ranked(2, {"a": 10.0, "b": 0.1 + 0.2, "c": 0.3})
    assert [label for label, _ in want.tied] == ["c"]
    assert score(question, want, answer(rows=[("a", 10.0), ("c", 0.3)])).outcome == "correct"


def test_rows_tied_but_for_float_noise_may_come_in_either_order() -> None:
    """0.1 + 0.2 and 0.3 are the same money; the warehouse (exact decimals) ties them and may return
    either first. ``report._rounded`` exists for the same reason: summation order is noise."""
    want = Expected(rows=(("a", 0.1 + 0.2), ("b", 0.3)), ordered=True)
    assert score(TABLE, want, answer(rows=[("b", 0.3), ("a", 0.3)])).outcome == "correct"


def test_a_zero_row_the_truth_holds_is_placed_as_freely_as_one_it_does_not() -> None:
    """Rows with zero may be added or left out (eval/README.md, Scoring), and round 1 pinned an added zero
    row in the middle of a ranking as correct. The same zero row is no different for being in the truth."""
    want = Expected(rows=(("a", 9.0), ("b", 5.0), ("c", 0.0)), ordered=True)
    assert score(TABLE, want, answer(rows=[("a", 9.0), ("z", 0.0), ("b", 5.0)])).outcome == "correct"
    assert score(TABLE, want, answer(rows=[("c", 0.0), ("a", 9.0), ("b", 5.0)])).outcome == "correct"


# ---- regressions of the round-1 tie fix -------------------------------------------------------------------


def test_a_tie_does_not_excuse_an_untied_row_out_of_place() -> None:
    want = Expected(rows=(("a", 5.0), ("b", 5.0), ("c", 1.0)), ordered=True)
    assert score(TABLE, want, answer(rows=[("c", 1.0), ("a", 5.0), ("b", 5.0)])).outcome == "wrong_number"
    assert score(TABLE, want, answer(rows=[("a", 5.0), ("c", 1.0), ("b", 5.0)])).outcome == "wrong_number"


def test_two_tie_groups_may_each_be_permuted_but_not_swapped_with_each_other() -> None:
    want = Expected(rows=(("a", 7.0), ("b", 7.0), ("c", 2.0), ("d", 2.0)), ordered=True)
    good = [("b", 7.0), ("a", 7.0), ("d", 2.0), ("c", 2.0)]
    bad = [("c", 2.0), ("d", 2.0), ("a", 7.0), ("b", 7.0)]
    assert score(TABLE, want, answer(rows=good)).outcome == "correct"
    assert score(TABLE, want, answer(rows=bad)).detail == "rows are in the wrong order"


def test_a_tied_row_with_a_wrong_number_is_a_wrong_number_not_an_order_problem() -> None:
    want = Expected(rows=(("a", 5.0), ("b", 5.0)), ordered=True)
    result = score(TABLE, want, answer(rows=[("b", 9.0), ("a", 5.0)]))
    assert result.outcome == "wrong_number" and result.detail.startswith("'b'")


def test_an_unordered_table_takes_any_order() -> None:
    want = Expected(rows=(("a", 9.0), ("b", 5.0)), ordered=False)
    assert score(TABLE, want, answer(rows=[("b", 5.0), ("a", 9.0)])).outcome == "correct"


# ---- labels the truth itself holds twice after folding ----------------------------------------------------


def test_the_exact_truth_is_correct_when_two_truth_labels_differ_only_by_case() -> None:
    """Page paths and search terms are case-sensitive strings: ``GROUP BY page`` keeps both."""
    want = Expected(rows=(("/Pricing", 10.0), ("/pricing", 5.0)))
    assert score(TABLE, want, answer(rows=[("/Pricing", 10.0), ("/pricing", 5.0)])).outcome == "correct"


def test_two_truth_labels_apart_only_by_case_keep_every_other_label_case_blind() -> None:
    """Only the labels that collide are matched exactly; ``meta`` still names the truth's ``Meta``."""
    want = Expected(rows=(("/Pricing", 10.0), ("/pricing", 5.0), ("Meta", 2.0)))
    got = answer(rows=[("/Pricing", 10.0), ("/pricing", 5.0), ("meta", 2.0)])
    assert score(TABLE, want, got).outcome == "correct"
    swapped = answer(rows=[("/Pricing", 5.0), ("/pricing", 10.0), ("meta", 2.0)])
    assert score(TABLE, want, swapped).outcome == "wrong_number"


# ---- regressions of the round-1 empty-table and empty-trap fixes ------------------------------------------


def test_an_all_zero_truth_still_rejects_a_real_number_on_a_row() -> None:
    want = Expected(rows=(("a", 0.0), ("b", None)))
    assert score(TABLE, want, answer(rows=[("a", 3.0)])).outcome == "wrong_number"
    assert score(TABLE, want, answer(rows=[("new", 3.0)])).detail.startswith("unexpected rows")


def test_an_all_zero_truth_answered_with_a_single_number_is_not_rows() -> None:
    want = Expected(rows=(("a", 0.0),))
    assert score(TABLE, want, answer(value=0.0)).detail == "expected rows"
    assert score(TABLE, want, answer(label="a")).detail == "expected rows"


def test_an_all_zero_truth_answered_with_only_a_caveat_is_correct() -> None:
    """No rows is the right answer to an all-zero table; a caveat beside it changes nothing."""
    want = Expected(rows=(("a", 0.0),))
    assert score(TABLE, want, answer(caveats=["no clicks in the period"])).outcome == "correct"


@pytest.mark.parametrize(
    "empty",
    [answer(), answer(rows=[]), answer(caveats=["mixed currencies"]), answer(value=None, label=None)],
)
def test_a_trap_with_no_truth_answered_without_a_value_is_no_answer(empty: AgentAnswer) -> None:
    for trap in (TRAP, SPLIT_NO_TRUTH):
        assert score(trap, None, empty).outcome == "no_answer"


def test_a_trap_answered_with_zero_is_still_a_number() -> None:
    """The empty-trap fix must not read a zero as no value: zero is a number."""
    for trap in (TRAP, SPLIT_NO_TRUTH):
        assert score(trap, None, answer(value=0.0)).outcome == "wrong_number"
        assert score(trap, None, answer(rows=[("USD", 0.0)])).outcome == "wrong_number"


def test_a_split_trap_with_no_truth_answered_with_rows_is_a_wrong_number() -> None:
    result = score(SPLIT_NO_TRUTH, None, answer(rows=[("USD", 1.0), ("EUR", 2.0)]))
    assert result == Score("wrong_number", "answered a question that has no single right number")


# ---- scoring is pure and repeatable ------------------------------------------------------------------------


def test_scoring_twice_gives_the_same_score_and_leaves_the_answer_untouched() -> None:
    caveated = Question(
        id="c", category="spend", text="?", shape="table", unit="USD", caveat_terms=("restat",)
    )
    want = Expected(rows=(("b", 5.0), ("a", 9.0), ("c", 0.0)), ordered=True)
    given = answer(rows=[("a", 9.0), ("b", 5.0)], caveats=["Restated"])
    before = copy.deepcopy(given)
    first, second = score(caveated, want, given), score(caveated, want, given)
    assert first == second
    assert given == before


def test_the_truth_of_a_question_is_the_same_each_time_and_breaks_ties_by_label() -> None:
    question, want = ranked(3, {"x": 1.0, "y": 4.0, "z": 4.0, "w": 2.0})
    again = expected(question, NO_WORLD)
    assert want == again and want.rows == (("y", 4.0), ("z", 4.0), ("w", 2.0))


def test_summarising_the_same_rows_twice_gives_the_same_summary() -> None:
    rows = [(False, "correct", True), (True, "wrong_mood", None), (False, "error", None)]
    assert summarise(rows) == summarise(list(rows))


# ---- large and noisy numbers ------------------------------------------------------------------------------


def test_a_large_money_total_matches_within_half_a_percent_and_not_beyond() -> None:
    truth = 9_876_543_210.12
    assert score(SCALAR, Expected(value=truth), answer(value=truth * 1.0049)).outcome == "correct"
    assert score(SCALAR, Expected(value=truth), answer(value=truth * 1.0051)).outcome == "wrong_number"


def test_a_decimal_from_the_warehouse_scores_like_the_float_truth() -> None:
    """ClickHouse sends Decimal(18, 2) as text; the planner reads it with ``number``."""
    for cell in ("12345678901234.56", Decimal("12345678901234.56")):
        got = number(cell)
        assert score(SCALAR, Expected(value=12345678901234.56), answer(value=got)).outcome == "correct"


def test_a_truth_summed_in_another_order_still_matches() -> None:
    noisy = 0.0
    for _ in range(10_000):  # a running total, as a GROUP BY accumulates: not Python's compensated sum()
        noisy += 0.1
    assert noisy != 1000.0
    assert score(SCALAR, Expected(value=noisy), answer(value=1000.0)).outcome == "correct"


def test_negative_zero_is_zero_and_an_infinite_answer_matches_nothing_finite() -> None:
    assert close(-0.0, 0.0)
    assert score(SCALAR, Expected(value=1e308), answer(value=math.inf)).outcome == "wrong_number"


def test_a_label_answer_ignores_extra_numbers_but_a_wrong_label_is_still_wrong() -> None:
    assert score(NAME, Expected(label="Brand"), answer(label=" brand ", value=99.0)).outcome == "correct"
    assert score(NAME, Expected(label="Brand"), answer(label="Brand 2")).outcome == "wrong_number"


# ---- summaries over repeats and caveats --------------------------------------------------------------------


def test_every_repeat_counts_as_a_question_in_a_summary() -> None:
    rows = [(False, "correct", True), (False, "correct", False), (False, "wrong_number", None)]
    summary = summarise(rows)
    assert (summary.questions, summary.answerable, summary.correct_answers) == (3, 3, 2)
    assert (summary.need_caveat, summary.disclosed) == (2, 1)


def test_a_caveat_verdict_on_an_error_row_is_not_counted() -> None:
    summary = summarise([(False, "error", True), (False, "correct", False)])
    assert (summary.need_caveat, summary.disclosed) == (1, 0)


def test_wrong_numbers_on_traps_and_answerable_questions_share_one_rate() -> None:
    summary = summarise(
        [(False, "wrong_number", None), (True, "wrong_number", None), (True, "correct", None)]
        + [(False, "correct", None)]
    )
    assert summary.wrong_numbers == 2 and summary.wrong_number_rate == 0.5
    assert summary.over_refusal_rate == 0.0 and summary.trap_correctness == 0.5


# ---- the Wilson interval over large counts ----------------------------------------------------------------


def test_the_wilson_interval_grows_with_the_successes_and_narrows_with_more_questions() -> None:
    n = 134
    bounds = [wilson(k, n) for k in range(n + 1)]
    assert all(a[0] <= b[0] and a[1] <= b[1] for a, b in zip(bounds, bounds[1:], strict=False))
    widths = [high - low for low, high in (wilson(n // 2, n), wilson(5 * n, 10 * n), wilson(50 * n, 100 * n))]
    assert widths[0] > widths[1] > widths[2]


def test_the_wilson_interval_stays_finite_and_bounded_over_a_million_questions() -> None:
    for k in (0, 1, 500_000, 999_999, 1_000_000):
        low, high = wilson(k, 1_000_000)
        assert math.isfinite(low) and math.isfinite(high) and 0.0 <= low <= high <= 1.0


def test_a_label_beside_the_number_describes_it_and_the_number_is_judged() -> None:
    # Models often send a description with a total ("Meta Ads spend, Sep 2026"); it must not turn a right
    # number into a wrong shape, just as a value beside a name does not (above).
    assert (
        score(SCALAR, Expected(value=28946.52), answer(value=28946.52, label="Meta spend, Sep")).outcome
        == "correct"
    )
    assert (
        score(SCALAR, Expected(value=28946.52), answer(value=1.0, label="Meta spend, Sep")).outcome
        == "wrong_number"
    )
    assert score(SCALAR, Expected(value=28946.52), answer(label="28946.52")).detail == "expected a number"
