"""Edge cases of the ground-truth building blocks in ``omw.eval.truth`` on small synthetic rows: empty input,
zero denominators, empty and odd labels, money in exact cents, and every shape ``expected`` can return."""

from __future__ import annotations

from datetime import UTC, date, datetime
from decimal import Decimal
from typing import Any

import pytest

from omw.eval.questions.base import BLANK, Question
from omw.eval.truth import (
    Expected,
    by,
    change,
    count_by,
    distinct,
    divide,
    expected,
    first,
    label_of,
    largest,
    ratio,
    total,
    versus,
)
from omw.eval.world import SEP, Period, World


def _question(shape: Any, truth: Any, top: int | None = None) -> Question:
    return Question(
        id="q", category="spend", text="?", shape=shape, unit="USD", truth=truth, top=top, sql="SELECT 1"
    )


def test_an_empty_window_totals_zero_and_its_ratio_is_undefined() -> None:
    assert total([], "spend") == 0.0
    assert ratio(0.0, 0.0) is None and ratio(5.0, 0.0) is None
    assert ratio(0.0, 4.0) == 0.0 and ratio(3.0, 4.0) == 0.75
    assert by([], "campaign_name", "spend") == {} and count_by([], "stage") == {}
    assert distinct([], "customer_id") == 0.0


def test_money_sums_to_the_exact_cent() -> None:
    """Decimal amounts that drift as floats (0.1 + 0.2) still total to the cent."""
    rows = [{"k": "a", "amount": Decimal("0.10")}, {"k": "a", "amount": Decimal("0.20")}] * 5
    assert total(rows, "amount") == 1.5
    assert round(by(rows, "k", "amount")["a"], 2) == 1.5


def test_by_and_total_agree_on_every_label() -> None:
    rows = [{"c": c, "v": Decimal(f"{n}.{n % 100:02d}")} for n in range(200) for c in ("x", "y")]
    grouped = by(rows, "c", "v")
    for label in ("x", "y"):
        assert round(grouped[label], 2) == round(total([r for r in rows if r["c"] == label], "v"), 2)


def test_labels_are_text_with_iso_days_lower_case_booleans_and_a_blank_for_empty() -> None:
    assert label_of(date(2026, 9, 1)) == "2026-09-01"
    assert label_of(True) == "true" and label_of(False) == "false"
    assert label_of("") == BLANK and label_of("   ") == BLANK
    assert label_of("  Brand - Search ") == "Brand - Search"
    assert label_of(0) == "0"  # a zero is a value, not an empty label


@pytest.mark.xfail(strict=True, reason="BUG: label_of(None) gives 'None' instead of the (none) blank label")
def test_a_missing_label_is_written_as_the_blank_label() -> None:
    assert label_of(None) == BLANK


def test_labels_that_differ_only_in_surrounding_space_are_one_row() -> None:
    rows = [{"k": "web", "n": 1}, {"k": " web ", "n": 2}, {"k": "", "n": 4}, {"k": " ", "n": 8}]
    assert by(rows, "k", "n") == {"web": 3.0, BLANK: 12.0}
    assert count_by(rows, lambda row: row["k"] == "web") == {"true": 1.0, "false": 3.0}


def test_divide_skips_zero_and_missing_denominators_and_keeps_zero_numerators() -> None:
    top = {"a": 10.0, "b": 0.0, "c": 7.0}
    bottom = {"a": 4.0, "b": 2.0, "d": 0.0}
    assert divide(top, bottom, 100) == {"a": 250.0, "b": 0.0}


def test_largest_breaks_ties_by_label_and_first_takes_the_winner() -> None:
    values = {"b": 5.0, "a": 5.0, "c": 9.0, "d": 1.0}
    assert largest(values, 3) == [("c", 9.0), ("a", 5.0), ("b", 5.0)]
    assert largest(values, 10) == largest(values, 4)
    assert first(values) == "c"


def test_versus_and_change() -> None:
    assert versus(2.0, None) == {"current": 2.0, "previous": None}
    assert change(110.0, 100.0) == pytest.approx(10.0)
    assert change(50.0, 100.0) == pytest.approx(-50.0)


def test_expected_has_one_shape_per_question_shape() -> None:
    world = World(seed=1)
    assert expected(_question("scalar", lambda w: Decimal("12.34")), world) == Expected(value=12.34)
    assert expected(_question("scalar", lambda w: None), world) == Expected(value=None)
    assert expected(_question("label", lambda w: date(2026, 9, 3)), world) == Expected(label="2026-09-03")
    assert expected(_question("label", lambda w: ""), world) == Expected(label=BLANK)
    table = expected(_question("table", lambda w: {"b": 2, "": Decimal("1.5"), "a": None}), world)
    assert table == Expected(rows=(("(none)", 1.5), ("a", None), ("b", 2.0)), ordered=False)
    ranked = expected(_question("table", lambda w: {"x": 1, "y": 3, "z": 2}, top=2), world)
    assert ranked == Expected(rows=(("y", 3.0), ("z", 2.0)), ordered=True)
    pairs = expected(_question("table", lambda w: [(date(2026, 9, 2), 1), ("b", 2)]), world)
    assert pairs is not None and pairs.rows == (("2026-09-02", 1.0), ("b", 2.0))
    trap = Question(id="t", category="trap", text="?", shape="scalar", unit="", expect="refuse", why="no")
    assert expected(trap, world) is None


@pytest.mark.xfail(
    strict=True, reason="BUG: expected() ignores Question.top when a truth returns rows as a list"
)
def test_a_ranked_answer_is_the_n_largest_rows_whatever_container_the_truth_returns() -> None:
    question = _question("table", lambda w: [("x", 1.0), ("y", 3.0), ("z", 2.0)], top=2)
    assert expected(question, World(seed=1)) == Expected(rows=(("y", 3.0), ("z", 2.0)), ordered=True)


def test_the_published_shape_of_each_expected_value() -> None:
    assert Expected(value=1.5).to_dict() == {"value": 1.5}
    assert Expected().to_dict() == {"value": None}
    assert Expected(label="x").to_dict() == {"label": "x"}
    assert Expected(rows=(("a", None),), ordered=True).to_dict() == {"rows": [["a", None]], "ordered": True}
    assert Expected(rows=()).to_dict() == {"rows": [], "ordered": False}


def test_periods_are_inclusive_days_and_reject_what_is_not_a_day() -> None:
    assert SEP.start in SEP and SEP.end in SEP and date(2026, 10, 1) not in SEP
    assert "2026-09-15" not in SEP and None not in SEP
    one = Period(date(2026, 9, 30), date(2026, 9, 30))
    assert one.days == 1 and one.previous() == Period(date(2026, 9, 29), date(2026, 9, 29))


@pytest.mark.xfail(strict=True, reason="BUG: Period.__contains__ raises TypeError for a datetime instant")
def test_a_utc_instant_falls_in_the_period_of_its_day() -> None:
    assert datetime(2026, 9, 15, 12, 0, tzinfo=UTC) in SEP
    assert datetime(2026, 10, 1, 0, 0, tzinfo=UTC) not in SEP
