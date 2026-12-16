"""Round 2 of the ground-truth helper edge cases: the round-1 fixes under inputs their own tests did not try
(missing labels inside a grouping, undefined values in a ranking, non-text keys), money summed per label to
the exact Decimal, and the calendar the named ranges and comparisons resolve against (month ends, a leap day).

Round 1 lives in ``test_edge_truth_*.py``; nothing here repeats it."""

from __future__ import annotations

from datetime import date, timedelta
from decimal import Decimal
from typing import Any

import pytest

from omw.eval.questions.base import BLANK, Question
from omw.eval.truth import Expected, by, change, count_by, expected, total
from omw.eval.world import END, JUL, LAST_7, SEP, START, TODAY, YESTERDAY, Period, World, days

EMPTY = World(seed=1)


def _table(truth: Any, top: int | None = None) -> Question:
    return Question(
        id="q", category="spend", text="?", shape="table", unit="", truth=lambda w: truth, top=top
    )


# ---- the round-1 fixes, under inputs their tests did not try ----------------------------------------------


def test_a_missing_label_groups_with_the_empty_one_into_a_single_blank_row() -> None:
    """``label_of(None)`` is the blank label (round-1 fix), so ``by`` and ``count_by`` fold a missing key
    and an empty one into one ``(none)`` row instead of a ``None`` row beside a ``(none)`` row."""
    rows = [{"k": None, "n": 1}, {"k": "", "n": 2}, {"k": "  ", "n": 4}, {"k": "web", "n": 8}]
    assert by(rows, "k", "n") == {BLANK: 7.0, "web": 8.0}
    assert count_by(rows, "k") == {BLANK: 3.0, "web": 1.0}
    assert by(rows, lambda row: row["k"], "n") == by(rows, "k", "n")


def test_a_list_truth_with_a_missing_label_writes_the_blank_label() -> None:
    want = expected(_table([(None, 2.0), ("a", 1.0)]), EMPTY)
    assert want is not None and want.rows is not None
    assert [label for label, _ in want.rows] == [BLANK, "a"]


def test_a_ranked_list_puts_undefined_values_last_and_breaks_ties_by_label() -> None:
    truth = [("d", None), ("c", 2.0), ("b", 5.0), ("a", 2.0), ("e", -1.0), ("f", 0.0)]
    want = expected(_table(truth, top=5), EMPTY)
    assert want == Expected(rows=(("b", 5.0), ("a", 2.0), ("c", 2.0), ("f", 0.0), ("e", -1.0)), ordered=True)
    everything = expected(_table(truth, top=10), EMPTY)
    assert everything is not None and everything.rows is not None
    assert len(everything.rows) == len(truth) and everything.rows[-1] == ("d", None)


def test_a_ranked_list_of_undefined_values_keeps_them_in_label_order() -> None:
    want = expected(_table([("b", None), ("a", None)], top=1), EMPTY)
    assert want == Expected(rows=(("a", None),), ordered=True)


def test_a_change_is_undefined_only_when_there_is_nothing_to_change_from() -> None:
    assert change(5.0, -0.0) is None
    assert change(0.0, 10.0) == pytest.approx(-100.0)  # falling to nothing is a defined -100%
    assert change(0.0, 0.0) is None
    assert change(-50.0, -100.0) == pytest.approx(-50.0)  # the sign follows the formula on negatives
    assert change(1e-9, 1e-12) == pytest.approx(99_900.0)  # a tiny base is still a base


# ---- unranked and ranked tables: the container must not change the answer ---------------------------------


@pytest.mark.xfail(
    strict=True,
    reason="BUG: expected() sorts an unranked dict truth by its raw keys before writing labels; a None key "
    "beside a text key raises TypeError",
)
def test_an_unranked_dict_with_a_missing_key_is_written_not_raised() -> None:
    want = expected(_table({None: 1.0, "a": 2.0}), EMPTY)
    assert want == Expected(rows=((BLANK, 1.0), ("a", 2.0)), ordered=False)


@pytest.mark.xfail(
    strict=True,
    reason="BUG: expected() orders unranked rows by raw key (numbers numerically) or arrival (lists), not by "
    "the written label the published questions.json promises",
)
def test_an_unranked_table_is_written_in_label_order_whatever_the_container() -> None:
    numbers = expected(_table({10: 1.0, 9: 2.0}), EMPTY)
    assert numbers == Expected(rows=(("10", 1.0), ("9", 2.0)), ordered=False)
    pairs = expected(_table([("b", 1.0), ("a", 2.0)]), EMPTY)
    assert pairs == Expected(rows=(("a", 2.0), ("b", 1.0)), ordered=False)


@pytest.mark.xfail(
    strict=True,
    reason="BUG: largest() negates every value, so a ranked dict truth with an undefined value raises "
    "TypeError where the same truth as a list ranks it last",
)
def test_a_ranked_dict_with_an_undefined_value_ranks_it_last() -> None:
    truth = {"a": None, "b": 1.0, "c": 2.0}
    want = Expected(rows=(("c", 2.0), ("b", 1.0), ("a", None)), ordered=True)
    assert expected(_table(list(truth.items()), top=3), EMPTY) == want
    assert expected(_table(truth, top=3), EMPTY) == want


@pytest.mark.xfail(
    strict=True,
    reason="BUG: a ranked dict breaks ties by raw key (9 before 10), the round-1 _ranked list fix by written "
    "label ('10' before '9'): the same truth ranks differently by container",
)
def test_a_tie_ranks_the_same_from_a_dict_and_from_a_list() -> None:
    truth = {9: 1.0, 10: 1.0, 11: 0.5}
    assert expected(_table(truth, top=1), EMPTY) == expected(_table(list(truth.items()), top=1), EMPTY)


# ---- money: the per-label sum is the exact Decimal sum ----------------------------------------------------


@pytest.mark.xfail(
    strict=True,
    reason="BUG: by() adds each Decimal as a float, so a per-label money total drifts from total() of the "
    "same rows (0.1 x 10 = 0.9999999999999999; published questions.json carries 41074.17999999998)",
)
def test_a_money_total_per_label_is_the_exact_decimal_sum(world: World) -> None:
    rows = [{"k": "a", "amount": Decimal("0.10")}] * 10
    assert by(rows, "k", "amount")["a"] == total(rows, "amount") == 1.0
    spend = world.tables["meta_ads_campaigns"]
    usd = [row for row in spend if row["currency"] == "USD"]
    exact = float(sum((row["spend"] for row in usd), Decimal(0)))
    assert by(spend, "currency", "spend")["USD"] == total(usd, "spend") == exact


def test_large_money_totals_keep_their_cents() -> None:
    rows = [{"amount": Decimal("12345678901.23")}] * 3 + [{"amount": Decimal("0.07")}]
    assert total(rows, "amount") == 37037036703.76
    assert total([{"amount": Decimal("-0.01")}, {"amount": Decimal("0.01")}], "amount") == 0.0


# ---- the calendar: named ranges, comparisons, month ends and a leap day ------------------------------------


def test_the_named_windows_resolve_against_today() -> None:
    yesterday = TODAY - timedelta(days=1)
    assert yesterday == END and Period(yesterday, yesterday) == YESTERDAY
    assert Period(TODAY - timedelta(days=7), yesterday) == LAST_7 and LAST_7.days == 7
    assert Period(TODAY - timedelta(days=30), yesterday) == SEP  # last_30_days is September, 30 days long
    month_end = TODAY.replace(day=1) - timedelta(days=1)
    assert Period(month_end.replace(day=1), month_end) == SEP  # and so is last_month


def test_the_seeded_calendar_has_every_day_once() -> None:
    every = days()
    assert every[0] == START and every[-1] == END
    assert len(every) == len(set(every)) == (END - START).days + 1
    assert all(b - a == timedelta(days=1) for a, b in zip(every, every[1:], strict=False))
    assert days(JUL)[-1] == date(2026, 7, 31) and len(days(JUL)) == 31


def test_the_window_before_a_period_crosses_month_ends_and_a_leap_day() -> None:
    march = Period(date(2028, 3, 1), date(2028, 3, 31))
    assert march.previous() == Period(date(2028, 1, 30), date(2028, 2, 29))
    february = Period(date(2028, 2, 1), date(2028, 2, 29))
    assert february.days == 29 and date(2028, 2, 29) in february
    assert february.previous() == Period(date(2028, 1, 3), date(2028, 1, 31))
    first_of_march = Period(date(2028, 3, 1), date(2028, 3, 1))
    assert first_of_march.previous() == Period(date(2028, 2, 29), date(2028, 2, 29))
    new_year = Period(date(2027, 1, 1), date(2027, 1, 7))
    assert new_year.previous() == Period(date(2026, 12, 25), date(2026, 12, 31))
    assert SEP.previous() == Period(date(2026, 8, 2), date(2026, 8, 31))  # same length, not August


def test_a_window_sql_and_iso_name_the_same_inclusive_days() -> None:
    leap = Period(date(2028, 2, 28), date(2028, 3, 1))
    assert leap.iso() == {"start": "2028-02-28", "end": "2028-03-01"}
    assert leap.sql("c.date") == "c.date BETWEEN '2028-02-28' AND '2028-03-01'"
    assert leap.days == 3 and days(leap) == [date(2028, 2, 28), date(2028, 2, 29), date(2028, 3, 1)]
