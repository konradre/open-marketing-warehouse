"""Round 3 on the slices ruling Q3 refinement: the run's last day while LinkedIn still settles it.

``fetch_answers(..., settling, withheld)`` withholds a split day only when three things hold together: it is
the ``settling`` day (the run's last), its batches answered every row once, and only their sums differ from
the account's own total (``SplitDayTotalsError``). Such a day hands on no row and is added to ``withheld``;
the next run, where it is no longer last, checks it again. Every other fault on that day (a short, empty or
repeated batch, a creative the cut-off response named and no batch answered, a request that cannot be made
smaller) and a totals mismatch on any earlier day still raise (``docs/design/slices-options.md`` §7 Q3).
"""

from __future__ import annotations

import logging
from collections.abc import Callable
from datetime import date, timedelta
from decimal import Decimal
from typing import Any

import pytest

from omw.sources.linkedin_ads.analytics import (
    CAMPAIGN_BATCH,
    AnalyticsCapError,
    Answer,
    SplitDayError,
    SplitDayTotalsError,
    fetch_analytics,
    fetch_answers,
)
from omw.sources.windows import Window
from tests.unit.linkedin_ads.capped import CappedAnalytics
from tests.unit.linkedin_ads.conftest import ACCOUNT
from tests.unit.linkedin_ads.test_slice_chunks import _asks

START = date(2026, 10, 1)
Fetch = Callable[[str], list[dict[str, Any]]]
_UNSET: Any = object()


def _row_day(row: dict[str, Any]) -> date:
    start = row["dateRange"]["start"]
    return date(start["year"], start["month"], start["day"])


def _drift(
    fetch: Fetch, day: date, impressions: int = 0, clicks: int = 0, cost: str = "0", rows: Any = None
) -> Fetch:
    """``fetch`` with the account's own total for ``day`` (``pivot=ACCOUNT``) moved by the given amounts, as
    when LinkedIn revises the day between the batches and the account-total request. With ``rows`` the
    account-total answer for ``day`` is replaced by it whole."""

    def answer(path: str) -> list[dict[str, Any]]:
        found = fetch(path)
        if "pivot=ACCOUNT" not in path or not _asks(path, day):
            return found
        if rows is not None:
            return list(rows)
        return [
            {
                **row,
                "impressions": row["impressions"] + impressions,
                "clicks": row["clicks"] + clicks,
                "costInLocalCurrency": str(Decimal(row["costInLocalCurrency"]) + Decimal(cost)),
            }
            if _row_day(row) == day
            else row
            for row in found
        ]

    return answer


def _run(
    fetch: Fetch,
    window: Window,
    cap: int,
    pivot: str = "CREATIVE",
    settling: Any = _UNSET,
    withheld: Any = _UNSET,
) -> tuple[list[Answer], set[date] | None]:
    """Every answer of one pull, with ``settling`` the window's last day and a fresh ``withheld`` set unless
    given, as ``analytics_resource`` calls it."""
    held: set[date] | None = set() if withheld is _UNSET else withheld
    last = window.end if settling is _UNSET else settling
    answers = list(fetch_answers(fetch, ACCOUNT, window, pivot, cap, settling=last, withheld=held))
    return answers, held


def _days(answers: list[Answer]) -> set[date]:
    return {_row_day(item) for answer in answers for item in answer.elements} | {
        day for answer in answers if answer.complete for day in answer.window
    }


def _account_asks(account: CappedAnalytics) -> int:
    return sum("pivot=ACCOUNT" in path for path in account.requests)


# --- a one-day window: its only day is the run's last ---


def test_a_one_day_window_whose_totals_differ_is_withheld_whole() -> None:
    account = CappedAnalytics({"810001": 3, "810002": 3}, START, days=1, cap=4)
    answers, withheld = _run(_drift(account, START, impressions=5), Window(START, START), cap=4)
    assert answers == []
    assert withheld == {START}
    assert _account_asks(account) == 1


def test_a_one_day_window_whose_totals_add_up_loads_and_withholds_nothing() -> None:
    account = CappedAnalytics({"810001": 3, "810002": 3}, START, days=1, cap=4)
    answers, withheld = _run(account, Window(START, START), cap=4)
    assert withheld == set()
    assert sorted(item["pivotValues"][0] for a in answers for item in a.elements) == sorted(
        row["pivotValues"][0] for row in account.rows("CREATIVE")
    )


def test_without_a_settling_day_a_last_day_totals_mismatch_still_raises() -> None:
    """``fetch_analytics`` (no settling day) and a direct call that names none keep option A strict."""
    account = CappedAnalytics({"810001": 3, "810002": 3}, START, days=1, cap=4)
    fetch = _drift(account, START, clicks=1)
    with pytest.raises(SplitDayTotalsError):
        list(fetch_analytics(fetch, ACCOUNT, Window(START, START), "CREATIVE", cap=4))
    with pytest.raises(SplitDayTotalsError):
        _run(fetch, Window(START, START), cap=4, settling=None)


def test_a_settling_day_without_a_withheld_set_raises_rather_than_dropping_the_day_unrecorded() -> None:
    account = CappedAnalytics({"810001": 3, "810002": 3}, START, days=1, cap=4)
    with pytest.raises(SplitDayTotalsError):
        _run(_drift(account, START, clicks=1), Window(START, START), cap=4, withheld=None)


def test_a_settling_day_that_is_not_the_mismatched_day_does_not_excuse_it() -> None:
    """The day withheld is the one named as settling, never merely the day that failed."""
    account = CappedAnalytics({"810001": 3, "810002": 3}, START, days=1, cap=4)
    with pytest.raises(SplitDayTotalsError):
        _run(_drift(account, START, clicks=1), Window(START, START), 4, settling=START + timedelta(days=1))


# --- only a totals mismatch; and the tolerance edges ---


@pytest.mark.parametrize(
    ("impressions", "clicks", "cost"),
    [
        pytest.param(1, 0, "0", id="one-impression-more"),
        pytest.param(-1, 0, "0", id="one-impression-fewer"),
        pytest.param(0, 1, "0", id="one-click-more"),
        pytest.param(0, -1, "0", id="one-click-fewer"),
        pytest.param(0, 0, "0.011", id="cost-just-over-a-cent-more"),
        pytest.param(0, 0, "-0.011", id="cost-just-over-a-cent-less"),
        pytest.param(0, 0, "0.02", id="cost-two-cents"),
        pytest.param(0, 0, "0.0100000001", id="cost-a-hair-over-a-cent"),
    ],
)
def test_any_metric_off_on_the_last_day_withholds_it(impressions: int, clicks: int, cost: str) -> None:
    account = CappedAnalytics({"810001": 3, "810002": 3}, START, days=1, cap=4)
    fetch = _drift(account, START, impressions=impressions, clicks=clicks, cost=cost)
    answers, withheld = _run(fetch, Window(START, START), cap=4)
    assert (answers, withheld) == ([], {START})


@pytest.mark.parametrize("cost", ["0.01", "-0.01", "0.0099", "0.010000"])
def test_a_cost_difference_of_at_most_a_cent_is_rounding_and_the_last_day_loads(cost: str) -> None:
    account = CappedAnalytics({"810001": 3, "810002": 3}, START, days=1, cap=4)
    answers, withheld = _run(_drift(account, START, cost=cost), Window(START, START), cap=4)
    assert withheld == set()
    assert sum(len(a.elements) for a in answers) == 6


def test_the_cent_tolerance_belongs_to_cost_alone_not_to_impressions_or_clicks() -> None:
    """A cent of slack on cost does not let one impression or one click through on an earlier day."""
    account = CappedAnalytics({"810001": 3, "810002": 3}, START, days=2, cap=4)
    window = Window(START, START + timedelta(days=1))
    with pytest.raises(SplitDayTotalsError, match="impressions") as failure:
        _run(_drift(account, START, impressions=1, cost="0.01"), window, cap=4)
    assert "costInLocalCurrency" not in str(failure.value)
    account = CappedAnalytics({"810001": 3, "810002": 3}, START, days=2, cap=4)
    with pytest.raises(SplitDayTotalsError, match="clicks"):
        _run(_drift(account, START, clicks=1, cost="0.01"), window, cap=4)


def test_batches_ahead_of_a_lagging_account_total_are_withheld_on_the_last_day() -> None:
    """The account total may trail the batches as well as lead them: the gap is a gap either way."""
    account = CappedAnalytics({"810001": 3, "810002": 3}, START, days=1, cap=4)
    answers, withheld = _run(_drift(account, START, impressions=-300, cost="-4.5"), Window(START, START), 4)
    assert (answers, withheld) == ([], {START})


def test_an_account_total_not_yet_there_is_withheld_on_the_last_day_and_fails_an_earlier_one() -> None:
    account = CappedAnalytics({"810001": 3, "810002": 3}, START, days=1, cap=4)
    assert _run(_drift(account, START, rows=[]), Window(START, START), cap=4) == ([], {START})
    account = CappedAnalytics({"810001": 3, "810002": 3}, START, days=2, cap=4)
    with pytest.raises(SplitDayTotalsError, match="impressions 600 of 0"):
        _run(_drift(account, START, rows=[]), Window(START, START + timedelta(days=1)), cap=4)


# --- the last day with a fault in its named elements still raises ---


def _batches(account: CappedAnalytics, change: Callable[[str, list[dict[str, Any]]], Any]) -> Fetch:
    def fetch(path: str) -> list[dict[str, Any]]:
        rows = account(path)
        return list(change(path, rows)) if "campaigns=List(" in path else rows

    return fetch


def _omit_campaign(account: CappedAnalytics, campaign: str) -> Fetch:
    def fetch(path: str) -> list[dict[str, Any]]:
        rows = account(path)
        if "pivot=CAMPAIGN" in path:
            return [row for row in rows if not row["pivotValues"][0].endswith(f":{campaign}")]
        return rows

    return fetch


def _no_campaigns(account: CappedAnalytics) -> Fetch:
    return lambda path: [] if "pivot=CAMPAIGN" in path else account(path)


_LAST_DAY_FAULTS = [
    pytest.param(lambda a: _batches(a, lambda p, rows: rows[:1]), "returned only", id="short-batch"),
    pytest.param(lambda a: _batches(a, lambda p, rows: []), "returned only 0", id="empty-batch"),
    pytest.param(lambda a: _batches(a, lambda p, rows: rows[:1] + rows[:1]), "twice", id="repeated-creative"),
    pytest.param(lambda a: _omit_campaign(a, "810001"), "left out", id="named-creative-missing"),
]


@pytest.mark.parametrize(("faulty", "message"), _LAST_DAY_FAULTS)
def test_a_named_element_fault_on_the_last_day_raises_and_is_not_read_as_settling(
    faulty: Callable[[CappedAnalytics], Fetch], message: str
) -> None:
    account = CappedAnalytics({"810001": 2, "810002": 3, "810003": 3}, START, days=1, cap=4)
    withheld: set[date] = set()
    with pytest.raises(SplitDayError, match=message) as failure:
        _run(_drift(faulty(account), START, impressions=7), Window(START, START), 4, withheld=withheld)
    assert not isinstance(failure.value, SplitDayTotalsError)
    assert withheld == set()
    assert _account_asks(account) == 0  # caught before the account total is ever asked


@pytest.mark.parametrize(("faulty", "message"), _LAST_DAY_FAULTS)
def test_a_named_element_fault_on_the_last_day_of_a_longer_window_raises_too(
    faulty: Callable[[CappedAnalytics], Fetch], message: str
) -> None:
    account = CappedAnalytics({"810001": 2, "810002": 3, "810003": 3}, START, days=3, cap=4)
    last = START + timedelta(days=2)

    def only_last(path: str) -> list[dict[str, Any]]:
        return faulty(account)(path) if _asks(path, last) and not _asks(path, START) else account(path)

    withheld: set[date] = set()
    with pytest.raises(SplitDayError, match=message) as failure:
        _run(only_last, Window(START, last), 4, withheld=withheld)
    assert not isinstance(failure.value, SplitDayTotalsError)
    assert withheld == set()


def test_a_last_day_whose_campaign_pivot_names_nothing_raises() -> None:
    account = CappedAnalytics({"810001": 3, "810002": 3}, START, days=1, cap=4)
    withheld: set[date] = set()
    with pytest.raises(AnalyticsCapError, match="named no campaign"):
        _run(_no_campaigns(account), Window(START, START), 4, withheld=withheld)
    assert withheld == set()


def test_one_campaign_still_at_the_cap_on_the_last_day_raises() -> None:
    account = CappedAnalytics({"810001": 5}, START, days=1, cap=4)
    withheld: set[date] = set()
    with pytest.raises(AnalyticsCapError, match="cannot be made smaller"):
        _run(_drift(account, START, impressions=1), Window(START, START), 4, withheld=withheld)
    assert withheld == set()
    assert _account_asks(account) == 0


def test_a_halved_batch_whose_half_comes_back_short_on_the_last_day_raises() -> None:
    """The batch [810001, 810002] reaches the cap and is halved; the 810002 half drops the creative the
    capped batch named. That is a short part, caught before the day's sums are ever compared."""
    account = CappedAnalytics({"810001": 3, "810002": 3}, START, days=1, cap=4)

    def fetch(path: str) -> list[dict[str, Any]]:
        rows = account(path)
        if "campaigns=List(" in path and "810001" not in path:
            return rows[1:2]  # 810002's creative 0001 only; the capped batch named 0000
        return rows

    withheld: set[date] = set()
    with pytest.raises(SplitDayError, match="left out 1 row") as failure:
        _run(_drift(fetch, START, impressions=3), Window(START, START), 4, withheld=withheld)
    assert not isinstance(failure.value, SplitDayTotalsError)
    assert withheld == set()


def test_the_campaign_pivot_never_withholds_a_capped_last_day() -> None:
    """The campaign pivot is not split by campaign: one day of it at the cap fails whatever the day."""
    account = CappedAnalytics({f"8100{n:02d}": 1 for n in range(5)}, START, days=1, cap=4)
    withheld: set[date] = set()
    with pytest.raises(AnalyticsCapError, match="cannot be split further"):
        _run(account, Window(START, START), 4, pivot="CAMPAIGN", withheld=withheld)
    assert withheld == set()


# --- a split window: only its last day is ever withheld ---


def test_a_split_window_withholds_its_last_day_and_hands_on_every_earlier_day_whole() -> None:
    account = CappedAnalytics({"810001": 3, "810002": 3}, START, days=4, cap=4)
    last = START + timedelta(days=3)
    answers, withheld = _run(_drift(account, last, clicks=2), Window(START, last), cap=4)
    assert withheld == {last}
    assert last not in _days(answers)
    expected = sorted(
        (_row_day(r), r["pivotValues"][0]) for r in account.rows("CREATIVE") if _row_day(r) != last
    )
    assert sorted((_row_day(i), i["pivotValues"][0]) for a in answers for i in a.elements) == expected
    assert _account_asks(account) == 4  # one per split day, the withheld one included


def test_a_totals_mismatch_on_an_earlier_day_raises_even_when_the_last_day_also_differs() -> None:
    account = CappedAnalytics({"810001": 3, "810002": 3}, START, days=3, cap=4)
    last = START + timedelta(days=2)
    fetch = _drift(_drift(account, START + timedelta(days=1), impressions=1), last, impressions=1)
    withheld: set[date] = set()
    with pytest.raises(SplitDayTotalsError, match="impressions 600 of 601"):
        _run(fetch, Window(START, last), 4, withheld=withheld)
    assert withheld == set()  # the earlier day failed first; the last day was never reached


def test_a_withheld_last_day_does_not_excuse_a_short_half_on_an_earlier_day() -> None:
    """Day 1 is asked alone and comes back under the cap but short of what the cut-off window response
    named; the last day is withheld. The window's check excuses the withheld day only."""
    account = CappedAnalytics({"810001": 3, "810002": 3}, START, days=3, cap=4)
    last = START + timedelta(days=2)

    def fetch(path: str) -> list[dict[str, Any]]:
        rows = account(path)
        alone = _asks(path, START) and not _asks(path, START + timedelta(days=1))
        if alone and "pivot=CREATIVE" in path and "campaigns=List(" not in path:
            return rows[:2]  # under the cap, two of the four creatives the window response named
        return rows

    withheld: set[date] = set()
    with pytest.raises(SplitDayError, match="left out 2 row") as failure:
        _run(_drift(fetch, last, impressions=9), Window(START, last), 4, withheld=withheld)
    assert not isinstance(failure.value, SplitDayTotalsError)
    assert withheld == {last}


def test_the_last_day_of_a_window_that_needs_no_split_is_neither_checked_nor_withheld() -> None:
    account = CappedAnalytics({"810001": 1, "810002": 1}, START, days=3, cap=100)
    last = START + timedelta(days=2)
    answers, withheld = _run(_drift(account, last, impressions=50), Window(START, last), cap=100)
    assert withheld == set()
    assert _account_asks(account) == 0
    assert _days(answers) == set(Window(START, last))


@pytest.mark.parametrize(
    ("start", "days"),
    [
        pytest.param(date(2026, 12, 29), 3, id="ends-on-new-years-eve"),
        pytest.param(date(2027, 12, 30), 3, id="ends-on-new-years-day"),
        pytest.param(date(2028, 2, 26), 4, id="ends-on-the-leap-day"),
        pytest.param(date(2026, 10, 27), 5, id="ends-on-the-31st"),
    ],
)
def test_the_withheld_day_is_the_last_day_across_calendar_edges(start: date, days: int) -> None:
    account = CappedAnalytics({"810001": 3, "810002": 3}, start, days=days, cap=4)
    window = Window(start, start + timedelta(days=days - 1))
    answers, withheld = _run(_drift(account, window.end, cost="1"), window, cap=4)
    assert withheld == {window.end}
    assert {_row_day(i) for a in answers for i in a.elements} == set(window) - {window.end}


def test_a_last_day_of_several_campaign_batches_is_withheld_with_every_batch() -> None:
    """More campaigns than one batch holds: the first batches add up on their own, but the day is
    withheld whole, none of its batches handed on."""
    creatives = {f"8{n:05d}": 2 for n in range(CAMPAIGN_BATCH + 3)}
    cap = CAMPAIGN_BATCH + 10  # the campaign pivot fits; the creative day (2 per campaign) does not
    account = CappedAnalytics(creatives, START, days=1, cap=cap)
    answers, withheld = _run(_drift(account, START, clicks=-1), Window(START, START), cap)
    assert (answers, withheld) == ([], {START})
    assert sum("campaigns=List(" in path for path in account.requests) >= 2


# --- the next run, where the withheld day is no longer last ---


def test_the_next_run_fails_a_day_still_differing_once_it_is_no_longer_last() -> None:
    day = START + timedelta(days=1)
    account = CappedAnalytics({"810001": 3, "810002": 3}, START, days=3, cap=4)
    fetch = _drift(account, day, impressions=4)
    assert _run(fetch, Window(START, day), cap=4)[1] == {day}
    withheld: set[date] = set()
    with pytest.raises(SplitDayTotalsError):
        _run(fetch, Window(START + timedelta(days=1), day + timedelta(days=1)), 4, withheld=withheld)
    assert withheld == set()


def test_the_next_run_loads_a_withheld_day_once_it_has_settled() -> None:
    day = START + timedelta(days=1)
    account = CappedAnalytics({"810001": 3, "810002": 3}, START, days=3, cap=4)
    assert _run(_drift(account, day, impressions=4), Window(START, day), cap=4)[1] == {day}
    answers, withheld = _run(account, Window(day, day + timedelta(days=1)), cap=4)
    assert withheld == set()
    assert sum(_row_day(i) == day for a in answers for i in a.elements) == 6


# --- the warning ---


def test_withholding_logs_one_warning_naming_the_account_and_the_day(
    caplog: pytest.LogCaptureFixture,
) -> None:
    account = CappedAnalytics({"810001": 3, "810002": 3}, START, days=2, cap=4)
    last = START + timedelta(days=1)
    with caplog.at_level(logging.WARNING, logger="omw.sources.linkedin_ads.analytics"):
        _run(_drift(account, last, impressions=1), Window(START, last), cap=4)
    held = [r for r in caplog.records if "settling" in r.getMessage()]
    assert len(held) == 1
    assert held[0].levelno == logging.WARNING
    assert ACCOUNT in held[0].getMessage() and last.isoformat() in held[0].getMessage()
    assert "impressions" in held[0].getMessage()


def test_a_last_day_that_adds_up_logs_no_settling_warning(caplog: pytest.LogCaptureFixture) -> None:
    account = CappedAnalytics({"810001": 3, "810002": 3}, START, days=2, cap=4)
    with caplog.at_level(logging.WARNING, logger="omw.sources.linkedin_ads.analytics"):
        _run(account, Window(START, START + timedelta(days=1)), cap=4)
    assert not [r for r in caplog.records if "settling" in r.getMessage()]
