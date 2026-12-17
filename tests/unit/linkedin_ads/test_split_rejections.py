"""The LinkedIn capped-day split against every review finding that rejected an earlier slices branch.

A creative day at the response cap is read in batches of campaigns (``omw.sources.linkedin_ads.analytics``).
Its rows replace the whole ``(account_id, date)`` slice, so a batch answer that is short deletes the rows it
did not bring back. Option A (``docs/design/slices-options.md``) loads such a day only when the batches add up
against references that did not choose them; otherwise the run fails and the day loads and deletes nothing.

Each test starts from a warehouse that holds the complete answer of an earlier, healthy run, then runs the
faulty pull. The invariant is the same everywhere: either the run fails and the warehouse is untouched, or
the warehouse ends up holding exactly what LinkedIn holds. A day is never short without an error.
"""

from __future__ import annotations

import re
from collections.abc import Callable
from datetime import date, timedelta
from typing import Any

import pytest

from omw.sources.linkedin_ads.analytics import (
    AnalyticsCapError,
    Answer,
    SplitDayError,
    analytics_resource,
    check_split_day,
    fetch_answers,
)
from omw.sources.slices import is_cleared
from omw.sources.windows import Window
from tests.unit.linkedin_ads.capped import CappedAnalytics
from tests.unit.linkedin_ads.conftest import ACCOUNT
from tests.unit.linkedin_ads.test_slice_chunks import FakeClient, _asks, _caused_by, _delete_insert

START = date(2026, 10, 1)
Fetch = Callable[[str], list[dict[str, Any]]]


def _load(table: list[dict[str, Any]], fetch: Fetch, window: Window, cap: int) -> list[dict[str, Any]]:
    """One run of the creative resource into ``table``: the merged table, or ``table`` as it was when the
    pull fails (dlt loads nothing of a run whose extract raised)."""
    resource = analytics_resource(FakeClient(fetch), [ACCOUNT], window, "CREATIVE", cap)  # type: ignore[arg-type]
    hints: dict[str, Any] = dict(resource.compute_table_schema())
    key = [name for name, hint in hints["columns"].items() if hint.get("merge_key")]
    hard_delete = [name for name, hint in hints["columns"].items() if hint.get("hard_delete")]
    try:
        load = [row for item in resource for row in (item if isinstance(item, list) else [item])]
    except Exception as failure:  # dlt wraps what the generator raised
        cause: BaseException | None = failure
        while cause is not None and not isinstance(cause, AnalyticsCapError):
            cause = cause.__cause__ or cause.__context__
        raise cause or failure from None
    return _delete_insert(table, load, key, hard_delete)


def _healthy(account: CappedAnalytics, window: Window) -> list[dict[str, Any]]:
    """The warehouse after a run that read every row in one request each."""
    whole = CappedAnalytics(account.creatives, account.start, account.days, cap=10**6)
    return _load([], whole, window, cap=10**6)


def _keys(table: list[dict[str, Any]], day: date | None = None) -> list[tuple[date, str]]:
    return sorted((r["date"], r["creative_id"]) for r in table if day is None or r["date"] == day)


def _faulty(
    account: CappedAnalytics, batch: Callable[[str, list[dict[str, Any]]], list[dict[str, Any]]]
) -> Fetch:
    """``account``, with every campaign batch answer passed through ``batch(path, rows)``."""

    def fetch(path: str) -> list[dict[str, Any]]:
        rows = account(path)
        return batch(path, rows) if "campaigns=List(" in path else rows

    return fetch


# --- t19-fix-slices (72cdd11), first review: a request claimed days it did not answer ---


def test_r1_a_capped_day_whose_campaign_pivot_is_empty_fails_and_keeps_the_loaded_rows() -> None:
    """Every answer used to claim the whole window: a capped creative day whose campaign pivot came back
    empty was cleared, and the creative rows loaded for it were deleted."""
    account = CappedAnalytics({"810001": 2, "810002": 2}, START, days=2, cap=3)
    window = Window(START, START + timedelta(days=1))
    table = _healthy(account, window)
    day_two = START + timedelta(days=1)

    def fetch(path: str) -> list[dict[str, Any]]:
        if "pivot=CAMPAIGN" in path and _asks(path, day_two):
            return []  # LinkedIn has not settled the campaign pivot of day 2 yet
        return account(path)

    with pytest.raises(AnalyticsCapError, match="named no campaign"):
        table = _load(table, fetch, window, cap=3)
    assert _keys(table) == _keys(_healthy(account, window))


# --- t19r-fix-slices (8d7954f), second review: a campaign batch claimed its whole day ---


def test_r1_an_empty_campaign_batch_fails_and_keeps_the_loaded_rows() -> None:
    account = CappedAnalytics({"810001": 3}, START, days=1, cap=3)
    window = Window(START, START)
    table = _healthy(account, window)
    with pytest.raises(SplitDayError):
        _load(table, _faulty(account, lambda path, rows: []), window, cap=3)
    assert len(_keys(table)) == 3


def test_r1_a_campaign_batch_claims_no_day() -> None:
    """A batch asks for some campaigns of one day: it may replace that day only beside every other batch."""
    account = CappedAnalytics({"810001": 2, "810002": 2}, START, days=1, cap=3)
    answers = list(fetch_answers(account, ACCOUNT, Window(START, START), "CREATIVE", cap=3))
    assert answers and not any(answer.complete for answer in answers)


# --- t19r2-fix-slices (18822af), third review: a short (not empty) batch wiped the day's other rows ---


def test_r2_a_short_batch_below_the_cut_off_count_fails_and_keeps_the_loaded_rows() -> None:
    account = CappedAnalytics({"810001": 5}, START, days=1, cap=3)
    window = Window(START, START)
    table = _healthy(account, window)
    with pytest.raises(SplitDayError, match="returned only 1"):
        _load(table, _faulty(account, lambda path, rows: rows[:1]), window, cap=3)
    assert len(_keys(table)) == 5


def test_r2_a_short_batch_that_still_reaches_the_cut_off_count_fails_on_the_account_total() -> None:
    """Campaign 810001 answers all 3 creatives, 810002 one of its 3: 4 rows, as many as the cut-off
    response held, and every creative that response named is there. Only the account's own total for the
    day (6 creatives' worth) shows the day is short."""
    account = CappedAnalytics({"810001": 3, "810002": 3}, START, days=2, cap=4)
    window = Window(START, START + timedelta(days=1))
    table = _healthy(account, window)

    def short(path: str, rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
        return rows[:1] if "810002" in path and "810001" not in path else rows

    # START is not the run's last day: its totals mismatch fails the run.
    with pytest.raises(SplitDayError, match="do not add up to the account's total"):
        _load(table, _faulty(account, short), window, cap=4)
    assert len(_keys(table)) == 12
    # As the run's last day (LinkedIn may still be settling it, slices ruling Q3) the day is withheld whole:
    # nothing of it loads and nothing of it is deleted; the next run, where it is no longer last, fails.
    last = Window(START + timedelta(days=1), START + timedelta(days=1))
    assert sorted(_keys(_load(table, _faulty(account, short), last, cap=4))) == sorted(_keys(table))


# --- t19r3-fix-slices (285d1e9), fourth review: the count guard is only a lower bound ---


def test_r3_a_campaign_the_pivot_omits_fails_on_the_account_total_even_above_the_cut_off_count() -> None:
    """The campaign pivot of the day leaves out 810003. The batches of 810001 and 810002 answer 6 rows, more
    than the 4 the cut-off response held, and that response named creatives of 810001 and 810002 only, so
    the r3 count guard passed and the day was replaced without 810003's 2 creatives. The account's total
    (8 creatives' worth) fails the day instead."""
    account = CappedAnalytics({"810001": 3, "810002": 3, "810003": 2}, START, days=2, cap=4)
    window = Window(START, START + timedelta(days=1))
    table = _healthy(account, window)

    def fetch(path: str) -> list[dict[str, Any]]:
        rows = account(path)
        if "pivot=CAMPAIGN" in path:
            return [row for row in rows if not row["pivotValues"][0].endswith(":810003")]
        return rows

    with pytest.raises(SplitDayError) as failure:
        _load(table, fetch, window, cap=4)
    assert "impressions 600 of 800" in str(failure.value)
    assert len(_keys(table)) == 16
    last = Window(START + timedelta(days=1), START + timedelta(days=1))
    assert sorted(_keys(_load(table, fetch, last, cap=4))) == sorted(_keys(table))  # withheld, as in r2


def test_r3_a_campaign_the_pivot_omits_fails_on_the_cut_off_rows_when_it_shows_there() -> None:
    """The omitted campaign's creatives were in the cut-off response itself: that is caught before any
    further request."""
    account = CappedAnalytics({"810001": 2, "810002": 3, "810003": 3}, START, days=1, cap=4)
    window = Window(START, START)
    table = _healthy(account, window)

    def fetch(path: str) -> list[dict[str, Any]]:
        rows = account(path)
        if "pivot=CAMPAIGN" in path:
            return [row for row in rows if not row["pivotValues"][0].endswith(":810001")]
        return rows

    with pytest.raises(SplitDayError, match="left out 2 row"):
        _load(table, fetch, window, cap=4)
    assert not any("pivot=ACCOUNT" in path for path in account.requests)
    assert len(_keys(table)) == 8


# --- what option A still does: replace a split day whole, so nothing stale stays ---


def test_a_split_day_that_adds_up_replaces_the_day_and_drops_a_creative_gone_from_it() -> None:
    """A creative of the earlier load has no row left (an invalid-click credit): the day adds up without it,
    so it goes. A split day is replaced exactly like a day read in one request."""
    window = Window(START, START + timedelta(days=1))
    before = CappedAnalytics({"810001": 3, "810002": 3}, START, days=2, cap=4)
    table = _healthy(before, window)
    after = CappedAnalytics({"810001": 3, "810002": 2}, START, days=2, cap=4)
    table = _load(table, after, window, cap=4)
    assert _keys(table) == _keys(_healthy(after, window))
    assert sum(r["impressions"] for r in table) == 1000


def test_a_creative_answered_twice_fails_the_day() -> None:
    account = CappedAnalytics({"810001": 2, "810002": 2}, START, days=1, cap=3)
    doubled = _faulty(account, lambda path, rows: rows[:1] + rows[:1])
    with pytest.raises(SplitDayError, match="twice"):
        list(fetch_answers(doubled, ACCOUNT, Window(START, START), "CREATIVE", 3))


def test_a_cost_within_a_cent_is_rounding_and_a_cent_more_is_not() -> None:
    day = Window(START, START)
    stamp = {"year": 2026, "month": 10, "day": 1}

    def element(creative: str, cost: str) -> dict[str, Any]:
        return {
            "dateRange": {"start": stamp},
            "pivotValues": [f"urn:li:sponsoredCreative:{creative}"],
            "impressions": 1,
            "clicks": 0,
            "costInLocalCurrency": cost,
        }

    answers = [Answer(day, [element("1", "1.004"), element("2", "2.001")], complete=False)]

    def account_total(cost: str) -> Fetch:
        return lambda path: [{"impressions": 2, "clicks": 0, "costInLocalCurrency": cost}]

    check_split_day(account_total("3.01"), ACCOUNT, day, [], answers, "test")
    with pytest.raises(SplitDayError, match="costInLocalCurrency"):
        check_split_day(account_total("3.02"), ACCOUNT, day, [], answers, "test")


# --- API cost: one account-total request per split day, none otherwise ---


@pytest.mark.parametrize(("cap", "split_days"), [(100, 0), (4, 3)])
def test_the_account_total_is_asked_once_per_split_day(cap: int, split_days: int) -> None:
    account = CappedAnalytics({"810001": 3, "810002": 3}, START, days=3, cap=cap)
    window = Window(START, START + timedelta(days=2))
    items = list(analytics_resource(FakeClient(account), [ACCOUNT], window, "CREATIVE", cap))  # type: ignore[arg-type]
    assert sum("pivot=ACCOUNT" in path for path in account.requests) == split_days
    assert not [
        row for item in items for row in (item if isinstance(item, list) else [item]) if is_cleared(row)
    ]


def test_a_failed_split_day_hands_on_no_row_of_that_day() -> None:
    """The batches of a day are checked before any of their rows leaves the resource: the earlier days of
    the window may already be out, the failed day never is."""
    account = CappedAnalytics({"810001": 2, "810002": 2}, START, days=2, cap=3)
    day_two = START + timedelta(days=1)

    def fetch(path: str) -> list[dict[str, Any]]:
        rows = account(path)
        if "campaigns=List(" in path and _asks(path, day_two):
            return rows[:1] + rows[:1]  # short and duplicated
        return rows

    seen: list[Any] = []
    with pytest.raises(Exception) as failure:
        for item in analytics_resource(FakeClient(fetch), [ACCOUNT], Window(START, day_two), "CREATIVE", 3):  # type: ignore[arg-type]
            seen.append(item)
    assert _caused_by(failure.value, SplitDayError)
    assert not [
        row for item in seen for row in (item if isinstance(item, list) else [item]) if row["date"] == day_two
    ]
    assert re.search(r"pivot=CREATIVE", " ".join(account.requests))
