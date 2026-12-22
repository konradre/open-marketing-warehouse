"""Round 3 on the settling day, through ``analytics_resource``: the warehouse after the run.

``analytics_resource`` passes ``settling=window.end`` and a fresh ``withheld`` set per account. A withheld day
keeps its slice exactly as the earlier run left it: no row of it loads, no clearing row deletes it, and no
request claims it (``omw.sources.slices``). Each account is held to its own last day: one account's withheld
day excuses nothing in another's. The pipeline confines any ``SplitDayError`` (the totals kind included) to
its account (slices ruling Q3).
"""

from __future__ import annotations

import logging
from collections.abc import Callable
from datetime import date, timedelta
from typing import Any

import pytest

from omw.sources.linkedin_ads.analytics import (
    AnalyticsCapError,
    SplitDayError,
    SplitDayTotalsError,
    analytics_resource,
)
from omw.sources.slices import is_cleared
from omw.sources.windows import Window
from tests.unit.linkedin_ads.capped import CappedAnalytics
from tests.unit.linkedin_ads.test_edge3_settling import _drift
from tests.unit.linkedin_ads.test_slice_chunks import FakeClient, _asks, _delete_insert
from tests.unit.linkedin_ads.test_split_day_per_account import _orchestrate

START = date(2026, 10, 1)
A, B = "500000101", "500000102"
Fetch = Callable[[str], list[dict[str, Any]]]


def _per_account(fetches: dict[str, Fetch]) -> Fetch:
    """One ``adAnalytics`` stand-in per account, chosen by the account urn of the request."""

    def fetch(path: str) -> list[dict[str, Any]]:
        (account,) = [a for a in fetches if f"sponsoredAccount%3A{a})" in path]
        return fetches[account](path)

    return fetch


def _items(fetch: Fetch, accounts: list[str], window: Window, pivot: str, cap: int) -> list[dict[str, Any]]:
    resource = analytics_resource(FakeClient(fetch), accounts, window, pivot, cap)  # type: ignore[arg-type]
    try:
        return [row for item in resource for row in (item if isinstance(item, list) else [item])]
    except Exception as failure:  # dlt wraps what the generator raised
        cause: BaseException | None = failure
        while cause is not None and not isinstance(cause, AnalyticsCapError):
            cause = cause.__cause__ or cause.__context__
        raise cause or failure from None


def _load(
    table: list[dict[str, Any]],
    fetch: Fetch,
    accounts: list[str],
    window: Window,
    cap: int,
    pivot: str = "CREATIVE",
) -> list[dict[str, Any]]:
    resource = analytics_resource(FakeClient(fetch), accounts, window, pivot, cap)  # type: ignore[arg-type]
    hints: dict[str, Any] = dict(resource.compute_table_schema())
    key = [name for name, hint in hints["columns"].items() if hint.get("merge_key")]
    hard_delete = [name for name, hint in hints["columns"].items() if hint.get("hard_delete")]
    return _delete_insert(table, _items(fetch, accounts, window, pivot, cap), key, hard_delete)


def _keys(table: list[dict[str, Any]], account: str | None = None, day: date | None = None) -> list[Any]:
    return sorted(
        (r["account_id"], r["date"], r["creative_id"], r["impressions"])
        for r in table
        if (account is None or r["account_id"] == account) and (day is None or r["date"] == day)
    )


def _whole(account: CappedAnalytics) -> CappedAnalytics:
    return CappedAnalytics(account.creatives, account.start, account.days, cap=10**6)


# --- the warehouse after a withheld last day ---


def test_a_withheld_last_day_keeps_its_earlier_rows_while_the_other_days_are_replaced() -> None:
    """Creative 8100020002 stopped serving: every earlier day drops it, the withheld last day keeps it (and
    every value) exactly as the earlier run loaded it."""
    window = Window(START, START + timedelta(days=2))
    before = CappedAnalytics({"810001": 3, "810002": 3}, START, days=3, cap=4)
    table = _load([], _whole(before), [A], window, cap=10**6)
    after = CappedAnalytics({"810001": 3, "810002": 2}, START, days=3, cap=4)
    merged = _load(table, _drift(after, window.end, impressions=2), [A], window, cap=4)
    assert _keys(merged, day=window.end) == _keys(table, day=window.end)
    for day in (START, START + timedelta(days=1)):
        assert _keys(merged, day=day) == _keys(_load([], _whole(after), [A], window, 10**6), day=day)


def test_a_withheld_last_day_hands_on_neither_a_row_nor_a_clearing_row() -> None:
    window = Window(START, START + timedelta(days=1))
    account = CappedAnalytics({"810001": 3, "810002": 3}, START, days=2, cap=4)
    items = _items(_drift(account, window.end, clicks=1), [A], window, "CREATIVE", 4)
    assert items and not [r for r in items if r["date"] == window.end]
    assert not [r for r in items if is_cleared(r)]


def test_a_withheld_last_day_that_held_nothing_before_still_holds_nothing() -> None:
    window = Window(START, START + timedelta(days=1))
    account = CappedAnalytics({"810001": 3, "810002": 3}, START, days=2, cap=4)
    merged = _load([], _drift(account, window.end, cost="0.5"), [A], window, cap=4)
    assert {r["date"] for r in merged} == {START}


def test_a_one_day_window_withheld_loads_nothing_for_that_account_and_deletes_nothing() -> None:
    day = Window(START, START)
    account = CappedAnalytics({"810001": 3, "810002": 3}, START, days=1, cap=4)
    table = _load([], _whole(account), [A], day, cap=10**6)
    assert _items(_drift(account, START, impressions=1), [A], day, "CREATIVE", 4) == []
    assert _load(table, _drift(account, START, impressions=1), [A], day, cap=4) == table


def test_the_campaign_table_still_loads_the_last_day_the_creative_table_withholds() -> None:
    window = Window(START, START + timedelta(days=1))
    account = CappedAnalytics({"810001": 3, "810002": 3}, START, days=2, cap=4)
    fetch = _drift(account, window.end, impressions=1)
    campaigns = _items(fetch, [A], window, "CAMPAIGN", 4)
    creatives = _items(fetch, [A], window, "CREATIVE", 4)
    assert sorted({r["date"] for r in campaigns}) == [START, window.end]
    assert sorted({r["date"] for r in creatives}) == [START]


# --- the resource passes the window's end as the settling day ---


def test_the_same_mismatched_day_is_withheld_as_the_last_day_and_fails_the_run_after() -> None:
    day = START + timedelta(days=1)
    account = CappedAnalytics({"810001": 3, "810002": 3}, START, days=3, cap=4)
    fetch = _drift(account, day, impressions=1)
    assert {r["date"] for r in _items(fetch, [A], Window(START, day), "CREATIVE", 4)} == {START}
    with pytest.raises(SplitDayTotalsError):
        _items(fetch, [A], Window(START, day + timedelta(days=1)), "CREATIVE", 4)


def test_a_totals_mismatch_on_the_first_day_of_the_window_fails_the_resource() -> None:
    window = Window(START, START + timedelta(days=2))
    account = CappedAnalytics({"810001": 3, "810002": 3}, START, days=3, cap=4)
    with pytest.raises(SplitDayTotalsError):
        _items(_drift(account, START, clicks=-1), [A], window, "CREATIVE", 4)


# --- several accounts: each is held to its own last day ---


def test_one_account_withheld_leaves_the_other_accounts_last_day_loading() -> None:
    window = Window(START, START + timedelta(days=1))
    a = CappedAnalytics({"810001": 3, "810002": 3}, START, days=2, cap=4)
    b = CappedAnalytics({"820001": 3, "820002": 3}, START, days=2, cap=4)
    items = _items(
        _per_account({A: _drift(a, window.end, impressions=1), B: b}), [A, B], window, "CREATIVE", 4
    )
    assert {(r["account_id"], r["date"]) for r in items} == {(A, START), (B, START), (B, window.end)}
    assert len([r for r in items if r["account_id"] == B]) == 12


def test_both_accounts_withheld_on_the_same_day_load_their_earlier_days() -> None:
    window = Window(START, START + timedelta(days=1))
    a = CappedAnalytics({"810001": 3, "810002": 3}, START, days=2, cap=4)
    b = CappedAnalytics({"820001": 3, "820002": 3}, START, days=2, cap=4)
    fetch = _per_account({A: _drift(a, window.end, clicks=1), B: _drift(b, window.end, cost="0.02")})
    items = _items(fetch, [A, B], window, "CREATIVE", 4)
    assert {(r["account_id"], r["date"]) for r in items} == {(A, START), (B, START)}


def test_one_accounts_withheld_day_does_not_excuse_a_short_half_in_the_next_account() -> None:
    """Account B's two-day window is capped and names a creative of the last day; asked alone, that day comes
    back empty, under the cap. A's withheld day is the same date: it must not excuse B's short half."""
    window = Window(START, START + timedelta(days=1))
    a = CappedAnalytics({"810001": 2, "810002": 2}, START, days=2, cap=3)
    b = CappedAnalytics({"820001": 2}, START, days=2, cap=3)

    def short_b(path: str) -> list[dict[str, Any]]:
        alone = _asks(path, window.end) and not _asks(path, START)
        return [] if alone and "pivot=CREATIVE" in path else b(path)

    fetch = _per_account({A: _drift(a, window.end, impressions=1), B: short_b})
    with pytest.raises(SplitDayError, match="left out 1 row") as failure:
        _items(fetch, [A, B], window, "CREATIVE", 3)
    assert not isinstance(failure.value, SplitDayTotalsError)
    assert f"account {B}" in str(failure.value)


def test_one_account_withheld_does_not_soften_a_named_element_fault_in_the_next_account() -> None:
    window = Window(START, START + timedelta(days=1))
    a = CappedAnalytics({"810001": 3, "810002": 3}, START, days=2, cap=4)
    b = CappedAnalytics({"820001": 3, "820002": 3}, START, days=2, cap=4)

    def short_batch(path: str) -> list[dict[str, Any]]:
        rows = b(path)
        return rows[:1] if "campaigns=List(" in path and _asks(path, window.end) else rows

    fetch = _per_account({A: _drift(a, window.end, impressions=1), B: short_batch})
    with pytest.raises(SplitDayError, match="returned only 1") as failure:
        _items(fetch, [A, B], window, "CREATIVE", 4)
    assert not isinstance(failure.value, SplitDayTotalsError)


def test_the_settling_warning_names_the_account_whose_day_was_withheld(
    caplog: pytest.LogCaptureFixture,
) -> None:
    window = Window(START, START + timedelta(days=1))
    a = CappedAnalytics({"810001": 3, "810002": 3}, START, days=2, cap=4)
    b = CappedAnalytics({"820001": 3, "820002": 3}, START, days=2, cap=4)
    with caplog.at_level(logging.WARNING, logger="omw.sources.linkedin_ads.analytics"):
        _items(_per_account({A: a, B: _drift(b, window.end, clicks=3)}), [A, B], window, "CREATIVE", 4)
    held = [r.getMessage() for r in caplog.records if "settling" in r.getMessage()]
    assert len(held) == 1 and f"account {B}" in held[0] and f"account {A}" not in held[0]


# --- the pipeline: a totals mismatch that is not withheld fails its account alone ---


def test_a_totals_mismatch_on_an_earlier_day_fails_only_its_account(monkeypatch: pytest.MonkeyPatch) -> None:
    logged = _orchestrate(monkeypatch, SplitDayTotalsError("impressions 600 of 601"))
    assert logged == ["500000001", "500000003", "raised:SplitDayError"]
