"""Round 3: clearing rows over the 31-day re-pull window (slices ruling #10, DESIGN.md §4).

A day the re-pull asked and found empty is cleared from its customer's slice; a day outside the window is
never touched, at either end. Synthetic histories of any length, so the window can cross leap days and year
ends and be longer than the account's history. ``_delete_insert`` (``test_slices``) models dlt's merge.
"""

from __future__ import annotations

from collections.abc import Iterable
from datetime import date, timedelta
from typing import Any

from omw.sources.google_ads import CONVERSION_LAG_DAYS, RE_PULL_DAYS, google_ads
from omw.sources.google_ads.client import GoogleAdsClient
from omw.sources.slices import CLEARED
from omw.sources.windows import Window, trailing_window
from tests.unit.google_ads.conftest import CUSTOMER
from tests.unit.google_ads.test_slices import OTHER, _delete_insert

CAMPAIGN = "20019999"


def _row(customer_id: str, day: date, conversions: float) -> dict[str, Any]:
    return {
        "customer": {"id": customer_id, "currencyCode": "EUR"},
        "campaign": {
            "id": CAMPAIGN,
            "name": "Synthetic - Search",
            "status": "ENABLED",
            "advertisingChannelType": "SEARCH",
        },
        "segments": {"date": day.isoformat()},
        "metrics": {
            "impressions": "100",
            "clicks": "10",
            "costMicros": "1000000",
            "conversions": conversions,
            "conversionsValue": conversions * 10,
        },
    }


class HistoryClient(GoogleAdsClient):
    """One campaign per customer with conversions on the days of its history; nothing on any other day."""

    def __init__(self, history: dict[str, dict[date, float]]) -> None:
        self.history = history
        self.windows: list[Window] = []

    def search_stream(self, customer_id: str, query: str) -> list[dict[str, Any]]:
        marker = "segments.date BETWEEN '"
        at = query.index(marker) + len(marker)
        window = Window(date.fromisoformat(query[at : at + 10]), date.fromisoformat(query[at + 17 : at + 27]))
        self.windows.append(window)
        days = self.history.get(customer_id, {})
        return [_row(customer_id, day, value) for day, value in sorted(days.items()) if day in window]


def _days(start: date, end: date) -> list[date]:
    return list(Window(start, end))


def _pull(client: HistoryClient, today: date, customers: Iterable[str] = (CUSTOMER,)) -> list[dict[str, Any]]:
    source = google_ads(
        customer_ids=list(customers), client=client, today=today, entities=False, reports=["campaigns"]
    )
    return list(source.resources["performance_campaigns"])


def _sync(table: list[dict[str, Any]], client: HistoryClient, today: date) -> list[dict[str, Any]]:
    return _delete_insert(table, _pull(client, today), ["customer_id", "date"], [CLEARED])


def _cleared(rows: list[dict[str, Any]], customer: str = CUSTOMER) -> list[date]:
    return sorted(row["date"] for row in rows if row.get(CLEARED) and row["customer_id"] == customer)


# --- which days a run clears -----------------------------------------------------------------------------


def test_gaps_on_the_first_last_and_leap_day_of_the_window_are_each_cleared() -> None:
    today = date(2028, 3, 15)
    window = trailing_window(today, RE_PULL_DAYS)
    assert window == Window(date(2028, 2, 13), date(2028, 3, 14))
    gaps = {window.start, date(2028, 2, 29), window.end}
    client = HistoryClient({CUSTOMER: {day: 1.0 for day in window if day not in gaps}})
    rows = _pull(client, today)
    assert _cleared(rows) == sorted(gaps)
    assert len([row for row in rows if not row.get(CLEARED)]) == RE_PULL_DAYS - 3


def test_a_history_shorter_than_the_window_clears_every_earlier_day_of_the_window_and_none_outside() -> None:
    """A new account with three days of history across the year end: the 28 window days before its first day
    are asked and empty, so each gets a clearing row; the day before the window and the run day get none."""
    today = date(2027, 1, 2)
    window = trailing_window(today, RE_PULL_DAYS)
    history = _days(date(2026, 12, 30), date(2027, 1, 1))
    client = HistoryClient({CUSTOMER: dict.fromkeys(history, 1.0)})
    cleared = _cleared(_pull(client, today))
    assert cleared == _days(window.start, date(2026, 12, 29))
    assert len(cleared) == RE_PULL_DAYS - len(history) == 28
    assert cleared[0] == today - timedelta(days=RE_PULL_DAYS) == date(2026, 12, 2)


def test_a_full_window_of_data_clears_nothing() -> None:
    today = date(2028, 3, 1)
    window = trailing_window(today, RE_PULL_DAYS)
    rows = _pull(HistoryClient({CUSTOMER: dict.fromkeys(window, 2.0)}), today)
    assert _cleared(rows) == []
    assert sorted(row["date"] for row in rows) == list(window)


def test_each_customer_is_cleared_against_its_own_history_in_the_same_window() -> None:
    today = date(2026, 11, 1)
    window = trailing_window(today, RE_PULL_DAYS)
    client = HistoryClient({CUSTOMER: dict.fromkeys(window, 1.0), OTHER: {window.end: 1.0}})
    rows = _pull(client, today, customers=[CUSTOMER, OTHER])
    assert _cleared(rows, CUSTOMER) == []
    assert _cleared(rows, OTHER) == _days(window.start, window.end - timedelta(days=1))
    assert set(client.windows) == {window}


def test_a_customer_with_no_row_in_the_window_gets_no_clearing_row_beside_one_that_has_rows() -> None:
    """Zero rows in the whole window is a failed pull, not a customer whose spend went away."""
    today = date(2028, 3, 1)
    window = trailing_window(today, RE_PULL_DAYS)
    client = HistoryClient({CUSTOMER: {window.start: 1.0}, OTHER: {window.start - timedelta(days=1): 5.0}})
    rows = _pull(client, today, customers=[CUSTOMER, OTHER])
    assert [row for row in rows if row["customer_id"] == OTHER] == []
    assert len(_cleared(rows, CUSTOMER)) == RE_PULL_DAYS - 1


# --- what the merge keeps and replaces at the window's two ends ------------------------------------------


def _stored(customer: str, day: date, conversions: float) -> dict[str, Any]:
    return {"customer_id": customer, "date": day, "campaign_id": CAMPAIGN, "conversions": conversions}


def test_days_just_outside_the_window_keep_their_rows_while_the_edge_days_inside_are_replaced() -> None:
    """Rows on day 32 (before the window) and on the run day (loaded by the hourly job) survive a daily
    re-pull that does not return them; the window's first and last days, also not returned, are cleared."""
    today = date(2028, 3, 1)
    window = trailing_window(today, RE_PULL_DAYS)
    outside = [window.start - timedelta(days=1), today]
    table = [_stored(CUSTOMER, day, 1.0) for day in [*outside, window.start, window.end]]
    middle = window.start + timedelta(days=15)
    table = _sync(table, HistoryClient({CUSTOMER: {middle: 4.0}}), today)
    assert sorted(row["date"] for row in table) == sorted([*outside, middle])


def test_a_conversion_on_day_thirty_restates_the_click_day_and_a_later_one_does_not() -> None:
    """The click day loaded 1 conversion. A conversion on day 30 makes Google report 2 for it: the run the
    day after (day 31) loads that. One booked later than the lag (Google would not, but a late correction
    might) is outside every daily window and leaves the stored 2 alone."""
    click = date(2028, 2, 29)
    history = {click: 1.0}
    client = HistoryClient({CUSTOMER: history})
    table = _sync([], client, click + timedelta(days=1))
    assert [(row["date"], row["conversions"]) for row in table] == [(click, 1.0)]
    history[click] = 2.0
    table = _sync(table, client, click + timedelta(days=CONVERSION_LAG_DAYS + 1))
    assert [(row["date"], row["conversions"]) for row in table] == [(click, 2.0)]
    history[click] = 3.0
    later = click + timedelta(days=CONVERSION_LAG_DAYS + 2)
    history[later - timedelta(days=1)] = 1.0  # another day keeps the customer's window non-empty
    table = _sync(table, client, later)
    assert (click, 2.0) in [(row["date"], row["conversions"]) for row in table]


def test_a_click_day_whose_rows_vanish_on_day_thirty_one_is_cleared_and_on_day_thirty_two_is_kept() -> None:
    """Invalid-click credits can take a day's rows away. The run of day + 31 still holds the day and clears
    it; the run of day + 32 no longer asks for it, so a vanished row seen only then stays."""
    day = date(2026, 12, 31)
    for offset, kept in ((RE_PULL_DAYS, False), (RE_PULL_DAYS + 1, True)):
        today = day + timedelta(days=offset)
        other_day = today - timedelta(days=1)
        table = [_stored(CUSTOMER, day, 1.0)]
        table = _sync(table, HistoryClient({CUSTOMER: {other_day: 1.0}}), today)
        assert (day in {row["date"] for row in table}) is kept, (offset, today)


def test_two_consecutive_daily_runs_hand_the_oldest_day_out_of_the_window() -> None:
    """Run T clears T - 31 when it comes back empty; run T + 1 never asks for T - 31 again."""
    today = date(2027, 1, 1)
    client = HistoryClient({CUSTOMER: {today - timedelta(days=1): 1.0, today: 1.0}})
    first = _pull(client, today)
    second = _pull(client, today + timedelta(days=1))
    assert _cleared(first)[0] == today - timedelta(days=RE_PULL_DAYS)
    assert _cleared(second)[0] == today - timedelta(days=RE_PULL_DAYS - 1)
    assert today - timedelta(days=RE_PULL_DAYS) not in {row["date"] for row in second}
