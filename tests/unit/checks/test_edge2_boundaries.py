"""Round-2 edge cases at the calendar and precision boundaries: DST folds, the UTC day edge, leap days,
month ends, LinkedIn's version window, and fractional tolerances.
"""

from __future__ import annotations

import re
from datetime import date, datetime, timedelta, timezone
from zoneinfo import ZoneInfo

import pytest

from omw.checks import Status, expiry_checks, overcount_checks, rowcount_checks, run_checks
from omw.checks.expiry import VERSION_WARN_DAYS
from omw.checks.freshness import freshness_checks, intraday_freshness_checks
from omw.checks.overcount import OvercountRule, overcount_sql
from omw.checks.rowcount import RowcountRule, rowcount_sql
from tests.unit.checks.conftest import FakeWarehouse

LA = ZoneInfo("America/Los_Angeles")
GA4_LOG = "raw.ga4___sync_windows"
CORE = RowcountRule("ga4", "marts.ga4_core", "core")
RULE = OvercountRule(
    "ga4",
    "marts.ga4_core",
    "marts.ga4_channels",
    "channels",
    ("property_id", "date"),
    ("sessions", "new_users"),
)


def _window(sql: str, alias: str) -> tuple[date, date]:
    (start, end) = re.findall(rf"BETWEEN '([\d-]+)' AND '([\d-]+)'\) AS {alias}", sql)[0]
    return date.fromisoformat(start), date.fromisoformat(end)


# --- DST and the UTC day edge ---------------------------------------------------------------------------


@pytest.mark.parametrize(("fold", "age"), [(0, 2.0), (1, 3.0)])
def test_the_repeated_hour_of_a_dst_fall_back_is_two_different_instants(fold: int, age: float) -> None:
    """01:30 on 1 November 2026 happens twice in Los Angeles: 08:30 UTC (PDT) and 09:30 UTC (PST)."""
    now = datetime(2026, 11, 1, 1, 30, tzinfo=LA, fold=fold)
    warehouse = FakeWarehouse({GA4_LOG, "ops.pacing_events"})
    warehouse.when("ops.pacing_events", [])
    warehouse.when(GA4_LOG, [[datetime(2026, 11, 1, 6, 30), 1]])
    run = run_checks(warehouse, now, {"ga4": 30.0}, write=False)
    (result,) = run.results
    assert (result.status, result.observed) == (Status.PASS, age)
    (token_query,) = [q for q in warehouse.queries if "ops.pacing_events" in q]
    assert f"recorded_at >= '2026-10-31 0{8 + fold}:30:00'" in token_query


@pytest.mark.parametrize(("fold", "age"), [(0, 2.0), (1, 1.0)])
def test_an_aware_last_sync_inside_a_dst_fold_is_converted_by_its_fold(fold: int, age: float) -> None:
    """Regression of the round-1 fix (an aware ``last`` is converted, not stripped) on the one hour where
    the wall clock alone does not name the instant."""
    last = datetime(2026, 11, 1, 1, 30, tzinfo=LA, fold=fold)  # 08:30 or 09:30 UTC
    now = datetime(2026, 11, 1, 10, 30)
    warehouse = FakeWarehouse({GA4_LOG})
    warehouse.when("WHERE mode = 'today'", [[last, 2]])
    warehouse.when(GA4_LOG, [[last, 2]])
    (daily,) = freshness_checks(warehouse, now, {"ga4": 30.0}, warehouse.objects)
    (hourly,) = intraday_freshness_checks(warehouse, now, {"ga4": 3.0}, warehouse.objects)
    assert daily.observed == hourly.observed == age


def test_the_expiry_day_is_the_utc_day_even_when_the_host_has_moved_on() -> None:
    """07:00 on 19 November in Perth is still 18 November in UTC: a credential ending on the 18th is on its
    last valid day (warn), not expired (fail)."""
    warehouse = FakeWarehouse()
    now = datetime(2026, 11, 19, 7, 0, tzinfo=timezone(timedelta(hours=8)))
    run = run_checks(warehouse, now, {}, write=False, expiries={"stripe": "2026-11-18"})
    (result,) = run.results
    assert (result.check, result.status, result.observed) == ("expiry", Status.WARN, 0.0)


def test_one_second_past_utc_midnight_moves_every_window_by_a_day() -> None:
    windows = []
    for now in (datetime(2026, 12, 31, 23, 59, 59), datetime(2027, 1, 1, 0, 0, 0)):
        warehouse = FakeWarehouse({"marts.ga4_core", "marts.ga4_channels"})
        warehouse.when("marts.ga4_channels", [[3, 0, 1.0, 0, 1.0]])
        warehouse.when("marts.ga4_core", [[7, 7]])
        run_checks(warehouse, now, {}, write=False)
        overcount_q = next(q for q in warehouse.queries if "marts.ga4_channels" in q)
        rowcount_q = next(q for q in warehouse.queries if "countIf(date BETWEEN" in q)
        since = re.findall(r"WHERE date >= '([\d-]+)'", overcount_q)
        windows.append((since, _window(rowcount_q, "current_rows")))
    assert windows[0] == (["2026-12-03"] * 2, (date(2026, 12, 24), date(2026, 12, 30)))
    assert windows[1] == (["2026-12-04"] * 2, (date(2026, 12, 25), date(2026, 12, 31)))


# --- leap days and month ends ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("today", "current", "previous"),
    [
        (date(2028, 3, 1), (date(2028, 2, 23), date(2028, 2, 29)), (date(2028, 2, 16), date(2028, 2, 22))),
        (date(2027, 3, 1), (date(2027, 2, 22), date(2027, 2, 28)), (date(2027, 2, 15), date(2027, 2, 21))),
        (date(2028, 3, 7), (date(2028, 2, 29), date(2028, 3, 6)), (date(2028, 2, 22), date(2028, 2, 28))),
        (date(2026, 5, 1), (date(2026, 4, 24), date(2026, 4, 30)), (date(2026, 4, 17), date(2026, 4, 23))),
    ],
)
def test_rowcount_windows_across_a_leap_day_and_a_month_end(
    today: date, current: tuple[date, date], previous: tuple[date, date]
) -> None:
    sql = rowcount_sql(CORE, today)
    assert _window(sql, "current_rows") == current
    assert _window(sql, "previous_rows") == previous


@pytest.mark.parametrize(
    ("today", "since"),
    [(date(2028, 3, 28), "2028-02-29"), (date(2027, 3, 28), "2027-02-28"), (date(2028, 3, 1), "2028-02-02")],
)
def test_the_overcount_window_start_across_a_leap_day(today: date, since: str) -> None:
    warehouse = FakeWarehouse()
    warehouse.when("marts.ga4_channels", [[3, 0, 1.0, 0, 1.0]])
    (result,) = overcount_checks(warehouse, today, (RULE,))
    assert warehouse.queries[0].count(f"WHERE date >= '{since}'") == 2
    assert result.detail == "3 groups within 1% of core on sessions, new_users"


def test_a_leap_day_expiry_is_read_and_a_non_leap_one_fails_loudly() -> None:
    (leap,) = expiry_checks({"twenty": "2028-02-29"}, date(2028, 2, 15))
    assert (leap.status, leap.observed) == (Status.WARN, 14.0)
    (past,) = expiry_checks({"twenty": "2028-02-29"}, date(2028, 3, 1))
    assert (past.status, past.observed) == (Status.FAIL, -1.0)
    (bad,) = expiry_checks({"twenty": "2027-02-29"}, date(2027, 2, 1))
    assert bad.status is Status.FAIL and "as an ISO date (YYYY-MM-DD)" in bad.detail


@pytest.mark.parametrize("value", ["2027-13-01", "2027-00-10", "2027-04-31", "'2027-04-01'", "2027-04-01;"])
def test_a_malformed_expiry_never_passes(value: str) -> None:
    (result,) = expiry_checks({"stripe": value}, date(2026, 11, 18))
    assert result.status is Status.FAIL and repr(value) in result.detail


def test_far_future_and_far_past_expiries_are_plain_day_counts() -> None:
    far, ancient = expiry_checks(
        {"stripe": "9999-12-31", "ga4": "0001-01-01"}, date(2026, 11, 18), warn_days=10**6
    )
    assert far.status is Status.PASS and far.observed == float((date(9999, 12, 31) - date(2026, 11, 18)).days)
    assert ancient.status is Status.FAIL and ancient.observed < 0


# --- LinkedIn's version window --------------------------------------------------------------------------


@pytest.mark.xfail(
    strict=True,
    reason="BUG: the LinkedIn api_version row warns from 2027-06-02 (121 days, 'months_left' rounds down) "
    "while its own `expected` says 93 days and DEPLOY.md says three months before support ends",
)
def test_the_version_row_warns_inside_the_window_it_states() -> None:
    """DEPLOY.md: "the same check warns three months before the version leaves support". The row's
    ``expected`` is "the days ahead an expiry warns" (ops comment), so a warning may not start before it."""
    sunset = date(2027, 10, 1)  # 202610 + 12 months
    day = sunset - timedelta(days=200)
    while day < sunset:
        (row,) = expiry_checks({"linkedin_ads": None}, day, linkedin_version="202610")
        assert row.expected == float(VERSION_WARN_DAYS)
        if row.status is Status.WARN:
            assert row.observed <= row.expected, (day, row.observed, row.detail)
        day += timedelta(days=1)
    (four_months,) = expiry_checks({"linkedin_ads": None}, date(2027, 6, 2), linkedin_version="202610")
    assert four_months.status is Status.PASS, four_months.detail
    (three_months,) = expiry_checks({"linkedin_ads": None}, date(2027, 7, 1), linkedin_version="202610")
    assert three_months.status is Status.WARN, three_months.detail


def test_the_version_row_fails_from_the_sunset_day_on() -> None:
    for day, observed in ((date(2027, 9, 30), 1.0), (date(2027, 10, 1), 0.0), (date(2028, 2, 29), -151.0)):
        (row,) = expiry_checks({"linkedin_ads": None}, day, linkedin_version="202610")
        assert row.observed == observed
        assert row.status is (Status.WARN if observed > 0 else Status.FAIL), (day, row.detail)


# --- precision ------------------------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("tolerance", "bound", "percent"),
    [(0.015, "1.015", "1.5%"), (0.0, "1.0", "0%"), (0.25, "1.25", "25%"), (0.0025, "1.0025", "0.25%")],
)
def test_a_fractional_tolerance_is_the_same_number_in_the_sql_the_bound_and_the_detail(
    tolerance: float, bound: str, percent: str
) -> None:
    """Regression of the round-1 fix (the detail states the tolerance as configured), for values whose
    binary floating-point form is not exact."""
    sql = overcount_sql(RULE, date(2027, 1, 1), tolerance)
    assert f"core_sessions * {bound}) AS violations_sessions" in sql
    warehouse = FakeWarehouse()
    warehouse.when("marts.ga4_channels", [[8, 0, 1.0, 0, 1.0]])
    (result,) = overcount_checks(warehouse, date(2027, 1, 10), (RULE,), tolerance=tolerance)
    assert result.expected == 1 + tolerance
    assert result.detail == f"8 groups within {percent} of core on sessions, new_users"


def test_row_counts_past_the_32_bit_range_keep_their_verdict(warehouse: FakeWarehouse) -> None:
    big = 3 * 2**32
    warehouse.when("marts.ga4_core", [[big, big // 3]])
    (result,) = rowcount_checks(warehouse, date(2027, 1, 10), (CORE,))
    assert (result.status, result.observed, result.expected) == (Status.PASS, float(big), float(big // 3))
    warehouse.answers.clear()
    warehouse.when("marts.ga4_core", [[big + 3, big // 3]])
    (over,) = rowcount_checks(warehouse, date(2027, 1, 10), (CORE,))
    assert over.status is Status.WARN and over.detail.endswith("(x3.00)")
