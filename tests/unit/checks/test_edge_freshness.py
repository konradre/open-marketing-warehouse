"""Edge cases of the freshness and intraday_freshness checks (DESIGN.md §5, §7).

Freshness is "the last successful sync within its budget"; a dead token or a silent empty pull fails it.
Times the driver returns, and the ``now`` a caller passes, are instants: the zone they carry must not move
the age or the token window.
"""

from __future__ import annotations

from datetime import UTC, datetime, timedelta, timezone

from omw.checks import Status
from omw.checks.freshness import (
    DEFAULT_BUDGET_HOURS,
    INTRADAY_SOURCES,
    freshness_checks,
    freshness_row,
    intraday_freshness_checks,
    token_events_sql,
)
from tests.unit.checks.conftest import FakeWarehouse

NOW = datetime(2026, 11, 1, 2, 30)
PERTH = timezone(timedelta(hours=8))
GA4_LOG = "raw.ga4___sync_windows"


def one_source(
    last: object, runs: int, budget: float = 30.0, now: datetime = NOW
) -> tuple[Status, float, str]:
    warehouse = FakeWarehouse({GA4_LOG})
    warehouse.when(GA4_LOG, [[last, runs]])
    (result,) = freshness_checks(warehouse, now, {"ga4": budget}, warehouse.objects)
    assert (result.source, result.check, result.report, result.expected) == (
        "ga4",
        "freshness",
        "sync",
        budget,
    )
    return result.status, result.observed, result.detail


def test_the_budget_is_inclusive_and_one_minute_over_it_fails() -> None:
    assert one_source(NOW - timedelta(hours=30), 4)[:2] == (Status.PASS, 30.0)
    status, observed, detail = one_source(NOW - timedelta(hours=30, minutes=1), 4)
    assert (status, observed) == (Status.FAIL, 30.02)
    assert detail == "last sync 30.0h ago, budget 30h"


def test_a_sync_log_with_no_successful_run_fails_as_never_synced() -> None:
    """A run that pulled nothing writes no log row, so a source whose every run came back empty has an empty
    log: that silent empty pull is a failure, not a pass."""
    status, observed, detail = one_source(None, 0)
    assert (status, observed, detail) == (Status.FAIL, 0.0, "never synced: empty sync log")


def test_a_source_with_only_hourly_runs_is_never_fresh() -> None:
    """Only ``today`` runs succeeded: the daily-and-weekly query (``mode != 'today'``) finds nothing."""
    warehouse = FakeWarehouse({"raw.stripe___sync_windows"})
    warehouse.when("raw.stripe___sync_windows WHERE mode != 'today'", [[None, 0]])
    (result,) = freshness_checks(warehouse, NOW, {"stripe": 30.0}, warehouse.objects)
    assert result.status is Status.FAIL and result.detail == "never synced: empty sync log"
    assert "stripe" in INTRADAY_SOURCES


def test_the_token_window_is_the_last_24_hours_across_a_month_boundary() -> None:
    assert "recorded_at >= '2026-10-31 02:30:00'" in token_events_sql(NOW - timedelta(days=1))
    warehouse = FakeWarehouse({GA4_LOG, "ops.pacing_events"})
    warehouse.when("ops.pacing_events", [])
    warehouse.when(GA4_LOG, [[NOW - timedelta(hours=2), 1]])
    freshness_checks(warehouse, NOW, {"ga4": 30.0}, warehouse.objects)
    (token_query,) = [q for q in warehouse.queries if "ops.pacing_events" in q]
    assert "event = 'token_expired' AND recorded_at >= '2026-10-31 02:30:00'" in token_query


def test_a_token_event_of_a_source_not_checked_adds_no_row() -> None:
    warehouse = FakeWarehouse({GA4_LOG, "ops.pacing_events"})
    warehouse.when("ops.pacing_events", [["meta_ads", "token_expired", "error 190"]])
    warehouse.when(GA4_LOG, [[NOW - timedelta(hours=2), 1]])
    results = freshness_checks(warehouse, NOW, {"ga4": 30.0}, warehouse.objects)
    assert [(r.source, r.status) for r in results] == [("ga4", Status.PASS)]


def test_an_expired_token_wins_over_a_fresh_log_and_keeps_the_age() -> None:
    warehouse = FakeWarehouse({"raw.meta_ads___sync_windows", "ops.pacing_events"})
    warehouse.when("ops.pacing_events", [["meta_ads", "token_expired", "error 190: session expired"]])
    warehouse.when("raw.meta_ads___sync_windows", [[NOW - timedelta(hours=1), 3]])
    (result,) = freshness_checks(warehouse, NOW, {"meta_ads": 30.0}, warehouse.objects)
    assert result.status is Status.FAIL and result.observed == 1.0
    assert result.detail == "token expired: error 190: session expired"


def test_without_a_table_list_every_source_is_queried() -> None:
    warehouse = FakeWarehouse()
    warehouse.when("ops.pacing_events", [])
    warehouse.when("___sync_windows", [[NOW - timedelta(hours=1), 1]])
    results = freshness_checks(warehouse, NOW, {"ga4": 30.0, "twenty": 30.0})
    assert [(r.source, r.status) for r in results] == [("ga4", Status.PASS), ("twenty", Status.PASS)]
    assert sum("___sync_windows" in q for q in warehouse.queries) == 2


def test_the_default_budgets_cover_every_source() -> None:
    warehouse = FakeWarehouse()
    results = freshness_checks(warehouse, NOW, None, set())
    assert {r.source for r in results} == set(DEFAULT_BUDGET_HOURS)
    assert all(r.status is Status.FAIL and r.detail == "never synced: no sync log" for r in results)
    assert warehouse.queries == []  # nothing loaded, nothing to ask


def test_an_empty_budget_map_checks_no_source() -> None:
    """``checked_sources`` drops the sources whose jobs are all ``off``; when that leaves no budget, the
    deployment uses none of them and nothing may be checked, let alone fail as "never synced"."""
    warehouse = FakeWarehouse()
    assert freshness_checks(warehouse, NOW, {}, set()) == []


def test_an_aware_last_sync_in_another_zone_is_the_same_instant() -> None:
    """00:30 UTC written as 08:30+08:00: two hours before 02:30 UTC, not six hours in the future."""
    status, observed, _ = one_source(datetime(2026, 11, 1, 8, 30, tzinfo=PERTH), 1)
    assert (status, observed) == (Status.PASS, 2.0)


def test_an_aware_now_passed_straight_to_the_check_is_the_same_instant() -> None:
    aware_now = datetime(2026, 11, 1, 10, 30, tzinfo=PERTH)  # 02:30 UTC
    warehouse = FakeWarehouse({GA4_LOG, "ops.pacing_events"})
    warehouse.when("ops.pacing_events", [])
    warehouse.when(GA4_LOG, [[datetime(2026, 11, 1, 0, 30), 1]])  # naive UTC, as the driver returns it
    (result,) = freshness_checks(warehouse, aware_now, {"ga4": 30.0}, warehouse.objects)
    (token_query,) = [q for q in warehouse.queries if "ops.pacing_events" in q]
    assert result.observed == 2.0
    assert "recorded_at >= '2026-10-31 02:30:00'" in token_query


NEW_YORK = timezone(timedelta(hours=-5))


def test_an_aware_now_west_of_utc_across_midnight_is_the_same_instant() -> None:
    """21:30-05:00 on 31 Oct is 02:30 UTC on 1 Nov: stripping the zone would put ``now`` five hours early,
    making a sync logged at 00:30 UTC look three hours in the future and the token window start five hours
    early."""
    aware_now = datetime(2026, 10, 31, 21, 30, tzinfo=NEW_YORK)
    warehouse = FakeWarehouse({GA4_LOG, "ops.pacing_events"})
    warehouse.when("ops.pacing_events", [])
    warehouse.when(GA4_LOG, [[datetime(2026, 11, 1, 0, 30), 1]])
    (result,) = freshness_checks(warehouse, aware_now, {"ga4": 30.0}, warehouse.objects)
    (token_query,) = [q for q in warehouse.queries if "ops.pacing_events" in q]
    assert (result.status, result.observed) == (Status.PASS, 2.0)
    assert "recorded_at >= '2026-10-31 02:30:00'" in token_query


def test_an_aware_now_turns_a_stale_source_stale_by_its_utc_age() -> None:
    """Perth 10:30 is 02:30 UTC: a sync at 01:30 UTC the day before is 25h old (not 33h, which would fail),
    and one at 20:00 UTC two days before is 30.5h old and over the 30h budget."""
    aware_now = datetime(2026, 11, 1, 10, 30, tzinfo=PERTH)
    assert one_source(datetime(2026, 10, 31, 1, 30), 1, now=aware_now)[:2] == (Status.PASS, 25.0)
    assert one_source(datetime(2026, 10, 30, 20, 0), 1, now=aware_now)[:2] == (Status.FAIL, 30.5)


def test_an_aware_utc_now_matches_the_naive_utc_now() -> None:
    aware_now = NOW.replace(tzinfo=UTC)
    assert one_source(NOW - timedelta(hours=6), 2, now=aware_now) == one_source(NOW - timedelta(hours=6), 2)


def test_the_token_window_literal_of_an_aware_since_is_its_utc_wall_clock() -> None:
    since = datetime(2026, 10, 31, 10, 30, tzinfo=PERTH)  # 02:30 UTC
    assert "recorded_at >= '2026-10-31 02:30:00'" in token_events_sql(since)
    assert token_events_sql(since) == token_events_sql(datetime(2026, 10, 31, 2, 30))


def test_an_aware_now_inside_the_token_window_still_fails_the_expired_source() -> None:
    warehouse = FakeWarehouse({"raw.meta_ads___sync_windows", "ops.pacing_events"})
    warehouse.when("ops.pacing_events", [["meta_ads", "token_expired", "error 190"]])
    warehouse.when("raw.meta_ads___sync_windows", [[datetime(2026, 11, 1, 1, 30), 3]])
    aware_now = datetime(2026, 11, 1, 10, 30, tzinfo=PERTH)
    (result,) = freshness_checks(warehouse, aware_now, {"meta_ads": 30.0}, warehouse.objects)
    assert (result.status, result.observed, result.detail) == (Status.FAIL, 1.0, "token expired: error 190")


def test_intraday_an_aware_now_is_the_same_instant() -> None:
    """Perth 10:30 is 02:30 UTC: an hourly run at 00:00 UTC is 2.5h old and inside a 3h budget, not 10.5h."""
    warehouse = FakeWarehouse({GA4_LOG})
    warehouse.when("WHERE mode = 'today'", [[datetime(2026, 11, 1, 0, 0), 4]])
    aware_now = datetime(2026, 11, 1, 10, 30, tzinfo=PERTH)
    (result,) = intraday_freshness_checks(warehouse, aware_now, {"ga4": 3.0}, warehouse.objects)
    assert (result.status, result.observed) == (Status.PASS, 2.5)


def test_the_detail_states_a_fractional_budget_as_configured() -> None:
    _, _, detail = one_source(NOW - timedelta(hours=1), 1, budget=1.5)
    assert detail == "last sync 1.0h ago, budget 1.5h"


def test_freshness_row_is_the_agents_view_of_a_result() -> None:
    warehouse = FakeWarehouse({GA4_LOG})
    warehouse.when(GA4_LOG, [[NOW - timedelta(hours=6), 2]])
    (result,) = freshness_checks(warehouse, NOW, {"ga4": 30.0}, warehouse.objects)
    assert freshness_row(result) == {
        "source": "ga4",
        "age_hours": 6.0,
        "budget_hours": 30.0,
        "status": Status.PASS,
    }


def test_intraday_budget_is_inclusive_and_queries_every_source_without_a_table_list() -> None:
    warehouse = FakeWarehouse()
    warehouse.when("raw.meta_ads___sync_windows WHERE mode = 'today'", [[NOW - timedelta(hours=3), 5]])
    warehouse.when("raw.ga4___sync_windows WHERE mode = 'today'", [[NOW - timedelta(hours=3, minutes=1), 5]])
    results = intraday_freshness_checks(warehouse, NOW, {"meta_ads": 3.0, "ga4": 3.0})
    assert [(r.source, r.status, r.observed, r.expected) for r in results] == [
        ("meta_ads", Status.PASS, 3.0, 3.0),
        ("ga4", Status.FAIL, 3.02, 3.0),
    ]
    assert len(warehouse.queries) == 2


def test_intraday_with_a_log_but_no_hourly_run_fails() -> None:
    warehouse = FakeWarehouse({GA4_LOG})
    warehouse.when("WHERE mode = 'today'", [[None, 0]])
    (result,) = intraday_freshness_checks(warehouse, NOW, {"ga4": 3.0}, warehouse.objects)
    assert (result.status, result.observed, result.detail) == (Status.FAIL, 0.0, "no hourly sync logged yet")


def test_intraday_with_no_budgets_checks_nothing() -> None:
    warehouse = FakeWarehouse()
    assert intraday_freshness_checks(warehouse, NOW, {}) == [] and warehouse.queries == []


def test_intraday_aware_last_run_in_another_zone_is_the_same_instant() -> None:
    warehouse = FakeWarehouse({GA4_LOG})
    warehouse.when("WHERE mode = 'today'", [[datetime(2026, 11, 1, 9, 30, tzinfo=PERTH), 4]])  # 01:30 UTC
    (result,) = intraday_freshness_checks(warehouse, NOW, {"ga4": 3.0}, warehouse.objects)
    assert (result.status, result.observed) == (Status.PASS, 1.0)
