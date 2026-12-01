"""Round 2 of one job's run: the hook across the retries of one slot, the hourly checks job against its own
history, the round-1 fixes from the side they were not tested from, and hostile error text."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta, timezone
from typing import Any

import pytest

from omw.checks.results import CheckResult, Status
from omw.checks.runner import CheckRun
from omw.scheduler import sync
from omw.scheduler.jobs import job_named
from omw.scheduler.notify import Notifier
from omw.scheduler.runs import DETAIL_LIMIT, SYNC_RUNS, RunStatus
from omw.scheduler.sync import run_job
from tests.unit.checks.conftest import FakeWarehouse
from tests.unit.scheduler.conftest import kinds
from tests.unit.scheduler.test_edge_sync import Mode, expiring, history, unix

SLOT = datetime(2026, 11, 18, 4, 15, tzinfo=UTC)
PERTH = timezone(timedelta(hours=8))


@pytest.fixture
def answers(monkeypatch: pytest.MonkeyPatch) -> list[CheckRun]:
    """The post-sync checks answer the first run put here (no results when empty)."""
    found: list[CheckRun] = []
    monkeypatch.setattr(sync, "run_checks", lambda _client, **_: found[0] if found else CheckRun())
    return found


def failing(source: str) -> CheckRun:
    return CheckRun([CheckResult(source, "freshness", "sync", Status.FAIL, 40.0, 30.0, "last sync 40h ago")])


def with_history(rows: list[list[Any]]) -> FakeWarehouse:
    warehouse = FakeWarehouse()
    history(warehouse, rows)
    return warehouse


# --- the hook across the retries of one slot --------------------------------------------------------------


@pytest.mark.xfail(
    strict=True,
    reason="BUG: sync._alert sends expiry_warning on every attempt of a daily job, also while the loop "
    "promises another attempt (retries_left > 0): one failing slot with an expiring credential sends the "
    "same warning three times, against 'the hook stays quiet until the last attempt has failed too'",
)
def test_an_expiring_credential_warns_once_across_the_retries_of_one_slot(
    notifier: Notifier, answers: list[CheckRun]
) -> None:
    answers.append(expiring("ga4"))
    runs: list[list[Any]] = [
        ["ga4", "ok", unix(SLOT - timedelta(days=1)), unix(SLOT - timedelta(days=1)), "9"]
    ]
    for left in (2, 1, 0):
        mode = Mode(with_history([list(row) for row in runs]), ConnectionError("503 Service Unavailable"))
        run_job(job_named("ga4"), mode, notifier, SLOT, "schedule", retries_left=left)
        runs = [["ga4", "failed", unix(SLOT), unix(SLOT), "ConnectionError: 503 Service Unavailable"]]
    assert sorted(kinds(notifier)) == [("expiry_warning", "ga4"), ("sync_failed", "ga4")]


def test_an_hourly_job_on_a_daily_schedule_reports_a_newly_failing_check_at_once(
    notifier: Notifier, answers: list[CheckRun]
) -> None:
    """Round 1 made an intraday job with retries left keep a failed *sync* quiet. A failed *check* is never
    retried, so it must still alert on the first attempt."""
    answers.append(failing("twenty"))
    warehouse = with_history([])
    outcome = run_job(job_named("twenty"), Mode(warehouse), notifier, SLOT, "schedule", retries_left=2)
    assert outcome.status is RunStatus.CHECK_FAILED and outcome.exit_code == 3
    assert kinds(notifier) == [("check_failed", "twenty")]
    assert notifier.sent[0].details == ("FAIL twenty/freshness/sync: last sync 40h ago",)


def test_the_last_attempt_at_a_slot_given_in_another_zone_is_still_this_slots_news(
    notifier: Notifier, answers: list[CheckRun]
) -> None:
    """Round 1 compares slots as instants: an earlier attempt at 04:15 UTC, and this one passed as
    12:15+08:00, are the same slot. Its earlier attempt stayed quiet for this one, so this one must speak."""
    warehouse = with_history([["stripe_today", "failed", unix(SLOT), unix(SLOT), "ConnectionError: 503"]])
    run_job(
        job_named("stripe_today"), Mode(warehouse, ConnectionError("503")), notifier, SLOT.astimezone(PERTH)
    )
    assert kinds(notifier) == [("sync_failed", "stripe_today")]


def test_an_earlier_slot_given_in_another_zone_is_old_news(
    notifier: Notifier, answers: list[CheckRun]
) -> None:
    earlier = SLOT - timedelta(hours=1)
    warehouse = with_history(
        [["stripe_today", "failed", unix(earlier), unix(earlier), "ConnectionError: 503"]]
    )
    run_job(
        job_named("stripe_today"), Mode(warehouse, ConnectionError("503")), notifier, SLOT.astimezone(PERTH)
    )
    assert notifier.sent == []


@pytest.mark.parametrize(
    ("last", "this", "warns"),
    [
        (datetime(2028, 2, 28, 23, 25), datetime(2028, 2, 29, 0, 25), True),
        (datetime(2028, 2, 29, 0, 25), datetime(2028, 2, 29, 23, 25), False),
        (datetime(2028, 2, 29, 23, 25), datetime(2028, 3, 1, 0, 25), True),
        (datetime(2026, 12, 31, 23, 25), datetime(2027, 1, 1, 0, 25), True),
        (datetime(2026, 11, 30, 23, 59, 59), datetime(2026, 12, 1, 0, 0), True),
    ],
    ids=["into-leap-day", "within-leap-day", "out-of-leap-day", "year-end", "last-second-of-month"],
)
def test_twentys_daily_expiry_warning_follows_the_utc_date_across_calendar_edges(
    notifier: Notifier, answers: list[CheckRun], last: datetime, this: datetime, warns: bool
) -> None:
    answers.append(expiring("twenty"))
    last, this = last.replace(tzinfo=UTC), this.replace(tzinfo=UTC)
    warehouse = with_history([["twenty", "ok", unix(last), unix(last), "3 rows"]])
    run_job(job_named("twenty"), Mode(warehouse), notifier, this, "schedule")
    assert kinds(notifier) == ([("expiry_warning", "twenty")] if warns else [])


# --- the hourly checks job against its own history --------------------------------------------------------


@pytest.mark.xfail(
    strict=True,
    reason="BUG: the hourly `checks` job is not Job.intraday, so run_job never compares it with its earlier "
    "runs: a sweep that cannot run (no grant on ops.check_verdicts, say) alerts check_failed every hour, "
    "24 times a day, while the loop treats the same job's repeated crash as old news",
)
def test_a_checks_sweep_that_keeps_failing_alerts_once(
    notifier: Notifier, monkeypatch: pytest.MonkeyPatch
) -> None:
    def refused(_client: Any) -> set[tuple[str, str, str]]:
        raise PermissionError("pipeline: Not enough privileges on ops.check_verdicts")

    monkeypatch.setattr(sync, "failing_verdicts", refused)
    hour = SLOT.replace(minute=50)
    before = hour - timedelta(hours=1)
    first = with_history([["checks", "check_failed", unix(before), unix(before), "1 pass, 0 warn, 1 fail"]])
    run_job(job_named("checks"), Mode(first), notifier, hour, "schedule")
    second = with_history([["checks", "failed", unix(hour), unix(hour), "PermissionError: pipeline: ..."]])
    run_job(job_named("checks"), Mode(second), notifier, hour + timedelta(hours=1), "schedule")
    assert kinds(notifier) == [("check_failed", "checks")]


# --- hostile text -----------------------------------------------------------------------------------------


def test_a_huge_multi_line_error_is_one_bounded_line_in_the_alert_and_the_run_row(
    notifier: Notifier, answers: list[CheckRun]
) -> None:
    error = RuntimeError(
        "Pipeline step failed\n" + "\n".join(f"  frame {n}: " + "x" * 500 for n in range(50))
    )
    warehouse = FakeWarehouse()
    outcome = run_job(job_named("ga4"), Mode(warehouse, error), notifier, SLOT)
    summary = notifier.sent[0].summary
    assert summary == "RuntimeError: Pipeline step failed" and "\n" not in outcome.detail
    _, rows, columns = next(entry for entry in warehouse.inserted if entry[0] == SYNC_RUNS)
    row = dict(zip(columns, rows[0], strict=True))
    assert len(row["detail"]) <= DETAIL_LIMIT and row["status"] == "failed"


def test_a_long_single_line_error_is_cut_to_the_alert_limit(
    notifier: Notifier, answers: list[CheckRun]
) -> None:
    outcome = run_job(job_named("ga4"), Mode(FakeWarehouse(), ValueError("é" * 5000)), notifier, SLOT)
    assert len(notifier.sent[0].summary) == 600 and outcome.exit_code == 1
    assert notifier.sent[0].summary.startswith("ValueError: éé")


def test_a_very_large_load_is_counted_exactly(notifier: Notifier, answers: list[CheckRun]) -> None:
    mode = Mode(FakeWarehouse())
    mode.counts = {"events": 2**53 + 1, "sessions": 10**12, "_dlt_loads": 10**18}
    outcome = run_job(job_named("ga4"), mode, notifier, SLOT)
    assert outcome.rows == 2**53 + 1 + 10**12
    assert outcome.detail == f"{2**53 + 1 + 10**12:,} rows"
