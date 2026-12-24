"""Edge cases of one job's run: hourly alerts against history, retries, the run row, and LiveMode."""

from __future__ import annotations

import sys
from datetime import UTC, date, datetime, timedelta, timezone
from types import ModuleType
from typing import Any

import pytest

from omw.checks.expiry import CHECK as EXPIRY_CHECK
from omw.checks.results import CheckResult, Status
from omw.checks.runner import CheckRun
from omw.scheduler import modes, sync
from omw.scheduler.jobs import Job, build_plan, job_named
from omw.scheduler.loop import Scheduler
from omw.scheduler.modes import LiveMode, SyncFailedError, last_row_counts
from omw.scheduler.notify import Notifier
from omw.scheduler.runs import DETAIL_LIMIT, SYNC_RUNS, Outcome, RunStatus
from omw.scheduler.sync import run_job
from tests.unit.checks.conftest import FakeWarehouse
from tests.unit.scheduler.conftest import kinds

SLOT = datetime(2026, 11, 18, 4, 25, tzinfo=UTC)


class Mode:
    """A mode whose sync loads a fixed count or raises, with no budgets of its own."""

    name = "edge"

    def __init__(self, warehouse: FakeWarehouse, error: Exception | None = None) -> None:
        self.warehouse = warehouse
        self.error = error
        self.counts: dict[str, int] = {"people": 3, "_dlt_loads": 1}

    def client(self) -> Any:
        return self.warehouse

    def sync(self, job: Any) -> dict[str, int]:
        if self.error is not None:
            raise self.error
        return dict(self.counts)

    def today(self) -> date | None:
        return None

    def budgets(self) -> dict[str, float] | None:
        return None

    def intraday(self) -> dict[str, float] | None:
        return None

    def expiries(self, source: str) -> dict[str, Any]:
        return {}

    def decision_events(self, sources: set[str]) -> dict[str, str]:
        return {}

    def child_args(self) -> list[str]:
        return []


def expiring(source: str) -> CheckRun:
    return CheckRun(
        [CheckResult(source, EXPIRY_CHECK, "credential", Status.WARN, 5.0, 14.0, "API key expires in 5 days")]
    )


def history(warehouse: FakeWarehouse, rows: list[list[Any]]) -> None:
    """What ``RunStore.last_runs`` reads back: job, status, started_at, slot (unix seconds), detail."""
    warehouse.answers.insert(0, (lambda sql: "argMax(status, started_at)" in sql, rows))
    warehouse.answers.append((lambda sql: "FROM ops.check_verdicts" in sql, []))


def unix(at: datetime) -> int:
    return int(at.timestamp())


@pytest.fixture
def checks_return(monkeypatch: pytest.MonkeyPatch) -> list[CheckRun]:
    """The post-sync checks answer whatever the test puts here (nothing: no results)."""
    answers: list[CheckRun] = []
    monkeypatch.setattr(sync, "run_checks", lambda _client, **_: answers[0] if answers else CheckRun())
    return answers


def test_twenty_warns_of_its_expiry_on_its_first_run_of_the_utc_day_only(
    warehouse: FakeWarehouse, notifier: Notifier, checks_return: list[CheckRun]
) -> None:
    checks_return.append(expiring("twenty"))
    same_day = SLOT - timedelta(hours=1)
    history(warehouse, [["twenty", "ok", unix(same_day), unix(same_day), "3 rows"]])
    assert run_job(job_named("twenty"), Mode(warehouse), notifier, SLOT, "schedule").exit_code == 0
    assert notifier.sent == []  # it already warned earlier today

    yesterday = SLOT.replace(hour=0, minute=0) - timedelta(minutes=35)  # 23:25 the day before
    other = FakeWarehouse()
    history(other, [["twenty", "ok", unix(yesterday), unix(yesterday), "3 rows"]])
    assert run_job(job_named("twenty"), Mode(other), notifier, SLOT, "schedule").exit_code == 0
    assert kinds(notifier) == [("expiry_warning", "twenty")]
    assert notifier.sent[0].severity == "warning" and notifier.sent[0].summary == "API key expires in 5 days"


def test_twenty_warns_when_it_has_no_run_history(
    warehouse: FakeWarehouse, notifier: Notifier, checks_return: list[CheckRun]
) -> None:
    checks_return.append(expiring("twenty"))
    history(warehouse, [])
    run_job(job_named("twenty"), Mode(warehouse), notifier, SLOT, "schedule")
    assert kinds(notifier) == [("expiry_warning", "twenty")]


def test_an_hourly_today_job_leaves_expiry_warnings_to_the_daily_job(
    warehouse: FakeWarehouse, notifier: Notifier, checks_return: list[CheckRun]
) -> None:
    checks_return.append(expiring("stripe"))
    history(warehouse, [])
    assert run_job(job_named("stripe_today"), Mode(warehouse), notifier, SLOT, "schedule").exit_code == 0
    assert notifier.sent == []
    assert run_job(job_named("stripe"), Mode(warehouse), notifier, SLOT, "schedule").exit_code == 0
    assert kinds(notifier) == [("expiry_warning", "stripe")]


def test_a_slot_given_with_an_offset_is_judged_on_its_utc_day(
    warehouse: FakeWarehouse, notifier: Notifier, checks_return: list[CheckRun]
) -> None:
    """``omw sync twenty --slot 2026-11-19T07:25:00+08:00`` is 23:25 UTC on the 18th: the same UTC day as the
    22:25 run before it, so no second warning that day."""
    checks_return.append(expiring("twenty"))
    earlier = datetime(2026, 11, 18, 22, 25, tzinfo=UTC)
    history(warehouse, [["twenty", "ok", unix(earlier), unix(earlier), "3 rows"]])
    perth = datetime(2026, 11, 19, 7, 25, tzinfo=timezone(timedelta(hours=8)))
    run_job(job_named("twenty"), Mode(warehouse), notifier, perth, "manual")
    assert notifier.sent == []


def test_an_hourly_job_whose_history_cannot_be_read_alerts(
    warehouse: FakeWarehouse, notifier: Notifier
) -> None:
    """No canned answer for the run log or the verdicts: the failure is news, never silenced."""
    outcome = run_job(job_named("stripe_today"), Mode(warehouse, PermissionError("revoked")), notifier, SLOT)
    assert outcome.exit_code == 1 and kinds(notifier) == [("sync_failed", "stripe_today")]
    assert notifier.sent[0].summary == "PermissionError: revoked"


def test_an_hourly_job_alerts_again_once_it_had_recovered(
    warehouse: FakeWarehouse, notifier: Notifier, checks_return: list[CheckRun]
) -> None:
    earlier = SLOT - timedelta(hours=1)
    history(warehouse, [["stripe_today", "ok", unix(earlier), unix(earlier), "9 rows"]])
    run_job(job_named("stripe_today"), Mode(warehouse, ConnectionError("503")), notifier, SLOT)
    assert kinds(notifier) == [("sync_failed", "stripe_today")]


def test_an_hourly_job_that_crashed_last_time_alerts_when_it_now_fails(
    warehouse: FakeWarehouse, notifier: Notifier, checks_return: list[CheckRun]
) -> None:
    """A crash is not the failure the alert was about: an exception now is news."""
    earlier = SLOT - timedelta(hours=1)
    history(warehouse, [["stripe_today", "crashed", unix(earlier), unix(earlier), "ran out of time"]])
    run_job(job_named("stripe_today"), Mode(warehouse, ConnectionError("503")), notifier, SLOT)
    assert kinds(notifier) == [("sync_failed", "stripe_today")]


def test_twenty_on_a_daily_schedule_is_given_retries_by_the_loop() -> None:
    plan = build_plan({"twenty": "05:00"})
    twenty = next(p for p in plan if p.job.name == "twenty")
    loop = Scheduler(plan, lambda *_: 0, lambda: None, Notifier(), retries=2)  # type: ignore[arg-type,return-value]
    assert twenty.job.intraday and not twenty.schedule.hourly
    assert loop._retries(twenty) == 2


def test_an_intraday_job_with_retries_left_alerts_once_after_its_last_attempt(
    notifier: Notifier, checks_return: list[CheckRun]
) -> None:
    """``run_job``: while the loop will try the slot again, the hook waits for the last attempt. Three
    attempts at one slot of a source that was fine yesterday: one alert, after the third."""
    yesterday = SLOT - timedelta(days=1)
    runs: list[list[Any]] = [["twenty", "ok", unix(yesterday), unix(yesterday), "3 rows"]]
    mode_error = ConnectionError("503 Service Unavailable")
    seen: list[int] = []
    for left in (2, 1, 0):
        warehouse = FakeWarehouse()
        history(warehouse, [list(row) for row in runs])
        run_job(
            job_named("twenty"), Mode(warehouse, mode_error), notifier, SLOT, "schedule", retries_left=left
        )
        seen.append(len(notifier.sent))
        runs = [["twenty", "failed", unix(SLOT), unix(SLOT), "ConnectionError: 503 Service Unavailable"]]
    assert seen == [0, 0, 1]
    assert kinds(notifier) == [("sync_failed", "twenty")]


def test_an_intraday_job_on_a_daily_schedule_that_keeps_failing_alerts_once(
    notifier: Notifier, checks_return: list[CheckRun]
) -> None:
    """Yesterday's slot of Twenty (``"05:00"``) failed and alerted. Today a failure is old news on every
    attempt: whatever the retries (the loop's three attempts, or one under ``schedule run --once``), and
    whether or not an earlier attempt today is the latest run."""
    yesterday = SLOT - timedelta(days=1)
    failed_yesterday = ["twenty", "failed", unix(yesterday), unix(yesterday), "PermissionError: revoked"]
    failed_today = ["twenty", "failed", unix(SLOT), unix(SLOT), "PermissionError: revoked"]
    for latest, left in ((failed_yesterday, 2), (failed_today, 1), (failed_today, 0), (failed_yesterday, 0)):
        warehouse = FakeWarehouse()
        history(warehouse, [list(latest)])
        warehouse.answers.insert(0, (lambda sql: "slot < " in sql, [list(failed_yesterday)]))
        mode = Mode(warehouse, PermissionError("revoked"))
        run_job(job_named("twenty"), mode, notifier, SLOT, "schedule", retries_left=left)
    assert notifier.sent == []


def test_the_run_before_a_slot_is_the_latest_attempt_at_an_earlier_slot(warehouse: FakeWarehouse) -> None:
    from omw.scheduler.runs import RunStore

    earlier = SLOT - timedelta(hours=1)
    warehouse.when("slot < ", [["stripe_today", "crashed", unix(earlier), unix(earlier), "ran out of time"]])
    found = RunStore(warehouse).last_before("stripe_today", SLOT)
    assert found is not None and (found.status, found.slot) == ("crashed", earlier)
    sql = next(q for q in warehouse.queries if "slot < " in q)
    assert "job = 'stripe_today'" in sql and f"toDateTime({unix(SLOT)})" in sql

    same = FakeWarehouse()
    same.when("slot < ", [["stripe_today", "failed", unix(SLOT), unix(SLOT), "503"]])
    assert RunStore(same).last_before("stripe_today", SLOT) is None  # never this slot's own attempts
    with pytest.raises(ValueError, match="job name"):
        RunStore(warehouse).last_before("x' OR 1=1 --", SLOT)


def test_only_dlt_bookkeeping_loaded_is_zero_rows_not_a_negative_or_a_failure(
    warehouse: FakeWarehouse, notifier: Notifier, checks_return: list[CheckRun]
) -> None:
    mode = Mode(warehouse)
    mode.counts = {"_dlt_loads": 1, "_dlt_pipeline_state": 1, "_dlt_version": 1}
    outcome = run_job(job_named("ga4"), mode, notifier, SLOT)
    assert (outcome.status, outcome.rows, outcome.detail) == (RunStatus.OK, 0, "0 rows")


def test_a_run_log_that_cannot_be_written_still_reports_the_job(
    warehouse: FakeWarehouse, notifier: Notifier, checks_return: list[CheckRun]
) -> None:
    def refuse(*_: Any, **__: Any) -> None:
        raise ConnectionError("insert refused")

    warehouse.insert = refuse  # type: ignore[method-assign]
    outcome = run_job(job_named("ga4"), Mode(warehouse, RuntimeError("API down")), notifier, SLOT)
    assert outcome.exit_code == 1 and kinds(notifier) == [("sync_failed", "ga4")]


def test_a_checks_sweep_that_cannot_run_is_a_failed_job_with_an_alert(
    warehouse: FakeWarehouse, notifier: Notifier, monkeypatch: pytest.MonkeyPatch
) -> None:
    def down(_client: Any) -> set[tuple[str, str, str]]:
        raise ConnectionError("connection refused")

    monkeypatch.setattr(sync, "failing_verdicts", down)
    outcome = run_job(job_named("checks"), Mode(warehouse), notifier, SLOT)
    assert (outcome.status, outcome.exit_code) == (RunStatus.FAILED, 1)
    assert kinds(notifier) == [("check_failed", "checks")]
    assert notifier.sent[0].summary == "ConnectionError: connection refused"


def test_a_job_without_a_slot_answers_the_moment_it_started(
    warehouse: FakeWarehouse, notifier: Notifier, checks_return: list[CheckRun]
) -> None:
    started = datetime(2026, 11, 18, 9, 30, tzinfo=UTC)
    outcome = run_job(job_named("ga4"), Mode(warehouse), notifier, clock=lambda: started)
    assert outcome.slot == started and outcome.trigger == "manual"


# --- the run row ------------------------------------------------------------------------------------------


def outcome(**changes: Any) -> Outcome:
    base: dict[str, Any] = {
        "job": "ga4",
        "source": "ga4",
        "status": RunStatus.OK,
        "slot": SLOT,
        "started_at": SLOT,
        "finished_at": SLOT,
    }
    return Outcome(**{**base, **changes})


def test_the_row_stores_instants_in_utc_whatever_zone_they_came_in() -> None:
    perth = timezone(timedelta(hours=8))
    row = outcome(slot=SLOT.astimezone(perth), started_at=datetime(2026, 11, 18, 12, 30, tzinfo=perth)).row()
    assert row[4] == SLOT and row[4].tzinfo == UTC
    assert row[0] == datetime(2026, 11, 18, 4, 30, tzinfo=UTC)


def test_a_naive_slot_from_the_command_line_is_taken_as_utc() -> None:
    naive = datetime.fromisoformat("2026-11-18T04:25:00")
    assert outcome(slot=naive).row()[4] == SLOT


def test_the_row_clamps_negative_rows_and_cuts_a_long_detail() -> None:
    row = outcome(rows=-5, detail="x" * (DETAIL_LIMIT + 500)).row()
    assert row[7] == 0 and len(row[10]) == DETAIL_LIMIT


@pytest.mark.parametrize(
    ("status", "code"),
    [
        (RunStatus.OK, 0),
        (RunStatus.SKIPPED, 0),
        (RunStatus.FAILED, 1),
        (RunStatus.CRASHED, 1),
        (RunStatus.CHECK_FAILED, 3),
    ],
)
def test_each_status_has_its_exit_code(status: RunStatus, code: int) -> None:
    assert outcome(status=status).exit_code == code


def test_the_slot_states_read_back_as_utc_and_settled_by_any_attempt(warehouse: FakeWarehouse) -> None:
    from omw.scheduler.runs import RunStore

    warehouse.when(
        "countIf(status NOT IN", [["ga4", unix(SLOT), 3, 0, unix(SLOT) + 3600], ["stripe", 0, 1, 1, 0]]
    )
    states = RunStore(warehouse).slot_states()
    assert states["ga4"].slot == SLOT and states["ga4"].slot.tzinfo == UTC
    assert (states["ga4"].attempts, states["ga4"].settled) == (3, False)
    assert states["ga4"].finished_at == SLOT + timedelta(hours=1)
    assert states["stripe"].settled
    sql = next(q for q in warehouse.queries if "countIf" in q)
    assert "'failed'" in sql and "'crashed'" in sql and "'check_failed'" not in sql  # only these are retried


def test_the_run_log_table_is_created_once_per_store(warehouse: FakeWarehouse) -> None:
    from omw.scheduler.runs import RunStore

    store = RunStore(warehouse)
    store.record(outcome())
    created = len(warehouse.commands)
    store.record(outcome())
    assert len(warehouse.commands) == created and created > 0
    assert [entry[0] for entry in warehouse.inserted] == [SYNC_RUNS, SYNC_RUNS]


# --- LiveMode ---------------------------------------------------------------------------------------------

FAKE_PIPELINE = "omw_edge_fake_pipeline"


def fake_job() -> Job:
    return Job("ga4", "sync", "04:15", "fake", "ga4", FAKE_PIPELINE, ("daily",))


def install(monkeypatch: pytest.MonkeyPatch, code: Any) -> list[list[str]]:
    calls: list[list[str]] = []
    module = ModuleType(FAKE_PIPELINE)
    module.PIPELINE_NAME = "edge_fake"  # type: ignore[attr-defined]

    def main(argv: list[str]) -> Any:
        calls.append(argv)
        return code

    module.main = main  # type: ignore[attr-defined]
    monkeypatch.setitem(sys.modules, FAKE_PIPELINE, module)
    return calls


def test_live_mode_runs_the_pipeline_main_with_the_cadence_and_reads_its_counts(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    calls = install(monkeypatch, 0)
    monkeypatch.setattr(
        modes, "last_row_counts", lambda name: {"ga4___core": 12} if name == "edge_fake" else {}
    )
    assert LiveMode().sync(fake_job()) == {"ga4___core": 12}
    assert calls == [["daily"]]


@pytest.mark.parametrize("code", [1, 2, 3])
def test_live_mode_turns_a_non_zero_exit_code_into_a_failure(
    monkeypatch: pytest.MonkeyPatch, code: int
) -> None:
    install(monkeypatch, code)
    with pytest.raises(SyncFailedError, match=f"{FAKE_PIPELINE} daily ended with exit code {code}"):
        LiveMode().sync(fake_job())


def test_a_pipeline_without_a_trace_has_no_counts_and_does_not_fail(monkeypatch: pytest.MonkeyPatch) -> None:
    def missing(name: str) -> Any:
        raise RuntimeError(f"no pipeline {name}")

    monkeypatch.setattr(modes.dlt, "attach", missing)
    assert last_row_counts("never_ran") == {}
