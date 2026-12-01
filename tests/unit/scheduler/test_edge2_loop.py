"""Round 2 of the loop's edge cases: retry boundaries, idempotent ticks, a run log lost mid-tick and the
restart after it, DST clocks, the round-1 alerting fixes on other jobs, and what the heartbeat and the hook
must never break."""

from __future__ import annotations

import contextlib
import smtplib
from datetime import UTC, datetime, timedelta
from email.message import EmailMessage
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

import pytest

from omw.scheduler.jobs import Job, build_plan, job_named
from omw.scheduler.loop import Scheduler, subprocess_launcher
from omw.scheduler.notify import AlertConfig, Notifier
from omw.scheduler.runs import EXIT_FAILED, Outcome, RunStatus
from tests.unit.scheduler.conftest import MemoryStore, kinds
from tests.unit.scheduler.test_edge_loop import FakeProcess, Launcher, only, patch_process

SUNDAY_NOON = datetime(2026, 11, 22, 12, 0, tzinfo=UTC)
GA4_SLOT = datetime(2026, 11, 22, 4, 15, tzinfo=UTC)


def loop(
    store: MemoryStore,
    launcher: Any,
    notifier: Notifier,
    clock: list[datetime],
    schedule: dict[str, str],
    **kwargs: Any,
) -> Scheduler:
    settings: dict[str, Any] = {"retries": 2, "retry_after": timedelta(minutes=30)}
    return Scheduler(
        build_plan(schedule),
        launcher,
        lambda: store,  # type: ignore[arg-type,return-value]
        notifier,
        clock=lambda: clock[0],
        **{**settings, **kwargs},
    )


class Timed(Launcher):
    """Records each run as ending at the loop's clock, so the retry pause counts from a real end time."""

    def __init__(
        self, store: MemoryStore, clock: list[datetime], codes: dict[str, int] | None = None
    ) -> None:
        super().__init__(store, codes)
        self.clock = clock

    def __call__(self, job: Job, slot: datetime, retries_left: int = 0) -> int:
        self.started.append((job.name, slot, retries_left))
        code = self.codes.get(job.name, 0)
        status = {0: RunStatus.OK, EXIT_FAILED: RunStatus.FAILED}.get(code)
        if status is not None:
            at = self.clock[0]
            # omw sync logs a run it cannot write and still exits with its code
            with contextlib.suppress(ConnectionError):
                self.store.record(Outcome(job.name, job.source, status, slot, at, at, "schedule"))
        return code


# --- retries ---------------------------------------------------------------------------------------------


def test_a_retry_is_due_exactly_when_the_pause_has_passed_not_a_second_before(
    store: MemoryStore, notifier: Notifier
) -> None:
    clock = [SUNDAY_NOON]
    launcher = Timed(store, clock, {"ga4": EXIT_FAILED})
    scheduler = loop(store, launcher, notifier, clock, only(ga4="04:15"))
    scheduler.tick()
    clock[0] = SUNDAY_NOON + timedelta(minutes=30) - timedelta(seconds=1)
    assert scheduler.tick() == {}
    clock[0] = SUNDAY_NOON + timedelta(minutes=30)
    assert scheduler.tick() == {"ga4": 1}
    assert [left for _, _, left in launcher.started] == [2, 1]


def test_a_second_identical_tick_starts_nothing_and_a_restart_at_the_same_instant_neither(
    store: MemoryStore, notifier: Notifier
) -> None:
    clock = [SUNDAY_NOON]
    launcher = Timed(store, clock, {"ga4": EXIT_FAILED})
    schedule = only(ga4="04:15", stripe="04:30", checks="*:50")
    first = loop(store, launcher, notifier, clock, schedule)
    assert set(first.tick()) == {"ga4", "stripe", "checks"}
    rows = len(store.outcomes)
    assert first.tick() == {}
    assert loop(store, launcher, notifier, clock, schedule).tick() == {}
    assert len(store.outcomes) == rows and len(launcher.started) == 3
    assert notifier.sent == []


def test_zero_retry_minutes_retries_on_the_loops_next_pass(store: MemoryStore, notifier: Notifier) -> None:
    """Round 1 kept ``retry_minutes = 0``: the loop's own sleep then decides when the retry runs, at most a
    minute later, and the last attempt is still told it is the last."""
    clock = [SUNDAY_NOON.replace(minute=40)]
    launcher = Timed(store, clock, {"ga4": EXIT_FAILED})
    naps: list[float] = []

    class StopLoopError(Exception):
        pass

    def sleep(seconds: float) -> None:
        naps.append(seconds)
        if len(naps) == 4:
            raise StopLoopError
        clock[0] += timedelta(seconds=seconds)

    scheduler = loop(
        store, launcher, notifier, clock, only(ga4="04:15"), retry_after=timedelta(0), sleep=sleep
    )
    with pytest.raises(StopLoopError):
        scheduler.run()
    assert [left for _, _, left in launcher.started] == [2, 1, 0]
    assert all(0 < nap <= 60 for nap in naps)
    assert kinds(notifier) == []  # the launcher stands in for omw sync, which fires the hook itself


# --- a run log lost mid-tick, and the restart after it ----------------------------------------------------


def test_a_run_log_lost_mid_tick_neither_stops_the_tick_nor_repeats_a_run_and_a_restart_resumes(
    store: MemoryStore, notifier: Notifier
) -> None:
    clock = [SUNDAY_NOON]
    schedule = only(search_console="03:00", ga4="04:15", stripe="04:30")

    class Dropping(Timed):
        def __call__(self, job: Job, slot: datetime, retries_left: int = 0) -> int:
            code = super().__call__(job, slot, retries_left)
            store.down = True  # the warehouse goes away after the first job wrote its row
            return code

    launcher = Dropping(store, clock)
    first = loop(store, launcher, notifier, clock, schedule)
    assert first.tick() == {"search_console": 0, "ga4": 0, "stripe": 0}
    store.down = False
    assert store.statuses() == [("search_console", "ok")]
    clock[0] += timedelta(minutes=45)
    assert first.tick() == {}  # this process remembers what it started, row or no row
    restarted = loop(store, Timed(store, clock), notifier, clock, schedule)
    assert restarted.tick() == {"ga4": 0, "stripe": 0}  # what never reached the log is owed once more
    assert restarted.tick() == {}


def test_the_tick_after_an_outage_alerts_once_and_the_recovery_runs_what_came_due(
    store: MemoryStore, notifier: Notifier
) -> None:
    clock = [SUNDAY_NOON]
    launcher = Timed(store, clock)
    scheduler = loop(store, launcher, notifier, clock, only(checks="*:50"))
    store.down = True
    for _ in range(3):
        assert scheduler.tick() == {"scheduler": 1}
        clock[0] += timedelta(hours=1)
    store.down = False
    assert scheduler.tick() == {"checks": 0}  # three missed hours, caught up once
    assert kinds(notifier) == [("scheduler_error", "scheduler")]
    assert launcher.started == [("checks", datetime(2026, 11, 22, 14, 50, tzinfo=UTC), 0)]


# --- slot edges -------------------------------------------------------------------------------------------


def test_a_midnight_job_is_due_at_midnight_not_a_microsecond_before(
    store: MemoryStore, notifier: Notifier
) -> None:
    midnight = datetime(2026, 12, 1, tzinfo=UTC)
    store.record(Outcome("backup", "", RunStatus.OK, midnight - timedelta(days=1), midnight, midnight))
    clock = [midnight - timedelta(microseconds=1)]
    launcher = Timed(store, clock)
    scheduler = loop(store, launcher, notifier, clock, only(backup="00:00"))
    assert scheduler.tick() == {}
    clock[0] = midnight
    assert scheduler.tick() == {"backup": 0}
    assert launcher.started[0][1] == midnight


def test_an_hourly_job_under_a_clock_that_falls_back_runs_once_per_utc_hour(
    store: MemoryStore, notifier: Notifier
) -> None:
    """A New York clock reads 01:00-02:00 twice on 2026-11-01; the loop still sees four UTC hours."""
    new_york = ZoneInfo("America/New_York")
    start = datetime(2026, 11, 1, 4, 6, tzinfo=UTC)
    clock = [start.astimezone(new_york)]
    launcher = Timed(store, clock)
    scheduler = loop(store, launcher, notifier, clock, only(meta_ads_today="*:05"))
    for step in range(13):  # every 20 minutes for four hours
        clock[0] = (start + timedelta(minutes=20 * step)).astimezone(new_york)
        scheduler.tick()
    assert [slot for _, slot, _ in launcher.started] == [
        datetime(2026, 11, 1, hour, 5, tzinfo=UTC) for hour in (4, 5, 6, 7, 8)
    ]


def test_a_catch_up_on_monday_skips_the_re_pull_the_late_reconcile_covers(
    store: MemoryStore, notifier: Notifier
) -> None:
    """Down from Saturday to Monday noon: Sunday's reconcile runs now, after Monday's re-pull slot, so its
    28 days hold that re-pull's 7. Tuesday the re-pull is back."""
    saturday = datetime(2026, 11, 21, 3, 15, tzinfo=UTC)
    for job in ("meta_ads_daily", "meta_ads_weekly"):
        store.record(
            Outcome(
                job,
                "meta_ads",
                RunStatus.OK,
                saturday - timedelta(days=6 if "weekly" in job else 0),
                saturday,
                saturday,
            )
        )
    clock = [datetime(2026, 11, 23, 12, 0, tzinfo=UTC)]
    launcher = Timed(store, clock)
    schedule = only(meta_ads_daily="03:15", meta_ads_weekly="sun 03:15")
    assert loop(store, launcher, notifier, clock, schedule).tick() == {
        "meta_ads_weekly": 0,
        "meta_ads_daily": 0,
    }
    assert [name for name, _, _ in launcher.started] == ["meta_ads_weekly"]
    skipped = store.outcomes[-1]
    assert (skipped.job, skipped.status, skipped.detail) == (
        "meta_ads_daily",
        RunStatus.SKIPPED,
        "covered by meta_ads_weekly",
    )
    assert skipped.slot == datetime(2026, 11, 23, 3, 15, tzinfo=UTC)
    clock[0] += timedelta(days=1)
    assert loop(store, launcher, notifier, clock, schedule).tick() == {"meta_ads_daily": 0}


# --- the round-1 crash fix on the hourly checks ------------------------------------------------------------


def test_the_hourly_checks_that_keep_crashing_alert_once(store: MemoryStore, notifier: Notifier) -> None:
    """Round 1 taught the loop that an hourly job's repeated crash is old news. ``checks`` is hourly by its
    schedule, not by ``Job.intraday``: it must get the same treatment."""
    clock = [SUNDAY_NOON.replace(minute=51)]
    launcher = Timed(store, clock, {"checks": -9})
    scheduler = loop(store, launcher, notifier, clock, only(checks="*:50"))
    for _ in range(4):
        scheduler.tick()
        clock[0] += timedelta(hours=1)
    assert [status for _, status in store.statuses()] == ["crashed"] * 4
    assert [left for _, _, left in launcher.started] == [0] * 4  # never retried: its next hour is the retry
    assert kinds(notifier) == [("job_crashed", "checks")]


def test_a_daily_job_that_crashes_on_two_days_running_alerts_on_both(
    store: MemoryStore, notifier: Notifier
) -> None:
    """The old-news rule is for hourly jobs only: a daily slot that crashed on every attempt is news."""
    clock = [SUNDAY_NOON]
    launcher = Timed(store, clock, {"ga4": -9})
    scheduler = loop(store, launcher, notifier, clock, only(ga4="04:15"))
    for _day in range(2):
        for _ in range(3):
            scheduler.tick()
            clock[0] += timedelta(minutes=31)
        clock[0] += timedelta(days=1) - timedelta(minutes=93)
    assert kinds(notifier) == [("job_crashed", "ga4")] * 2


# --- what must never break the loop ------------------------------------------------------------------------


@pytest.mark.xfail(
    strict=True,
    reason="BUG: subprocess_launcher touches the heartbeat between waits without guarding it; a heartbeat "
    "path that cannot be written raises out of launch(), whose finally then terminates a healthy job, "
    "and the loop records it as crashed",
)
def test_a_heartbeat_that_cannot_be_written_does_not_kill_a_running_job(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    blocker = tmp_path / "not-a-directory"
    blocker.write_text("")
    patch_process(monkeypatch, [0.0], finish_on=3, code=0)
    launch = subprocess_launcher([], timeout_minutes=60, heartbeat=blocker / "heartbeat")
    assert launch(job_named("ga4"), GA4_SLOT, 0) == 0
    assert not FakeProcess.instances[0].terminated and not FakeProcess.instances[0].killed


@pytest.mark.xfail(
    strict=True,
    reason="BUG: Scheduler.tick beats the heartbeat outside any guard; a heartbeat path that cannot be "
    "written raises out of tick() before any due job starts, and run() dies with it",
)
def test_a_heartbeat_that_cannot_be_written_does_not_stop_the_tick(
    store: MemoryStore, notifier: Notifier, tmp_path: Path
) -> None:
    blocker = tmp_path / "not-a-directory"
    blocker.write_text("")
    clock = [SUNDAY_NOON]
    launcher = Timed(store, clock)
    scheduler = loop(store, launcher, notifier, clock, only(ga4="04:15"), heartbeat=blocker / "heartbeat")
    assert scheduler.tick() == {"ga4": 0}


class FakeSMTP:
    messages: list[EmailMessage] = []

    def __init__(self, host: str, port: int, **_: Any) -> None:
        pass

    def __enter__(self) -> FakeSMTP:
        return self

    def __exit__(self, *_: Any) -> None:
        return None

    def ehlo(self) -> None:
        return None

    def has_extn(self, name: str) -> bool:
        return False

    def send_message(self, message: EmailMessage) -> None:
        FakeSMTP.messages.append(message)


@pytest.mark.xfail(
    strict=True,
    reason="BUG: the scheduler_error summary carries the driver's raw, multi-line error; send_email puts the "
    "summary into the Subject header, which refuses a line break (ValueError), so the e-mail of a warehouse "
    "outage is never sent",
)
def test_a_run_log_outage_with_a_multi_line_driver_error_still_reaches_the_mailbox(
    store: MemoryStore, monkeypatch: pytest.MonkeyPatch
) -> None:
    FakeSMTP.messages.clear()
    monkeypatch.setattr(smtplib, "SMTP", FakeSMTP)
    notifier = Notifier(AlertConfig(email_to=("ops@example.com",), smtp_host="smtp.example.com"))
    sent: list[list[str]] = []
    original = notifier.send
    monkeypatch.setattr(notifier, "send", lambda alert: sent.append(original(alert)) or sent[-1])

    class Outage(MemoryStore):
        def slot_states(self) -> dict[str, Any]:
            raise ConnectionError(
                "HTTPDriver for http://warehouse:8123 received ClickHouse error code 516\n"
                " Code: 516. DB::Exception: pipeline: Authentication failed. (AUTHENTICATION_FAILED)"
            )

    clock = [SUNDAY_NOON]
    scheduler = loop(Outage(), Timed(store, clock), notifier, clock, only(ga4="04:15"))
    assert scheduler.tick() == {"scheduler": 1}
    assert sent == [[]]  # no channel failed
    assert len(FakeSMTP.messages) == 1 and "scheduler" in FakeSMTP.messages[0]["Subject"]
