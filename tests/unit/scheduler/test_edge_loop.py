"""Edge cases of the scheduler loop and of the process launcher it starts each job with."""

from __future__ import annotations

import subprocess
from datetime import UTC, datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from omw.scheduler import loop as loop_module
from omw.scheduler.jobs import Job, build_plan, job_named
from omw.scheduler.loop import EXIT_TIMED_OUT, Scheduler, subprocess_launcher
from omw.scheduler.notify import Notifier
from omw.scheduler.runs import EXIT_CHECK_FAILED, EXIT_FAILED, Outcome, RunStatus
from tests.unit.scheduler.conftest import MemoryStore, kinds

SUNDAY_NOON = datetime(2026, 11, 22, 12, 0, tzinfo=UTC)
EVERYTHING_OFF = {
    "search_console": "off",
    "meta_ads_weekly": "off",
    "meta_ads_daily": "off",
    "meta_ads_today": "off",
    "google_ads": "off",
    "google_ads_today": "off",
    "ga4": "off",
    "ga4_today": "off",
    "stripe": "off",
    "stripe_today": "off",
    "linkedin_ads": "off",
    "twenty": "off",
    "backup": "off",
    "backup_verify": "off",
    "checks": "off",
}


def only(**jobs: str) -> dict[str, str]:
    """A ``[schedule]`` that turns every job off but the named ones."""
    return {**EVERYTHING_OFF, **jobs}


class Launcher:
    """Stands in for ``omw sync``: records the run like the real process does, with a scripted exit code."""

    def __init__(self, store: MemoryStore, codes: dict[str, int] | None = None) -> None:
        self.store = store
        self.codes = codes or {}
        self.started: list[tuple[str, datetime, int]] = []

    def __call__(self, job: Job, slot: datetime, retries_left: int = 0) -> int:
        self.started.append((job.name, slot, retries_left))
        code = self.codes.get(job.name, 0)
        status = {0: RunStatus.OK, EXIT_FAILED: RunStatus.FAILED, EXIT_CHECK_FAILED: RunStatus.CHECK_FAILED}
        if code in status:
            self.store.record(Outcome(job.name, job.source, status[code], slot, slot, slot, "schedule"))
        return code


def make(
    store: MemoryStore,
    launcher: Launcher,
    notifier: Notifier,
    clock: list[datetime],
    schedule: dict[str, str],
) -> Scheduler:
    return Scheduler(
        build_plan(schedule),
        launcher,
        lambda: store,  # type: ignore[arg-type,return-value]
        notifier,
        clock=lambda: clock[0],
        retries=2,
        retry_after=timedelta(minutes=30),
    )


def test_a_clock_in_another_zone_finds_the_same_utc_slots(store: MemoryStore, notifier: Notifier) -> None:
    launcher = Launcher(store)
    tokyo = [SUNDAY_NOON.astimezone(timezone(timedelta(hours=9)))]  # 21:00 on Sunday in Tokyo
    make(store, launcher, notifier, tokyo, only(ga4="04:15", meta_ads_weekly="sun 03:15")).tick()
    slots = {name: slot for name, slot, _ in launcher.started}
    assert slots == {
        "meta_ads_weekly": datetime(2026, 11, 22, 3, 15, tzinfo=UTC),
        "ga4": datetime(2026, 11, 22, 4, 15, tzinfo=UTC),
    }
    assert all(slot.tzinfo == UTC for slot in slots.values())
    # The same moment read from a UTC clock: the slots are done, nothing runs twice.
    assert make(store, launcher, notifier, [SUNDAY_NOON], only(ga4="04:15")).tick() == {}


def test_a_slot_already_answered_later_than_the_current_one_is_not_run_again(
    store: MemoryStore, notifier: Notifier
) -> None:
    """The schedule moved earlier after today's run: today's earlier slot is not owed a second run."""
    launcher = Launcher(store)
    make(store, launcher, notifier, [SUNDAY_NOON], only(ga4="04:15")).tick()
    launcher.started.clear()
    moved = make(store, launcher, notifier, [SUNDAY_NOON], only(ga4="03:00"))
    assert moved.tick() == {} and launcher.started == []
    tomorrow = make(store, launcher, notifier, [SUNDAY_NOON + timedelta(days=1)], only(ga4="03:00"))
    assert tomorrow.tick() == {"ga4": 0}


def test_an_unknown_exit_code_is_a_crash_with_its_code_in_the_alert(
    store: MemoryStore, notifier: Notifier
) -> None:
    """Exit 2 is ``omw sync`` refusing its arguments: it never recorded a run, so the loop must."""
    launcher = Launcher(store, {"ga4": 2})
    loop = make(store, launcher, notifier, [SUNDAY_NOON], only(ga4="04:15"))
    loop.retries = 0
    assert loop.tick() == {"ga4": 2}
    assert store.statuses() == [("ga4", "crashed")]
    assert store.outcomes[0].detail == "its process ended with code 2"
    assert [(a.kind, a.job, a.summary) for a in notifier.sent] == [
        ("job_crashed", "ga4", "its process ended with code 2")
    ]


def test_a_check_failure_ends_a_once_run_non_zero_and_is_never_retried(
    store: MemoryStore, notifier: Notifier
) -> None:
    clock = [SUNDAY_NOON]
    launcher = Launcher(store, {"ga4": EXIT_CHECK_FAILED})
    assert make(store, launcher, notifier, clock, only(ga4="04:15")).run(once=True) == 1
    clock[0] += timedelta(hours=3)
    assert make(store, launcher, notifier, clock, only(ga4="04:15")).run(once=True) == 0  # nothing due
    assert len(launcher.started) == 1


def test_a_once_run_with_only_a_covered_job_due_ends_zero(store: MemoryStore, notifier: Notifier) -> None:
    clock = [SUNDAY_NOON]
    launcher = Launcher(store)
    loop = make(store, launcher, notifier, clock, only(meta_ads_daily="03:15", meta_ads_weekly="sun 03:15"))
    assert loop.run(once=True) == 0
    assert store.statuses() == [("meta_ads_weekly", "ok"), ("meta_ads_daily", "skipped")]


def test_a_retry_counts_attempts_from_the_log_not_from_this_process(
    store: MemoryStore, notifier: Notifier
) -> None:
    """Two attempts already in the log from a process that was restarted: one more is left, then none."""
    for minutes in (0, 31):
        at = datetime(2026, 11, 22, 4, 15, tzinfo=UTC) + timedelta(minutes=minutes)
        store.record(Outcome("ga4", "ga4", RunStatus.FAILED, at.replace(minute=15), at, at, "schedule"))
    clock = [SUNDAY_NOON]
    launcher = Launcher(store, {"ga4": EXIT_FAILED})
    loop = make(store, launcher, notifier, clock, only(ga4="04:15"))
    assert loop.tick() == {"ga4": 1}
    assert launcher.started[-1][2] == 0  # the last attempt is told so, and fires the hook itself
    clock[0] += timedelta(hours=1)
    assert loop.tick() == {}


def test_a_retry_waits_for_the_pause_after_the_latest_attempt_not_the_first(
    store: MemoryStore, notifier: Notifier
) -> None:
    slot = datetime(2026, 11, 22, 4, 15, tzinfo=UTC)
    store.record(Outcome("ga4", "ga4", RunStatus.FAILED, slot, slot, slot, "schedule"))
    late = SUNDAY_NOON - timedelta(minutes=10)  # the second attempt ended ten minutes ago
    store.record(Outcome("ga4", "ga4", RunStatus.CRASHED, slot, late, late, "schedule"))
    launcher = Launcher(store)
    clock = [SUNDAY_NOON]
    loop = make(store, launcher, notifier, clock, only(ga4="04:15"))
    assert loop.tick() == {}
    clock[0] += timedelta(minutes=20)
    assert loop.tick() == {"ga4": 0}


def test_an_hourly_job_that_keeps_crashing_alerts_once(store: MemoryStore, notifier: Notifier) -> None:
    """``Job.intraday``: an hourly job alerts only on news. A job killed for memory every hour is news the
    first hour; the next 23 crashes of the day are the same news (DEPLOY.md: "A dead token alerts once, not
    24 times a day")."""
    clock = [SUNDAY_NOON.replace(hour=9, minute=6)]
    launcher = Launcher(store, {"meta_ads_today": -9})
    loop = make(store, launcher, notifier, clock, only(meta_ads_today="*:05"))
    for _ in range(3):
        loop.tick()
        clock[0] += timedelta(hours=1)
    assert [status for job, status in store.statuses() if job == "meta_ads_today"] == ["crashed"] * 3
    assert kinds(notifier) == [("job_crashed", "meta_ads_today")]


def test_an_hourly_job_that_crashed_then_recovered_alerts_on_the_next_crash(
    store: MemoryStore, notifier: Notifier
) -> None:
    clock = [SUNDAY_NOON.replace(hour=9, minute=6)]
    launcher = Launcher(store, {"meta_ads_today": -9})
    loop = make(store, launcher, notifier, clock, only(meta_ads_today="*:05"))
    loop.tick()
    clock[0] += timedelta(hours=1)
    launcher.codes = {}
    loop.tick()
    clock[0] += timedelta(hours=1)
    launcher.codes = {"meta_ads_today": -9}
    loop.tick()
    assert kinds(notifier) == [("job_crashed", "meta_ads_today")] * 2


def test_an_hourly_job_that_failed_and_now_crashes_alerts_the_crash(
    store: MemoryStore, notifier: Notifier
) -> None:
    """The crash is not the failure ``sync_failed`` was about: a dead token alerted (from ``omw sync``, which
    the fake launcher stands in for), the token is fixed, and the job now dies every hour. That is news once,
    like a failure after a crash (``test_an_hourly_job_that_crashed_last_time_alerts_when_it_now_fails``)."""
    clock = [SUNDAY_NOON.replace(hour=9, minute=6)]
    launcher = Launcher(store, {"meta_ads_today": EXIT_FAILED})
    loop = make(store, launcher, notifier, clock, only(meta_ads_today="*:05"))
    loop.tick()
    launcher.codes = {"meta_ads_today": -9}
    for _ in range(3):
        clock[0] += timedelta(hours=1)
        loop.tick()
    assert [status for _, status in store.statuses()] == ["failed", "crashed", "crashed", "crashed"]
    assert kinds(notifier) == [("job_crashed", "meta_ads_today")]


def test_a_daily_job_moved_to_an_hourly_schedule_alerts_every_crash(
    store: MemoryStore, notifier: Notifier
) -> None:
    """Only an intraday job alerts on news. A daily job an operator runs every hour (``ga4 = "*:05"``) is not
    one: its failed syncs alert every hour from ``omw sync``, and its crashes alert the same way."""
    clock = [SUNDAY_NOON.replace(hour=9, minute=6)]
    launcher = Launcher(store, {"ga4": -9})
    loop = make(store, launcher, notifier, clock, only(ga4="*:05"))
    for _ in range(3):
        loop.tick()
        clock[0] += timedelta(hours=1)
    assert kinds(notifier) == [("job_crashed", "ga4")] * 3


def test_an_intraday_job_on_a_daily_schedule_that_keeps_crashing_alerts_once(
    store: MemoryStore, notifier: Notifier
) -> None:
    """Twenty set to ``"05:00"`` is retried like a daily job, and alerts on news like an hourly one: the first
    day's last attempt alerts, the next day's three crashes are the same news. ``omw sync`` treats its failed
    syncs the same way (``test_an_intraday_job_on_a_daily_schedule_that_keeps_failing_alerts_once``)."""
    for day in (0, 1):
        clock = [SUNDAY_NOON.replace(hour=5, minute=1) + timedelta(days=day)]
        loop = make(store, Launcher(store, {"twenty": -9}), notifier, clock, only(twenty="05:00"))
        for _ in range(3):
            loop.tick()
            clock[0] += timedelta(minutes=31)
    assert [status for _, status in store.statuses()] == ["crashed"] * 6
    assert kinds(notifier) == [("job_crashed", "twenty")]


def test_the_loop_sleeps_at_least_a_second_even_when_a_slot_is_a_moment_away(
    store: MemoryStore, notifier: Notifier
) -> None:
    now = [datetime(2026, 11, 22, 11, 49, 59, 500000, tzinfo=UTC)]
    naps: list[float] = []

    class StopLoopError(Exception):
        pass

    def sleep(seconds: float) -> None:
        naps.append(seconds)
        raise StopLoopError

    loop = Scheduler(
        build_plan(only(checks="*:50")),
        Launcher(store),
        lambda: store,  # type: ignore[arg-type,return-value]
        notifier,
        clock=lambda: now[0],
        sleep=sleep,
    )
    with pytest.raises(StopLoopError):
        loop.run()
    assert naps == [1.0]  # half a second away: no busy loop


class FakeProcess:
    """``subprocess.Popen`` without a process: finishes on the n-th wait, or never."""

    instances: list[FakeProcess] = []

    def __init__(self, command: list[str], finish_on: int | None = 1, code: int = 0) -> None:
        self.command = command
        self.finish_on = finish_on
        self.code = code
        self.waits = 0
        self.returncode: int | None = None
        self.killed = False
        self.terminated = False
        FakeProcess.instances.append(self)

    def wait(self, timeout: float | None = None) -> int:
        self.waits += 1
        if self.returncode is not None:
            return self.returncode
        if self.finish_on is not None and self.waits >= self.finish_on:
            self.returncode = self.code
            return self.code
        raise subprocess.TimeoutExpired(self.command, timeout or 0)

    def poll(self) -> int | None:
        return self.returncode

    def kill(self) -> None:
        self.killed = True
        self.returncode = -9

    def terminate(self) -> None:
        self.terminated = True
        self.returncode = -15


def patch_process(monkeypatch: pytest.MonkeyPatch, clock: list[float], **kwargs: Any) -> None:
    FakeProcess.instances.clear()
    monkeypatch.setattr(
        loop_module,
        "subprocess",
        SimpleNamespace(
            Popen=lambda command: FakeProcess(command, **kwargs), TimeoutExpired=subprocess.TimeoutExpired
        ),
    )
    monkeypatch.setattr(loop_module, "time", SimpleNamespace(monotonic=lambda: clock[0]))


SLOT = datetime(2026, 11, 22, 4, 15, tzinfo=UTC)


def test_the_launcher_runs_omw_sync_for_the_slot_and_returns_its_code(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    patch_process(monkeypatch, [0.0], finish_on=1, code=EXIT_CHECK_FAILED)
    launch = subprocess_launcher(["--fixtures", "demo"], timeout_minutes=5)
    assert launch(job_named("ga4"), SLOT, 2) == EXIT_CHECK_FAILED
    command = FakeProcess.instances[0].command
    assert command[1:] == [
        "-m",
        "omw.cli",
        "sync",
        "ga4",
        "--slot",
        "2026-11-22T04:15:00+00:00",
        "--trigger",
        "schedule",
        "--retries-left",
        "2",
        "--fixtures",
        "demo",
    ]
    assert not FakeProcess.instances[0].killed and not FakeProcess.instances[0].terminated


def test_the_launcher_beats_while_it_waits_and_kills_a_job_past_its_time(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    clock = [0.0]
    patch_process(monkeypatch, clock, finish_on=None)
    heartbeat = tmp_path / "deep" / "heartbeat"
    launch = subprocess_launcher([], timeout_minutes=1, heartbeat=heartbeat)

    original_wait = FakeProcess.wait

    def wait(self: FakeProcess, timeout: float | None = None) -> int:
        clock[0] += 15.0  # each wait takes its 15 seconds
        return original_wait(self, timeout)

    monkeypatch.setattr(FakeProcess, "wait", wait)
    assert launch(job_named("ga4"), SLOT, 0) == EXIT_TIMED_OUT
    process = FakeProcess.instances[0]
    assert process.killed and heartbeat.exists()
    assert process.waits >= 4  # still waited the minute out, beating between waits


def test_a_job_within_its_time_is_never_killed(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    clock = [0.0]
    patch_process(monkeypatch, clock, finish_on=3, code=0)
    heartbeat = tmp_path / "heartbeat"
    assert subprocess_launcher([], timeout_minutes=60, heartbeat=heartbeat)(job_named("ga4"), SLOT, 0) == 0
    assert not FakeProcess.instances[0].killed and heartbeat.exists()


def test_a_loop_stopped_mid_job_stops_the_job_too(monkeypatch: pytest.MonkeyPatch) -> None:
    patch_process(monkeypatch, [0.0], finish_on=None)

    def interrupted(self: FakeProcess, timeout: float | None = None) -> int:
        if self.terminated:
            return -15
        raise KeyboardInterrupt("signal 15")

    monkeypatch.setattr(FakeProcess, "wait", interrupted)
    with pytest.raises(KeyboardInterrupt):
        subprocess_launcher([], timeout_minutes=60)(job_named("ga4"), SLOT, 0)
    assert FakeProcess.instances[0].terminated and not FakeProcess.instances[0].killed
