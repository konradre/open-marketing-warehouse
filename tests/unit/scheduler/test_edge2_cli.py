"""Round 2 of the command line: ``omw sync`` that cannot run (round 1's exit 2) from every side, settings at
their edges, ``omw schedule list`` without a warehouse, and two ``--once`` runs at the same time."""

from __future__ import annotations

import threading
from datetime import datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from omw import cli
from omw.scheduler import cli as scheduler_cli
from omw.scheduler.jobs import JOB_NAMES, Job
from omw.scheduler.runs import HANDLED_EXITS, Outcome, RunStatus
from tests.unit.scheduler.conftest import MemoryStore
from tests.unit.scheduler.test_edge_cli import Captured


@pytest.fixture
def captured(monkeypatch: pytest.MonkeyPatch) -> type[Captured]:
    Captured.built.clear()
    monkeypatch.setattr(scheduler_cli, "Scheduler", Captured)
    monkeypatch.setattr(scheduler_cli, "signal", SimpleNamespace(signal=lambda *_: None, SIGTERM=15))
    return Captured


class Unreachable:
    """A mode whose warehouse cannot be reached; ``omw sync`` must never get as far as asking it."""

    name = "unreachable"

    def __init__(self) -> None:
        self.asked = 0

    def client(self) -> Any:
        self.asked += 1
        raise ConnectionError("connection refused")

    def child_args(self) -> list[str]:
        return []


@pytest.mark.parametrize(
    "argv",
    [
        ["sync", "ga4", "--slot", "yesterday at four"],
        ["sync", "ga4", "--slot", "2026-02-30T04:15:00+00:00"],
        ["sync", "ga5"],
        ["sync", "GA4"],
    ],
    ids=["slot-words", "slot-no-such-day", "unknown-job", "job-in-capitals"],
)
def test_omw_sync_that_cannot_run_exits_2_before_touching_the_warehouse(
    monkeypatch: pytest.MonkeyPatch, argv: list[str]
) -> None:
    mode = Unreachable()
    monkeypatch.setattr(scheduler_cli, "mode_of", lambda args: mode)
    code = cli.main(argv)
    assert code == 2 and code not in HANDLED_EXITS
    assert mode.asked == 0


def test_omw_sync_with_a_missing_fixture_directory_exits_2(tmp_path: Path) -> None:
    assert cli.main(["sync", "ga4", "--fixtures", str(tmp_path / "never-generated")]) == 2


def test_a_negative_retry_pause_means_no_pause(
    monkeypatch: pytest.MonkeyPatch, captured: type[Captured]
) -> None:
    monkeypatch.setenv("SCHEDULER__RETRY_MINUTES", "-5")
    assert cli.main(["schedule", "run", "--once"]) == 0
    assert captured.built[0].retry_after == timedelta(0)


def test_a_fractional_retry_pause_is_kept(monkeypatch: pytest.MonkeyPatch, captured: type[Captured]) -> None:
    monkeypatch.setenv("SCHEDULER__RETRY_MINUTES", "0.5")
    cli.main(["schedule", "run", "--once"])
    assert captured.built[0].retry_after == timedelta(seconds=30)


def test_running_only_a_job_that_is_off_runs_nothing_and_says_so(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("SCHEDULE__LINKEDIN_ADS", "off")
    monkeypatch.setattr(scheduler_cli, "signal", SimpleNamespace(signal=lambda *_: None, SIGTERM=15))
    monkeypatch.setattr(scheduler_cli, "mode_of", lambda args: Unreachable())
    assert cli.main(["schedule", "run", "--once", "--job", "linkedin_ads"]) == 1


def test_the_list_prints_every_job_once_without_a_warehouse(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.setenv("SCHEDULE__LINKEDIN_ADS", "off")
    monkeypatch.setattr(scheduler_cli, "mode_of", lambda args: Unreachable())
    assert cli.main(["schedule", "list"]) == 0
    lines = capsys.readouterr().out.splitlines()[1:]
    assert sorted(line.split()[0] for line in lines) == sorted(JOB_NAMES)
    by_job = {line.split()[0]: line for line in lines}
    assert by_job["linkedin_ads"].split() == ["linkedin_ads", "off"]
    assert by_job["meta_ads_daily"].split()[1:3] == ["mon,tue,wed,thu,fri,sat", "03:15"]
    assert " - " in by_job["ga4"] and "re-fetch the last 7 days" in by_job["ga4"]  # no last run: its summary


class Quiet:
    name = "fixtures"

    def client(self) -> Any:
        return None

    def child_args(self) -> list[str]:
        return []


@pytest.mark.xfail(
    strict=True,
    reason="BUG: `omw schedule run --once` takes no lock and a slot's row is written only when its job ends, "
    "so a second --once (the next cron line) started while a long job runs starts the same slot again, "
    "overlapping it; the systemd units serialise through flock, the loop does not",
)
def test_a_second_once_run_does_not_start_the_slot_a_running_one_holds(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    store = MemoryStore()
    monkeypatch.setenv("OMW_HEARTBEAT", str(tmp_path / "heartbeat"))
    monkeypatch.setattr(scheduler_cli, "mode_of", lambda args: Quiet())
    monkeypatch.setattr(scheduler_cli, "RunStore", lambda client: store)
    monkeypatch.setattr(scheduler_cli, "signal", SimpleNamespace(signal=lambda *_: None, SIGTERM=15))
    started: list[tuple[str, datetime]] = []
    second: list[threading.Thread] = []

    def launcher(extra_args: list[str], timeout: float, heartbeat: Path | None) -> Any:
        def launch(job: Job, slot: datetime, retries_left: int = 0) -> int:
            started.append((job.name, slot))
            if not second:  # the first run's job is still loading when cron starts the next run
                thread = threading.Thread(
                    target=cli.main, args=(["schedule", "run", "--once", "--job", "ga4"],)
                )
                second.append(thread)
                thread.start()
                thread.join(timeout=5)
            store.record(Outcome(job.name, job.source, RunStatus.OK, slot, slot, slot, "schedule"))
            return 0

        return launch

    monkeypatch.setattr(scheduler_cli, "subprocess_launcher", launcher)
    assert cli.main(["schedule", "run", "--once", "--job", "ga4"]) == 0
    second[0].join(timeout=10)
    assert not second[0].is_alive()
    assert [name for name, _ in started] == ["ga4"]
