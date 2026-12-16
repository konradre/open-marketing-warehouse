"""Edge cases of ``omw sync``, ``omw schedule run`` and ``omw schedule health`` at the command line."""

from __future__ import annotations

import os
import time
from datetime import date, timedelta
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from omw import cli
from omw.checks.runner import CheckRun
from omw.scheduler import cli as scheduler_cli
from omw.scheduler import sync
from omw.scheduler.runs import HANDLED_EXITS, SYNC_RUNS
from tests.unit.checks.conftest import FakeWarehouse


class Mode:
    name = "edge"

    def __init__(self, warehouse: FakeWarehouse) -> None:
        self.warehouse = warehouse

    def client(self) -> Any:
        return self.warehouse

    def sync(self, job: Any) -> dict[str, int]:
        return {"ga4___core": 4}

    def today(self) -> date | None:
        return None

    def budgets(self) -> dict[str, float] | None:
        return None

    def intraday(self) -> dict[str, float] | None:
        return None

    def expiries(self, source: str) -> dict[str, Any]:
        return {}

    def child_args(self) -> list[str]:
        return []


class Captured:
    """Stands in for ``Scheduler`` in ``omw schedule run``: keeps what it was built with, runs nothing."""

    built: list[Captured] = []

    def __init__(self, plan: list[Any], launch: Any, store: Any, notifier: Any, **kwargs: Any) -> None:
        self.plan = plan
        self.retries: int = kwargs["retries"]
        self.retry_after: timedelta = kwargs["retry_after"]
        Captured.built.append(self)

    def run(self, once: bool = False) -> int:
        return 0


@pytest.fixture
def captured(monkeypatch: pytest.MonkeyPatch) -> type[Captured]:
    Captured.built.clear()
    monkeypatch.setattr(scheduler_cli, "Scheduler", Captured)
    monkeypatch.setattr(scheduler_cli, "signal", SimpleNamespace(signal=lambda *_: None, SIGTERM=15))
    return Captured


def test_negative_retries_mean_none(monkeypatch: pytest.MonkeyPatch, captured: type[Captured]) -> None:
    monkeypatch.setenv("SCHEDULER__RETRIES", "-3")
    assert cli.main(["schedule", "run", "--once"]) == 0
    assert captured.built[0].retries == 0


def test_zero_retries_is_zero_not_the_default(
    monkeypatch: pytest.MonkeyPatch, captured: type[Captured]
) -> None:
    monkeypatch.setenv("SCHEDULER__RETRIES", "0")
    assert cli.main(["schedule", "run", "--once"]) == 0
    assert captured.built[0].retries == 0


def test_the_configured_pause_between_attempts_is_used(
    monkeypatch: pytest.MonkeyPatch, captured: type[Captured]
) -> None:
    monkeypatch.setenv("SCHEDULER__RETRY_MINUTES", "5")
    cli.main(["schedule", "run", "--once"])
    assert captured.built[0].retry_after == timedelta(minutes=5)


@pytest.mark.xfail(
    strict=True,
    reason="BUG: [scheduler] retry_minutes = 0 is read as unset and becomes the 30-minute default",
)
def test_zero_retry_minutes_retries_on_the_next_tick(
    monkeypatch: pytest.MonkeyPatch, captured: type[Captured]
) -> None:
    """``retries = 0`` is honoured as zero; ``retry_minutes = 0`` must be too (retry at once)."""
    monkeypatch.setenv("SCHEDULER__RETRY_MINUTES", "0")
    cli.main(["schedule", "run", "--once"])
    assert captured.built[0].retry_after == timedelta(0)


def test_run_only_the_named_jobs_and_refuse_an_unknown_one(captured: type[Captured]) -> None:
    assert cli.main(["schedule", "run", "--once", "--job", "ga4", "--job", "stripe"]) == 0
    assert [planned.job.name for planned in captured.built[0].plan] == ["ga4", "stripe"]
    assert cli.main(["schedule", "run", "--once", "--job", "ga5"]) == 2


def test_health_follows_the_heartbeat(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    heartbeat = tmp_path / "heartbeat"
    monkeypatch.setenv("OMW_HEARTBEAT", str(heartbeat))
    assert cli.main(["schedule", "health"]) == 1  # no heartbeat yet
    heartbeat.touch()
    assert cli.main(["schedule", "health"]) == 0
    old = time.time() - 600
    os.utime(heartbeat, (old, old))
    assert cli.main(["schedule", "health"]) == 1  # past the default five minutes
    assert cli.main(["schedule", "health", "--max-age", "900"]) == 0


@pytest.mark.xfail(
    strict=True,
    reason="BUG: a malformed [alerts] smtp_port makes `omw sync` die with exit 1 before it records the run, "
    "which the loop reads as handled",
)
def test_a_job_that_dies_before_reporting_itself_never_exits_with_a_handled_code(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """``HANDLED_EXITS``: 0, 1 and 3 mean ``omw sync`` recorded the run and fired the hook itself; any other
    code tells the loop to record a crash and alert. An uncaught exception ends a Python process with 1, so a
    typo in ``smtp_port`` turns every job (the hourly checks too) into a silent, unrecorded "failure"."""
    warehouse = FakeWarehouse()
    monkeypatch.setattr(scheduler_cli, "mode_of", lambda args: Mode(warehouse))
    monkeypatch.setattr(sync, "run_checks", lambda _client, **_: CheckRun())
    monkeypatch.setenv("ALERTS__SMTP_PORT", "five-eight-seven")
    try:
        code = cli.main(["sync", "ga4"])
    except Exception:  # noqa: BLE001 - what the interpreter exits with on an uncaught exception
        code = 1
    recorded = any(entry[0] == SYNC_RUNS for entry in warehouse.inserted)
    assert recorded or code not in HANDLED_EXITS
