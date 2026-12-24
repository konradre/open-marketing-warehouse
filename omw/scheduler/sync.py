"""One job, the way every trigger runs it (``omw sync <job>``).

The pipeline first, then the post-sync checks of its source whether or not it loaded (a failed sync must
still move the freshness verdict), a row in ``ops.sync_runs``, the hook when anything failed or is about
to expire, and an exit code the caller can act on: 0, 1 (the job failed) or 3 (it ran, a check failed).
"""

from __future__ import annotations

import logging
import os
from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Any

import dlt

from omw import backup
from omw.checks.expiry import CHECK as EXPIRY_CHECK
from omw.checks.expiry import read_warn_days
from omw.checks.results import CheckResult
from omw.checks.runner import CheckRun, apply_ops_sql, run_checks
from omw.pipelines.instants import instant
from omw.scheduler.jobs import Job, checked_sources
from omw.scheduler.modes import Mode
from omw.scheduler.notify import Alert, Notifier
from omw.scheduler.runs import Outcome, RunStatus, RunStore

log = logging.getLogger(__name__)

Clock = Callable[[], datetime]
DEFAULT_KEEP = 7


def describe(result: CheckResult) -> str:
    return f"{result.status.upper()} {result.source}/{result.check}/{result.report}: {result.detail}"


def backup_dir() -> Path | None:
    """Where this process sees the backup files (``OMW_BACKUP_DIR``), when it sees them at all."""
    configured = os.environ.get("OMW_BACKUP_DIR", "").strip()
    return Path(configured) if configured else None


def backup_keep() -> int:
    return int(dlt.config.get("backup.keep", int) or DEFAULT_KEEP)


def _run_backup(job: Job, client: Any) -> tuple[int, str]:
    if job.kind == "backup":
        made = backup.create(client)
        directory = backup_dir()
        detail = f"{made.name}: {made.tables} tables, {made.rows:,} rows, {made.bytes:,} bytes"
        if directory is not None and directory.is_dir():
            removed = backup.prune(directory, backup_keep(), client)
            if removed:
                detail += f"; pruned {', '.join(removed)}"
        return made.rows, detail
    drill = backup.verify(client)
    if not drill.ok:
        raise backup.BackupError(f"the restore drill of {drill.name} failed: {'; '.join(drill.problems)}")
    return (
        drill.rows,
        f"{drill.name} restored into scratch databases: {drill.tables} tables, {drill.rows:,} rows match",
    )


def _checks(job: Job, mode: Mode, client: Any) -> CheckRun:
    apply_ops_sql(client)
    return run_checks(
        client,
        budgets=mode.budgets(),
        sources={job.source},
        today=mode.today(),
        expiries=mode.expiries(job.source),
        expiry_warn_days=read_warn_days(),
        intraday=_scheduled(mode.intraday(), {job.source}),
        decision_events=mode.decision_events({job.source}),
    )


def _scheduled(budgets: dict[str, float] | None, sources: set[str]) -> dict[str, float] | None:
    """The intraday budgets of ``sources`` only."""
    if budgets is None:
        return None
    return {source: hours for source, hours in budgets.items() if source in sources}


VERDICTS = "ops.check_verdicts"


def failing_verdicts(client: Any) -> set[tuple[str, str, str]]:
    """(source, check, report) of every check whose latest verdict is ``fail``."""
    rows = client.query(f"SELECT source, check, report FROM {VERDICTS} WHERE status = 'fail'").result_rows
    return {(str(source), str(check), str(report)) for source, check, report in rows}


def _sweep(mode: Mode, client: Any) -> tuple[CheckRun, list[CheckResult]]:
    """Every check of every scheduled source. Returns the run and the checks that were not failing before
    it: a source going stale between its own syncs is news once, not once an hour."""
    apply_ops_sql(client)
    before = failing_verdicts(client)
    budgets, sources = checked_sources(mode.budgets())
    expiries: dict[str, Any] = {}
    for source in sorted(sources):
        expiries.update(mode.expiries(source))
    run = run_checks(
        client,
        budgets=budgets,
        sources=sources,
        today=mode.today(),
        expiries=expiries,
        expiry_warn_days=read_warn_days(),
        intraday=_scheduled(mode.intraday(), sources),
        decision_events=mode.decision_events(sources),
    )
    return run, [r for r in run.failed if (r.source, r.check, r.report) not in before]


def run_job(
    job: Job,
    mode: Mode,
    notifier: Notifier,
    slot: datetime | None = None,
    trigger: str = "manual",
    clock: Clock = instant,
    retries_left: int = 0,
) -> Outcome:
    """Run ``job`` once and report it everywhere it has to be reported. Never raises for a failed job.

    ``retries_left`` is the scheduler loop saying it will try this slot again: a job that failed is then
    logged and recorded, and the hook waits for the last attempt.
    """
    started = clock()
    outcome = Outcome(job.name, job.source, RunStatus.OK, slot or started, started, started, trigger)
    client: Any = None
    try:
        client = mode.client()
        if job.kind == "sync":
            counts = mode.sync(job)
            outcome.rows = sum(count for table, count in counts.items() if not table.startswith("_dlt"))
            outcome.detail = f"{outcome.rows:,} rows"
        elif job.kind == "checks":
            swept, news = _sweep(mode, client)
            outcome.rows, outcome.detail = len(swept.results), swept.summary()
            outcome.checks_failed, outcome.checks_warned = len(swept.failed), len(swept.warned)
            if swept.failed:
                outcome.status = RunStatus.CHECK_FAILED
                outcome.detail += ": " + "; ".join(describe(result) for result in swept.failed)
            if news:
                summary = f"{len(news)} check(s) started failing between syncs"
                notifier.send(
                    Alert("check_failed", "error", job.name, summary, "", tuple(describe(r) for r in news))
                )
        else:
            outcome.rows, outcome.detail = _run_backup(job, client)
        log.info("%s: %s", job.name, outcome.detail)
    except Exception as exc:  # noqa: BLE001 - any failure is this job's failure, reported below
        log.exception("%s failed", job.name)
        outcome.status = RunStatus.FAILED
        outcome.problems.append(backup.brief(exc, 600))

    checks: CheckRun | None = None
    known: _Known | None = None
    if job.news_only and client is not None:
        known = _known_failures(job, client, outcome.slot)
    if job.kind == "sync" and client is not None:
        try:
            checks = _checks(job, mode, client)
        except Exception as exc:  # noqa: BLE001 - checks that cannot run are a failed check
            log.exception("the post-sync checks of %s could not run", job.source)
            outcome.problems.append(f"the post-sync checks could not run: {backup.brief(exc)}")
            if outcome.status is RunStatus.OK:
                outcome.status = RunStatus.CHECK_FAILED
    if checks is not None:
        for result in checks.results:
            if result.status != "pass":
                log.warning("%s", describe(result))
        log.info("%s checks: %s", job.source, checks.summary())
        outcome.checks_failed, outcome.checks_warned = len(checks.failed), len(checks.warned)
        outcome.problems += [describe(result) for result in checks.failed]
        if checks.failed and outcome.status is RunStatus.OK:
            outcome.status = RunStatus.CHECK_FAILED

    outcome.finished_at = clock()
    if outcome.problems:
        outcome.detail = "; ".join(outcome.problems)
    if client is not None:
        try:
            RunStore(client).record(outcome)
        except Exception:  # noqa: BLE001 - the run still ends with its own exit code and alert
            log.exception("could not write the run of %s to ops.sync_runs", job.name)
    _alert(job, outcome, checks, notifier, retries_left, known)
    return outcome


@dataclass(frozen=True)
class _Known:
    """What an intraday job's alerts compare against: whether its previous slot ended in a failed sync, and
    the checks already failing before this run. An intraday job alerts on news only, or a dead token would
    alert 24 times a day."""

    sync_failing: bool
    checks_failing: frozenset[tuple[str, str, str]]
    last_slot: datetime | None = None
    """The slot of the job's latest attempt, this slot's own earlier attempts included."""


def _known_failures(job: Job, client: Any, slot: datetime) -> _Known:
    """Each part on its own: a history that cannot be read makes its alerts news, never silences them.

    The failure is old news when the latest attempt at the previous slot failed too: that slot alerted, or
    was itself old news. An earlier attempt at this same ``slot`` does not count (it stayed quiet because the
    loop promised another attempt), and neither does a crash (``job_crashed`` was about the process, not
    the sync). Judged by slot, not by the latest run, so the rule does not depend on how many attempts a
    slot gets: on a daily schedule a dead token alerts on the first day only, retries or not.
    """
    store = RunStore(client)
    sync_failing = False
    last_slot: datetime | None = None
    try:
        last = store.last_runs().get(job.name)
        last_slot = last.slot if last is not None else None
    except Exception:  # noqa: BLE001 - no run history: the expiry warning is news
        log.debug("no earlier runs of %s to compare alerts with", job.name, exc_info=True)
    try:
        before = store.last_before(job.name, slot)
        sync_failing = before is not None and before.status == RunStatus.FAILED
    except Exception:  # noqa: BLE001 - no run history: a failure is news
        log.debug("no earlier slot of %s to compare alerts with", job.name, exc_info=True)
    failing: frozenset[tuple[str, str, str]] = frozenset()
    try:
        failing = frozenset(failing_verdicts(client))
    except Exception:  # noqa: BLE001 - no verdicts: every failed check is news
        log.debug("no earlier verdicts to compare the checks of %s with", job.name, exc_info=True)
    return _Known(sync_failing, failing, last_slot)


def _alert(
    job: Job,
    outcome: Outcome,
    checks: CheckRun | None,
    notifier: Notifier,
    retries_left: int = 0,
    known: _Known | None = None,
) -> None:
    if job.intraday:
        _alert_news(job, outcome, checks, notifier, known, retries_left)
        return
    if outcome.status is RunStatus.FAILED and retries_left > 0:
        log.warning("%s failed; the scheduler will try again (%d more attempt(s))", job.name, retries_left)
    elif outcome.status is RunStatus.FAILED and job.kind == "checks" and known and known.sync_failing:
        log.warning("%s failed again; alerted when it started failing", job.name)
    elif outcome.status is RunStatus.FAILED:
        kind = {"sync": "sync_failed", "checks": "check_failed"}.get(job.kind, "backup_failed")
        notifier.send(
            Alert(kind, "error", job.name, outcome.problems[0], job.source, tuple(outcome.problems[1:]))
        )
    elif outcome.status is RunStatus.CHECK_FAILED and job.kind != "checks":  # the sweep alerts on news only
        summary = f"{len(outcome.problems)} post-sync check(s) failed after the sync"
        notifier.send(Alert("check_failed", "error", job.name, summary, job.source, tuple(outcome.problems)))
    expiring = [r for r in (checks.warned if checks else []) if r.check == EXPIRY_CHECK]
    retrying = outcome.status is RunStatus.FAILED and retries_left > 0  # quiet until the last attempt
    if expiring and not retrying:
        notifier.send(
            Alert(
                "expiry_warning",
                "warning",
                job.name,
                expiring[0].detail,
                job.source,
                tuple(describe(result) for result in expiring[1:]),
            )
        )


def _alert_news(
    job: Job,
    outcome: Outcome,
    checks: CheckRun | None,
    notifier: Notifier,
    known: _Known | None,
    retries_left: int = 0,
) -> None:
    """An hourly job's alerts: a sync that starts failing, and the post-sync checks that newly fail. Expiry
    warnings are left to the daily jobs; a source whose only sync is hourly (Twenty) warns once a day, from
    its first run of the UTC day. On a daily schedule the loop retries it, and a failed sync waits for the
    last attempt like any other job's; it alerts on the first day the slot fails, not every day after."""
    last_slot = known.last_slot if known is not None else None
    first_today = last_slot is None or instant(last_slot).date() != instant(outcome.slot).date()
    if job.argv != ("today",) and first_today and checks is not None:
        for result in checks.warned:
            if result.check == EXPIRY_CHECK:
                notifier.send(Alert("expiry_warning", "warning", job.name, result.detail, job.source))
    if outcome.status is RunStatus.FAILED:
        if retries_left > 0:
            log.warning("%s failed; %d more attempt(s) to come", job.name, retries_left)
        elif known is None or not known.sync_failing:
            notifier.send(
                Alert(
                    "sync_failed",
                    "error",
                    job.name,
                    outcome.problems[0],
                    job.source,
                    tuple(outcome.problems[1:]),
                )
            )
        else:
            log.warning("%s failed again; alerted when it started failing", job.name)
        return
    if outcome.status is RunStatus.CHECK_FAILED and checks is not None:
        before = known.checks_failing if known is not None else frozenset()
        news = [r for r in checks.failed if (r.source, r.check, r.report) not in before]
        if news:
            summary = f"{len(news)} post-sync check(s) started failing after the sync"
            notifier.send(
                Alert(
                    "check_failed", "error", job.name, summary, job.source, tuple(describe(r) for r in news)
                )
            )
