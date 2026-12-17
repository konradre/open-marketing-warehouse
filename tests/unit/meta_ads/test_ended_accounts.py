"""The first review of the slices branches (t19-fix-slices, 72cdd11): a Meta ad account whose campaigns had
ended failed every daily run, and held back the sync log of the healthy accounts beside it.

Meta keeps ``effective_status`` at ``ACTIVE`` once a campaign has run its schedule, so the empty-window check
reads the schedule too (``omw.pipelines.meta_ads.is_live_campaign``). An account that cannot deliver in the
window may come back empty run after run; one that can still fails.
"""

from __future__ import annotations

from datetime import date, timedelta
from pathlib import Path
from typing import Any

import dlt

from omw.pacing import MetaPacer
from omw.pipelines.meta_ads import run
from tests.unit.meta_ads.conftest import ACCOUNT, FakeAccount
from tests.unit.meta_ads.test_edge_run import IDLE, ScheduledAccount


def _daily(tmp_path: Path, pacer: MetaPacer, accounts: dict[str, Any], today: date) -> Any:
    pipeline = dlt.pipeline(
        pipeline_name="meta_ended",
        destination=dlt.destinations.dummy(completed_prob=1.0),
        dataset_name="meta_ads",
        pipelines_dir=str(tmp_path),
    )
    return run(
        pipeline,
        "daily",
        list(accounts),
        today=today,
        pacer=pacer,
        apply_sql=False,
        record_ops=False,
        accounts=accounts,
    )


def test_an_account_whose_campaigns_ended_is_a_sync_on_every_run(tmp_path: Path, pacer: MetaPacer) -> None:
    ended = {"campaigns": {"stop_time": "2026-09-01T23:59:00+0000"}}
    for offset in range(3):  # three consecutive daily runs
        accounts = {ACCOUNT: FakeAccount(pacer=pacer), IDLE: ScheduledAccount(IDLE, ended, pacer=pacer)}
        result = _daily(tmp_path, pacer, accounts, date(2026, 10, 4) + timedelta(days=offset))
        assert result.ok and result.empty == [], offset
        assert result.counts["sync_windows"] == 2, offset


def test_an_account_whose_campaign_ends_inside_the_window_must_still_load(
    tmp_path: Path, pacer: MetaPacer
) -> None:
    """The schedule reaches into the 2026-09-27..2026-10-03 window: the account could have spent, so an empty
    answer is a failed pull, not an ended account."""
    ending = {"campaigns": {"stop_time": "2026-09-28T12:00:00+0000"}}
    accounts = {ACCOUNT: FakeAccount(pacer=pacer), IDLE: ScheduledAccount(IDLE, ending, pacer=pacer)}
    result = _daily(tmp_path, pacer, accounts, date(2026, 10, 4))
    assert not result.ok and result.empty == [IDLE] and result.counts.get("sync_windows", 0) == 0
