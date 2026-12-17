"""Slices ruling Q3: a split day that does not add up fails only its own account. That account loads nothing
and writes no sync log row; every other account loads and logs; the run still fails at the end."""

from __future__ import annotations

from typing import Any

import pytest
from dlt.pipeline.exceptions import PipelineStepFailed

from omw.pipelines import linkedin_ads as pipeline_module
from omw.pipelines.sync_log import SyncResult
from omw.sources.linkedin_ads.analytics import AnalyticsCapError, SplitDayError

BAD = "500000002"


class _Source:
    def __init__(self, account_ids: list[str]) -> None:
        self.account_ids = account_ids
        self.resources = {"sync_windows": [{"account_id": account} for account in account_ids]}


def _orchestrate(monkeypatch: pytest.MonkeyPatch, failure: BaseException) -> list[str]:
    """Run ``run_daily`` over three accounts with the loading faked: ``BAD`` fails its extract."""
    logged: list[str] = []
    monkeypatch.setattr(
        pipeline_module,
        "check_version",
        lambda *a, **k: type("S", (), {"expired": False, "expiring": False})(),
    )
    monkeypatch.setattr(pipeline_module, "linkedin_ads", lambda account_ids, **k: _Source(list(account_ids)))

    def run_then_log(pipeline: Any, source: _Source, **kwargs: Any) -> SyncResult:
        (account,) = source.account_ids
        if account == BAD:
            raise PipelineStepFailed(pipeline, "extract", "1", failure)
        logged.append(account)
        return SyncResult(counts={"ad_analytics": 2, "sync_windows": 1}, logged=True)

    monkeypatch.setattr(pipeline_module, "run_then_log", run_then_log)
    pipeline = type("P", (), {"has_pending_data": False, "pipeline_name": "linkedin_ads"})()
    with pytest.raises(Exception) as caught:
        pipeline_module.run_daily(
            pipeline, account_ids=["500000001", BAD, "500000003"], marts_sql=None, campaign_keys=False
        )
    logged.append(f"raised:{type(caught.value).__name__}")
    return logged


def test_a_split_day_that_does_not_add_up_fails_only_its_account(monkeypatch: pytest.MonkeyPatch) -> None:
    logged = _orchestrate(monkeypatch, SplitDayError("batches 10 impressions, account 11"))
    assert logged == ["500000001", "500000003", "raised:SplitDayError"]


def test_any_other_failure_stops_the_run_at_that_account(monkeypatch: pytest.MonkeyPatch) -> None:
    """Only a split day is confined to its account; anything else (an HTTP error, a cap that cannot be
    split) stops the run as before, so the accounts after it wait for the next run."""
    logged = _orchestrate(monkeypatch, AnalyticsCapError("a single day is still at the cap"))
    assert logged == ["500000001", "raised:PipelineStepFailed"]
