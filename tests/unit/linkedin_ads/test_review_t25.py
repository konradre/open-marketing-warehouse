"""Review T25 of the slices candidate, LinkedIn: inputs under which a healthy account failed every run or a
row was counted twice.

- An account whose only campaigns read ``ACTIVE`` but are scheduled outside the window (a launch next
  month, a schedule that ended) cannot deliver: an empty window is the right answer, not a failed pull. The
  gate read the status alone, so such an account failed every run and held back the other accounts' sync
  log, the finding that rejected 72cdd11 (b) and 8d7954f (b), on LinkedIn.
- An account id listed twice was fetched twice into one load: ``delete-insert`` deletes the slice once and
  inserts both copies of every row.
"""

from __future__ import annotations

from datetime import date
from pathlib import Path
from typing import Any

import dlt
import pytest
import responses

from omw.pipelines.linkedin_ads import EmptyWindowError, run_daily
from omw.sources.linkedin_ads import LinkedInAuth
from tests.unit.linkedin_ads.conftest import ACCOUNT, fast_session, register_api

START = '"start": 1788566400000'  # 2026-09-05, every recorded campaign and group starts then
LATE_NOVEMBER = date(2026, 12, 1)  # the recorded analytics hold nothing in its 7-day window
EARLY_OCTOBER = date(2026, 10, 4)  # the recorded analytics fill its window


def _pipeline(tmp_path: Path, name: str = "linkedin_t25") -> dlt.Pipeline:
    return dlt.pipeline(
        pipeline_name=name,
        destination=dlt.destinations.dummy(completed_prob=1.0),
        dataset_name="linkedin_ads",
        pipelines_dir=str(tmp_path / name),
    )


def _with_campaigns(monkeypatch: pytest.MonkeyPatch, schedule: str) -> None:
    """Every campaign (not the groups) gets ``schedule`` in place of its recorded run schedule."""
    from tests.unit.linkedin_ads import conftest

    recorded = conftest.body

    def patched(name: str) -> str:
        text = recorded(name)
        return text.replace(START, schedule) if name.startswith("campaigns_") else text

    monkeypatch.setattr(conftest, "body", patched)


def _run(tmp_path: Path, auth: LinkedInAuth, today: date, accounts: list[str], **kw: Any) -> dict[str, int]:
    with responses.RequestsMock(assert_all_requests_are_fired=False) as mock:
        register_api(mock, cap=15_000)
        return run_daily(
            _pipeline(tmp_path, **kw),
            today=today,
            account_ids=accounts,
            auth=auth,
            session=fast_session(auth),
            marts_sql=None,
            campaign_keys=False,
        )


@pytest.mark.parametrize(
    "schedule",
    [
        pytest.param('"start": 1798761600000', id="starts-after-the-window"),  # 2027-01-01
        pytest.param(f'{START}, "end": 1790000000000', id="ended-before-the-window"),  # 2026-09-21
    ],
)
def test_an_account_whose_active_campaigns_are_scheduled_outside_the_window_is_a_sync(
    tmp_path: Path, auth: LinkedInAuth, monkeypatch: pytest.MonkeyPatch, schedule: str
) -> None:
    _with_campaigns(monkeypatch, schedule)
    counts = _run(tmp_path, auth, LATE_NOVEMBER, [ACCOUNT])
    assert counts.get("ad_analytics", 0) == 0 and counts.get("campaigns") == 3
    assert counts["sync_windows"] == 1


def test_an_account_whose_active_campaign_runs_into_the_window_still_fails_when_empty(
    tmp_path: Path, auth: LinkedInAuth, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The schedule narrows the gate, it does not open it: a campaign that ends inside the window could
    deliver, so an empty window is a failed pull."""
    _with_campaigns(monkeypatch, f'{START}, "end": 1795564800000')  # 2026-11-26, inside the window
    with pytest.raises(EmptyWindowError, match=ACCOUNT):
        _run(tmp_path, auth, LATE_NOVEMBER, [ACCOUNT])


def test_an_account_listed_twice_is_read_once(tmp_path: Path, auth: LinkedInAuth) -> None:
    once = _run(tmp_path, auth, EARLY_OCTOBER, [ACCOUNT], name="once")
    twice = _run(tmp_path, auth, EARLY_OCTOBER, [ACCOUNT, f" {ACCOUNT}", ACCOUNT], name="twice")
    assert once["ad_analytics"] > 0 and once["ad_analytics_creatives"] > 0
    assert twice == once
