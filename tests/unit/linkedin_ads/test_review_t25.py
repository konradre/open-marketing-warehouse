"""Review T25 of the slices candidate, LinkedIn: inputs under which a healthy account failed every run or a
row was counted twice.

- An account whose only campaigns read ``ACTIVE`` but are scheduled outside the window (a launch next
  month, a schedule that ended) cannot deliver: an empty window is the right answer, not a failed pull. The
  gate read the status alone, so such an account failed every run and held back the other accounts' sync
  log, the finding that rejected 72cdd11 (b) and 8d7954f (b), on LinkedIn.
- An account id listed twice was fetched twice into one load: ``delete-insert`` deletes the slice once and
  inserts both copies of every row.
- A day read in one request that names a creative twice loaded both copies; option A fails only a split day
  that does.
- A capped window is asked again in halves; a half that came back short was trusted, although the cut-off
  response named the rows it left out.
"""

from __future__ import annotations

from datetime import date, timedelta
from pathlib import Path
from typing import Any

import dlt
import pytest
import responses

from omw.pipelines.linkedin_ads import EmptyWindowError, run_daily
from omw.sources.linkedin_ads import LinkedInAuth
from omw.sources.linkedin_ads.analytics import (
    AnalyticsDuplicateError,
    SplitDayError,
    analytics_resource,
    fetch_analytics,
)
from omw.sources.windows import Window
from tests.unit.linkedin_ads.capped import CappedAnalytics
from tests.unit.linkedin_ads.conftest import ACCOUNT, fast_session, register_api
from tests.unit.linkedin_ads.test_slice_chunks import FakeClient

START = '"start": 1788566400000'  # 2026-09-05, every recorded campaign and group starts then
LATE_NOVEMBER = date(2026, 12, 1)  # the recorded analytics hold nothing in its 7-day window
EARLY_OCTOBER = date(2026, 10, 4)  # the recorded analytics fill its window
WINDOW = Window(date(2026, 10, 1), date(2026, 10, 3))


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


# --- a creative answered twice on a day read in one request ---


def test_a_creative_answered_twice_on_an_unsplit_day_fails_instead_of_loading_twice() -> None:
    """Option A fails a split day that names a creative twice; a day read in one request loaded both copies
    (delete-insert keeps every row of the load), counting that creative's spend twice."""
    account = CappedAnalytics({"810001": 2, "810002": 1}, WINDOW.start, days=3, cap=10**6)

    def twice(path: str) -> list[dict[str, Any]]:
        rows = account(path)
        return rows + rows[:1] if "pivot=CREATIVE" in path else rows

    resource = analytics_resource(FakeClient(twice), [ACCOUNT], WINDOW, "CREATIVE", 10**6)  # type: ignore[arg-type]
    with pytest.raises(Exception) as failure:
        list(resource)
    cause: BaseException | None = failure.value
    while cause is not None and not isinstance(cause, AnalyticsDuplicateError):
        cause = cause.__cause__ or cause.__context__
    assert isinstance(cause, AnalyticsDuplicateError)


def test_the_same_creative_on_two_days_or_in_two_accounts_is_no_duplicate() -> None:
    account = CappedAnalytics({"810001": 2}, WINDOW.start, days=3, cap=10**6)
    resource = analytics_resource(FakeClient(account), [ACCOUNT, "512345679"], WINDOW, "CREATIVE", 10**6)  # type: ignore[arg-type]
    assert len(list(resource)) == 2 * 2 * 3  # dlt hands the rows on one by one


# --- a short half of a capped window ---


def test_a_short_half_of_a_capped_window_fails_instead_of_replacing_the_day_with_part_of_it() -> None:
    """The cut-off response of a window proves the rows it holds exist; option A holds the batches of a
    split day against that proof but trusted the halves of a split window. A half that comes back short
    (under the cap) replaced its days with part of them, and cleared a day it answered with nothing."""
    account = CappedAnalytics({"810001": 3}, WINDOW.start, days=2, cap=4)
    window = Window(WINDOW.start, WINDOW.start + timedelta(days=1))

    def short(path: str) -> list[dict[str, Any]]:
        rows = account(path)
        one_day = "day:1),end:(year:2026,month:10,day:1)" in path
        return rows[:1] if one_day and "pivot=CREATIVE" in path else rows

    with pytest.raises(SplitDayError, match="8100010001"):
        list(fetch_analytics(short, ACCOUNT, window, "CREATIVE", cap=4))


def test_halves_that_answer_every_row_of_the_cut_off_window_load() -> None:
    account = CappedAnalytics({"810001": 3}, WINDOW.start, days=2, cap=4)
    window = Window(WINDOW.start, WINDOW.start + timedelta(days=1))
    pages = list(fetch_analytics(account, ACCOUNT, window, "CREATIVE", cap=4))
    assert sum(len(page) for page in pages) == 6


# --- the live gate joins a campaign to its own group and creatives ---


def _swap_group_statuses(text: str) -> str:
    """700001 (holding the two ACTIVE campaigns) PAUSED, 700002 (holding only the PAUSED 800003) ACTIVE."""
    text = text.replace('"status": "ACTIVE"', '"status": "_"', 1)
    return text.replace('"status": "PAUSED"', '"status": "ACTIVE"', 1).replace(
        '"status": "_"', '"status": "PAUSED"'
    )


def _move_the_live_creative(text: str) -> str:
    """900001 (of 800001) PAUSED; 900002, still ACTIVE, moved to the PAUSED 800003."""
    text = text.replace('"intendedStatus": "ACTIVE"', '"intendedStatus": "PAUSED"', 1)
    return text.replace("urn:li:sponsoredCampaign:800002", "urn:li:sponsoredCampaign:800003")


@pytest.mark.parametrize(
    ("fixture", "edit"),
    [
        pytest.param("campaign_groups", _swap_group_statuses, id="live-campaigns-in-a-paused-group"),
        pytest.param("creatives", _move_the_live_creative, id="the-live-creative-in-a-paused-campaign"),
    ],
)
def test_an_account_whose_live_parts_never_meet_is_a_sync(
    tmp_path: Path, auth: LinkedInAuth, monkeypatch: pytest.MonkeyPatch, fixture: str, edit: Any
) -> None:
    """Campaigns, groups and creatives were tested apart: an ACTIVE campaign, an ACTIVE group and an ACTIVE
    creative anywhere in the account made it live, though no ACTIVE campaign sat in an ACTIVE group with an
    ACTIVE creative of its own. Nothing could serve, yet the account failed every run."""
    from tests.unit.linkedin_ads import conftest

    recorded = conftest.body
    monkeypatch.setattr(
        conftest, "body", lambda name: edit(recorded(name)) if name == fixture else recorded(name)
    )
    counts = _run(tmp_path, auth, LATE_NOVEMBER, [ACCOUNT])
    assert counts.get("ad_analytics", 0) == 0 and counts["sync_windows"] == 1


def test_an_account_whose_live_campaign_has_a_live_group_and_creative_still_fails_when_empty(
    tmp_path: Path, auth: LinkedInAuth
) -> None:
    with pytest.raises(EmptyWindowError, match=ACCOUNT):
        _run(tmp_path, auth, date(2026, 11, 20), [ACCOUNT])  # nothing recorded in 2026-11-13..19


# --- option A on a day LinkedIn is still settling ---


@pytest.mark.xfail(
    strict=True,
    raises=SplitDayError,
    reason=(
        "T25 open, needs the operator's ruling (slices-options.md §6 Q3): the batches and the account total "
        "of a split day are read moments apart; while LinkedIn still settles the day (yesterday, at the "
        "default run hour) they differ, and option A fails the whole LinkedIn run for every account. An "
        "account big enough to split a day can fail run after run until the day settles."
    ),
)
def test_a_split_day_still_settling_between_its_requests_loads() -> None:
    account = CappedAnalytics({"810001": 3, "810002": 3}, WINDOW.start, days=1, cap=4)
    asked = 0

    def settling(path: str) -> list[dict[str, Any]]:
        nonlocal asked
        asked += 1  # every later request sees a few more impressions on the day
        return [{**row, "impressions": row["impressions"] + asked} for row in account(path)]

    day = Window(WINDOW.start, WINDOW.start)
    assert sum(len(page) for page in fetch_analytics(settling, ACCOUNT, day, "CREATIVE", cap=4)) == 6
