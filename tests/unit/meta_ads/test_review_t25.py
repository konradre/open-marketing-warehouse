"""Review T25 of the slices candidate, Meta: an account whose live campaign, live ad set and live ad never
meet failed every run.

``effective_status`` follows the parents (an ad set under a paused campaign reads ``CAMPAIGN_PAUSED``), but a
schedule does not: Meta keeps ``ACTIVE`` on a campaign or ad set past its end. The gate tested campaigns, ad
sets and ads apart, so a campaign in schedule holding only ended ad sets, beside an ad set in schedule under
an ended campaign, made the account live although nothing in it could deliver.
"""

from __future__ import annotations

from datetime import date
from pathlib import Path
from typing import Any

import dlt
import pytest

from omw.pacing import MetaPacer
from omw.pipelines.meta_ads import run
from tests.unit.meta_ads.conftest import ACCOUNT, FakeAccount, FakeJob

CAMPAIGN_1, CAMPAIGN_2 = "23850000000000001", "23850000000000002"
AD_SET_1, AD_SET_2 = "23860000000000001", "23860000000000002"
ENDED = "2026-09-01T00:00:00+0000"  # the daily window of 2026-10-04 is 2026-09-27..2026-10-03


class Overridden(FakeAccount):
    """The recorded entities with some fields replaced per id, and no insights at all."""

    def __init__(self, overrides: dict[str, dict[str, str]], **kwargs: Any) -> None:
        super().__init__(**kwargs)
        self.overrides = overrides

    def _entities(self, name: str, fields: Any, params: dict[str, Any]) -> Any:
        for row in super()._entities(name, fields, params):
            yield {**row, **self.overrides.get(str(row["id"]), {})}

    def get_insights(self, params: dict[str, Any], is_async: bool = False) -> Any:
        super().get_insights(params, is_async)
        return FakeJob([])


def _daily(tmp_path: Path, pacer: MetaPacer, account: FakeAccount) -> Any:
    pipeline = dlt.pipeline(
        pipeline_name="meta_t25",
        destination=dlt.destinations.dummy(completed_prob=1.0),
        dataset_name="meta_ads",
        pipelines_dir=str(tmp_path),
    )
    return run(
        pipeline,
        "daily",
        [ACCOUNT],
        today=date(2026, 10, 4),
        pacer=pacer,
        apply_sql=False,
        record_ops=False,
        accounts={ACCOUNT: account},
    )


@pytest.mark.parametrize(
    "overrides",
    [
        pytest.param(
            {CAMPAIGN_1: {"stop_time": ENDED}, AD_SET_2: {"effective_status": "ACTIVE", "end_time": ENDED}},
            id="the-live-ad-set-under-an-ended-campaign",
        ),
        pytest.param(
            {
                AD_SET_1: {"end_time": ENDED},  # its two ads still read ACTIVE
                AD_SET_2: {"effective_status": "ACTIVE"},
                "23870000000000003": {"effective_status": "PAUSED"},  # the only ad of the live ad set
            },
            id="the-live-ad-in-an-ended-ad-set",
        ),
    ],
)
def test_an_account_whose_live_parts_never_meet_is_a_sync(
    tmp_path: Path, pacer: MetaPacer, overrides: dict[str, dict[str, str]]
) -> None:
    result = _daily(tmp_path, pacer, Overridden(overrides, pacer=pacer))
    assert result.ok and result.empty == [] and result.counts["sync_windows"] == 1


def test_an_account_whose_live_campaign_has_a_live_ad_set_and_ad_still_fails_when_empty(
    tmp_path: Path, pacer: MetaPacer
) -> None:
    result = _daily(tmp_path, pacer, Overridden({}, pacer=pacer))
    assert not result.ok and result.empty == [ACCOUNT] and result.counts.get("sync_windows", 0) == 0
