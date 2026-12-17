"""Review T25 of the slices candidate, Google Ads: a customer that cannot deliver failed every run.

The candidate made every customer of the run load campaign rows (``run_then_log(per="customer_id")``) without
the live gate it gave Meta and LinkedIn. Google Ads returns no row for a day without metrics, so a customer
whose campaigns are all paused, removed or past their end date loads nothing in its 30-day window: the run
failed and wrote no sync log row for any customer, on every run, the finding that rejected 72cdd11 (b) and
8d7954f (b), on Google Ads.
"""

from __future__ import annotations

from datetime import date
from pathlib import Path
from typing import Any

import dlt
import pytest

from omw.pipelines.google_ads import EmptyWindowError, run_daily
from tests.unit.google_ads.conftest import CUSTOMER
from tests.unit.google_ads.test_slices import OTHER, DroppingClient

TODAY = date(2026, 10, 4)  # its 30-day window ends 2026-10-03


class ScheduledClient(DroppingClient):
    """``DroppingClient`` whose entities for the empty customers carry ``campaign`` overrides."""

    def __init__(self, **campaign: str) -> None:
        super().__init__()
        self.campaign = campaign

    def search_stream(self, customer_id: str, query: str) -> list[dict[str, Any]]:
        rows = super().search_stream(customer_id, query)
        if "segments.date" not in query and customer_id in self.empty_customers:
            for row in rows:
                row["campaign"].update(self.campaign)
        return rows


def _run(tmp_path: Path, client: DroppingClient) -> dict[str, int]:
    pipeline = dlt.pipeline(
        pipeline_name="google_ads_t25",
        destination=dlt.destinations.dummy(completed_prob=1.0),
        dataset_name="google_ads",
        pipelines_dir=str(tmp_path),
    )
    return run_daily(
        pipeline,
        today=TODAY,
        customer_ids=[CUSTOMER, OTHER],
        client=client,
        marts_sql=None,
        campaign_keys=False,
    )


@pytest.mark.parametrize(
    "campaign",
    [
        pytest.param({"status": "PAUSED"}, id="paused"),
        pytest.param({"status": "REMOVED"}, id="removed"),
        pytest.param({"endDate": "2026-08-31"}, id="ended-before-the-window"),
        pytest.param({"startDate": "2026-11-01"}, id="starts-after-the-window"),
    ],
)
def test_a_customer_that_cannot_deliver_in_the_window_is_a_sync(
    tmp_path: Path, campaign: dict[str, str]
) -> None:
    client = ScheduledClient(**campaign)
    client.empty_customers = {OTHER}
    counts = _run(tmp_path, client)
    assert counts["sync_windows"] == 2 and counts["performance_campaigns"] > 0


def test_a_customer_whose_campaign_ends_inside_the_window_still_fails_when_empty(tmp_path: Path) -> None:
    client = ScheduledClient(endDate="2026-09-20")
    client.empty_customers = {OTHER}
    with pytest.raises(EmptyWindowError, match=OTHER):
        _run(tmp_path, client)


def test_a_run_without_the_campaign_entities_requires_rows_from_every_customer(tmp_path: Path) -> None:
    client = ScheduledClient(status="PAUSED")
    client.empty_customers = {OTHER}
    pipeline = dlt.pipeline(
        pipeline_name="google_ads_t25_no_entities",
        destination=dlt.destinations.dummy(completed_prob=1.0),
        dataset_name="google_ads",
        pipelines_dir=str(tmp_path),
    )
    with pytest.raises(EmptyWindowError, match=OTHER):
        run_daily(
            pipeline,
            today=TODAY,
            customer_ids=[CUSTOMER, OTHER],
            client=client,
            entities=False,
            marts_sql=None,
            campaign_keys=False,
        )
