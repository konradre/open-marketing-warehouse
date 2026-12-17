"""Google Ads replaces the (customer, day) slices of its window (DESIGN.md §4): a day the re-pull no longer
returns is cleared, a customer whose whole window comes back empty keeps its rows, and every customer must
load campaign rows for the run to be a sync (the dlt-custom-source skill).

No destination applies dlt's ``delete-insert`` in unit tests, so ``_delete_insert`` models it from the hints
the resource declares: delete every row whose merge-key values appear in the load, then insert the load's
rows that the ``hard_delete`` column (if the table has one) does not flag. ``tests/unit/test_slices.py``
checks the same against the SQL dlt runs on ClickHouse.
"""

from __future__ import annotations

from collections.abc import Sequence
from datetime import date
from pathlib import Path
from typing import Any

import dlt
import pytest

from omw.pipelines.google_ads import EmptyWindowError, row_counts, run_daily
from omw.sources.google_ads import google_ads
from omw.sources.google_ads.queries import REPORTS
from omw.sources.windows import Window
from tests.unit.google_ads.conftest import CUSTOMER, FakeGoogleAdsClient

WINDOW = Window(date(2026, 10, 1), date(2026, 10, 3))
OTHER = "9876543210"


class DroppingClient(FakeGoogleAdsClient):
    """Serves the fixtures without some days, or without any performance row for some customers."""

    def __init__(self) -> None:
        super().__init__()
        self.drop_days: set[str] = set()
        self.empty_customers: set[str] = set()

    def search_stream(self, customer_id: str, query: str) -> list[dict[str, Any]]:
        rows = super().search_stream(customer_id, query)
        if "segments.date" not in query:  # the campaign entities
            return rows
        if customer_id in self.empty_customers:
            return []
        return [row for row in rows if row["segments"]["date"] not in self.drop_days]


def _pull(client: FakeGoogleAdsClient, resource_name: str, customers: Sequence[str] = (CUSTOMER,)) -> Any:
    """One pull of a performance report: its rows (clearing rows included), merge key, hard-delete columns."""
    source = google_ads(customer_ids=list(customers), client=client, window=WINDOW, entities=False)
    resource = source.resources[resource_name]
    hints: dict[str, Any] = dict(resource.compute_table_schema())
    assert hints["write_disposition"] == "merge" and hints["x-merge-strategy"] == "delete-insert"
    columns = hints["columns"]
    key = [name for name, hint in columns.items() if hint.get("merge_key")]
    hard_delete = [name for name, hint in columns.items() if hint.get("hard_delete")]
    return list(resource), key, hard_delete


def _delete_insert(
    table: list[dict[str, Any]], load: list[dict[str, Any]], key: list[str], hard_delete: list[str]
) -> list[dict[str, Any]]:
    incoming = {tuple(row[k] for k in key) for row in load}
    kept = [row for row in table if tuple(row[k] for k in key) not in incoming]
    return kept + [row for row in load if not any(row.get(name) for name in hard_delete)]


def _sync(
    table: list[dict[str, Any]], client: FakeGoogleAdsClient, name: str, **kw: Any
) -> list[dict[str, Any]]:
    rows, key, hard_delete = _pull(client, name, **kw)
    return _delete_insert(table, rows, key, hard_delete)


@pytest.mark.parametrize("name", [f"performance_{report}" for report in REPORTS])
def test_a_day_the_re_pull_no_longer_returns_is_cleared(name: str) -> None:
    client = DroppingClient()
    table = _sync([], client, name)
    assert {row["date"] for row in table} == set(WINDOW)
    before = sorted(map(str, (row for row in table if row["date"] != date(2026, 10, 3))))
    client.drop_days = {"2026-10-03"}  # every campaign's clicks on that day credited back as invalid
    table = _sync(table, client, name)
    assert [row for row in table if row["date"] == date(2026, 10, 3)] == []
    assert sorted(map(str, table)) == before


def test_a_customer_whose_whole_window_comes_back_empty_keeps_its_rows() -> None:
    """An empty window is a failed pull (a wrong id, lost access), not a customer with nothing left: the
    run fails (below) and must not erase what the last good pull loaded."""
    client = DroppingClient()
    table = _sync([], client, "performance_campaigns", customers=[CUSTOMER, OTHER])
    kept = sorted(map(str, (row for row in table if row["customer_id"] == OTHER)))
    client.empty_customers = {OTHER}
    table = _sync(table, client, "performance_campaigns", customers=[CUSTOMER, OTHER])
    assert sorted(map(str, (row for row in table if row["customer_id"] == OTHER))) == kept
    assert len([row for row in table if row["customer_id"] == CUSTOMER]) == 9


def _pipeline(tmp_path: Path) -> dlt.Pipeline:
    return dlt.pipeline(
        pipeline_name="google_ads_slices",
        destination=dlt.destinations.dummy(completed_prob=1.0),
        dataset_name="google_ads",
        pipelines_dir=str(tmp_path),
    )


def test_daily_fails_when_one_customer_returns_no_campaign_rows(tmp_path: Path) -> None:
    client = DroppingClient()
    client.empty_customers = {OTHER}
    pipeline = _pipeline(tmp_path)
    with pytest.raises(EmptyWindowError, match=OTHER):
        run_daily(
            pipeline,
            today=date(2026, 10, 4),
            customer_ids=[CUSTOMER, OTHER],
            client=client,
            marts_sql=None,
            campaign_keys=False,
        )
    counts = row_counts(pipeline)  # what went to staging: 9 rows, and 28 clearing rows for the empty days
    assert counts["performance_campaigns"] == 9 + 28 and counts.get("sync_windows", 0) == 0
