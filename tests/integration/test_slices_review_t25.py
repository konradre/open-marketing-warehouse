"""Review T25 of the slices candidate on ClickHouse: a warehouse loaded before the candidate (its report
tables have no ``_omw_cleared`` column) takes the first run after it, and a later clearing run deletes only
the day it should."""

from __future__ import annotations

from collections.abc import Iterator
from datetime import timedelta
from typing import Any

import dlt
import pytest
from clickhouse_connect.driver.client import Client

from omw.sources.linkedin_ads.analytics import ANALYTICS_MERGE_KEY, MERGE_DISPOSITION, analytics_path
from omw.sources.linkedin_ads.shapes import analytics_columns, shape_analytics
from omw.sources.slices import CLEARED
from tests.integration.test_slices_clickhouse import START, TABLE, WINDOW, _run, _stored, pipeline
from tests.unit.linkedin_ads.capped import CappedAnalytics
from tests.unit.linkedin_ads.conftest import ACCOUNT

pytestmark = pytest.mark.integration

__all__ = ["pipeline"]  # the fixture, shared with the candidate's own module


def _before_the_candidate(pipeline: dlt.Pipeline, account: CappedAnalytics) -> None:
    """The creative analytics as the branch before the candidate loaded them: no clearing column."""

    def rows() -> Iterator[list[dict[str, Any]]]:
        path = analytics_path(ACCOUNT, WINDOW, "CREATIVE")
        yield [shape_analytics(ACCOUNT, "EUR", item, "CREATIVE") for item in account(path)]

    pipeline.run(
        dlt.resource(
            rows,
            name="ad_analytics_creatives",
            write_disposition=MERGE_DISPOSITION,
            merge_key=list(ANALYTICS_MERGE_KEY),
            columns=analytics_columns("CREATIVE"),
        )
    )


def test_a_table_loaded_before_the_candidate_takes_the_clearing_column_and_keeps_its_rows(
    pipeline: dlt.Pipeline, admin_client: Client
) -> None:
    account = CappedAnalytics({"810001": 2, "810002": 1}, START, days=3, cap=10**6)
    _before_the_candidate(pipeline, account)
    old = _stored(admin_client)
    assert len(old) == 9
    columns = {
        name
        for (name,) in admin_client.query(
            f"SELECT name FROM system.columns WHERE database = 'raw' AND table = '{TABLE.split('.')[1]}'"
        ).result_rows
    }
    assert CLEARED not in columns

    _run(pipeline, account, cap=10**6)  # the first run after the upgrade: the same answer
    assert _stored(admin_client) == old
    assert admin_client.query(f"SELECT countIf({CLEARED}) FROM {TABLE}").result_rows[0][0] == 0

    second_day = START + timedelta(days=1)

    def gone(path: str) -> list[dict[str, Any]]:
        return [row for row in account(path) if row["dateRange"]["start"]["day"] != second_day.day]

    _run(pipeline, gone, cap=10**6)
    assert _stored(admin_client) == [row for row in old if row[0] != second_day]


def test_a_merge_whose_insert_fails_keeps_the_rows_it_would_have_replaced(
    pipeline: dlt.Pipeline, admin_client: Client
) -> None:
    account = CappedAnalytics({"810001": 2, "810002": 1}, START, days=3, cap=10**6)
    _run(pipeline, account, cap=10**6)
    old = _stored(admin_client)
    assert len(old) == 9
    # Any failure of the INSERT ... SELECT after the DELETE (a memory or quota limit, a dropped
    # connection); a CHECK constraint on the stored table makes it deterministic.
    admin_client.command(f"ALTER TABLE {TABLE} ADD CONSTRAINT t25_small CHECK impressions < 1000")

    def large(path: str) -> list[dict[str, Any]]:
        return [{**row, "impressions": 5000} for row in account(path)]

    with pytest.raises(Exception):  # noqa: B017 - dlt wraps the ClickHouse error in its own
        _run(pipeline, large, cap=10**6)
    assert _stored(admin_client) == old


def test_the_run_after_a_failed_insert_replaces_the_window_once(
    pipeline: dlt.Pipeline, admin_client: Client
) -> None:
    """The failed merge leaves the old rows; once the cause is gone, the next run (which loads the pending
    package first, if dlt kept it) leaves the new rows, each once, and no row of the earlier load."""
    account = CappedAnalytics({"810001": 2, "810002": 1}, START, days=3, cap=10**6)
    _run(pipeline, account, cap=10**6)
    old = _stored(admin_client)
    admin_client.command(f"ALTER TABLE {TABLE} ADD CONSTRAINT t25_small CHECK impressions < 1000")

    def large(path: str) -> list[dict[str, Any]]:
        return [{**row, "impressions": 5000} for row in account(path)]

    with pytest.raises(Exception):  # noqa: B017 - dlt wraps the ClickHouse error in its own
        _run(pipeline, large, cap=10**6)
    admin_client.command(f"ALTER TABLE {TABLE} DROP CONSTRAINT t25_small")
    _run(pipeline, large, cap=10**6)
    assert _stored(admin_client) == [(day, creative, 5000) for day, creative, _ in old]
    loads = admin_client.query(f"SELECT uniqExact(_dlt_load_id) FROM {TABLE}").result_rows[0][0]
    assert loads == 1
