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


@pytest.mark.xfail(
    strict=True,
    reason=(
        "T25 open: dlt's ClickHouse merge is not atomic (ClickHouse has no transactions): the DELETE of the "
        "re-pulled slices runs, then the INSERT from staging fails, and the window's rows read as gone "
        "until the package loads (dlt keeps it pending and the next run loads it first; a terminal error "
        "abandons it). Not specific to the slices candidate: delete-insert did the same before it. A fix "
        "replaces dlt's merge job (insert, then delete the older load ids of the same keys)."
    ),
)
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
