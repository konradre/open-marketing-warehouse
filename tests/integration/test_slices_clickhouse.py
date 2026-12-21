"""Slice replacement through dlt into ClickHouse: clearing rows delete and are never stored, and a LinkedIn
split day that does not add up (option A, docs/design/slices-options.md) loads and deletes nothing.

The creative analytics resource runs against a synthetic ``adAnalytics`` (``CappedAnalytics``); only the
destination is real.
"""

from __future__ import annotations

from collections.abc import Iterator
from datetime import date, timedelta
from typing import Any

import dlt
import pytest
from clickhouse_connect.driver.client import Client

from omw.pipelines.destination import clickhouse
from omw.sources.linkedin_ads.analytics import SplitDayError, analytics_resource
from omw.sources.slices import CLEARED
from omw.sources.windows import Window
from tests.integration.conftest import setting
from tests.unit.linkedin_ads.capped import CappedAnalytics
from tests.unit.linkedin_ads.conftest import ACCOUNT
from tests.unit.linkedin_ads.test_slice_chunks import FakeClient

pytestmark = pytest.mark.integration

DATASET = "slices_it"
TABLE = f"raw.{DATASET}___ad_analytics_creatives"
START = date(2026, 10, 1)
WINDOW = Window(START, START + timedelta(days=2))


def _drop(admin_client: Client) -> None:
    for (name,) in admin_client.query(
        "SELECT name FROM system.tables WHERE database = 'raw' AND name LIKE {p:String}",
        parameters={"p": f"{DATASET}%"},
    ).result_rows:
        admin_client.command(f"DROP TABLE IF EXISTS raw.`{name}`")


@pytest.fixture
def pipeline(admin_client: Client, tmp_path_factory: pytest.TempPathFactory) -> Iterator[dlt.Pipeline]:
    _drop(admin_client)
    destination = clickhouse(
        credentials={
            "host": setting("OMW_CLICKHOUSE_HOST"),
            "port": int(setting("OMW_CLICKHOUSE_NATIVE_PORT")),
            "http_port": int(setting("OMW_CLICKHOUSE_HTTP_PORT")),
            "username": "pipeline",
            "password": setting("OMW_PIPELINE_PASSWORD"),
            "database": "raw",
            "secure": 0,
        }
    )
    yield dlt.pipeline(
        pipeline_name="slices_it",
        destination=destination,
        dataset_name=DATASET,
        pipelines_dir=str(tmp_path_factory.mktemp("dlt")),
    )
    _drop(admin_client)


def _run(pipeline: dlt.Pipeline, fetch: Any, cap: int) -> None:
    pipeline.run(analytics_resource(FakeClient(fetch), [ACCOUNT], WINDOW, "CREATIVE", cap))  # type: ignore[arg-type]


def _stored(admin_client: Client) -> list[tuple[date, str, int]]:
    return [
        (day, creative, int(impressions))
        for day, creative, impressions in admin_client.query(
            f"SELECT date, creative_id, impressions FROM {TABLE} ORDER BY date, creative_id"
        ).result_rows
    ]


def test_a_day_gone_from_the_re_pull_is_deleted_and_no_clearing_row_is_stored(
    pipeline: dlt.Pipeline, admin_client: Client
) -> None:
    account = CappedAnalytics({"810001": 2, "810002": 1}, START, days=3, cap=10**6)
    _run(pipeline, account, cap=10**6)
    assert len(_stored(admin_client)) == 9
    second_day = START + timedelta(days=1)

    def gone(path: str) -> list[dict[str, Any]]:
        return [row for row in account(path) if row["dateRange"]["start"]["day"] != second_day.day]

    _run(pipeline, gone, cap=10**6)
    assert {day for day, _, _ in _stored(admin_client)} == {START, START + timedelta(days=2)}
    assert admin_client.query(f"SELECT countIf({CLEARED}) FROM {TABLE}").result_rows[0][0] == 0


def test_split_days_that_add_up_replace_the_window_and_one_that_does_not_changes_nothing(
    pipeline: dlt.Pipeline, admin_client: Client
) -> None:
    before = CappedAnalytics({"810001": 3, "810002": 3, "810003": 2}, START, days=3, cap=10**6)
    _run(pipeline, before, cap=10**6)
    loaded = _stored(admin_client)
    assert len(loaded) == 24

    # Every day is past the cap of 4 and split by campaign; the campaign pivot leaves out 810003 on day 2.
    after = CappedAnalytics({"810001": 3, "810002": 3, "810003": 2}, START, days=3, cap=4)
    second_day = START + timedelta(days=1)

    def omits(path: str) -> list[dict[str, Any]]:
        rows = after(path)
        if "pivot=CAMPAIGN" in path and f"day:{second_day.day})" in path:
            return [row for row in rows if not row["pivotValues"][0].endswith(":810003")]
        return rows

    with pytest.raises(Exception) as failure:
        _run(pipeline, omits, cap=4)
    cause: BaseException | None = failure.value
    while cause is not None and not isinstance(cause, SplitDayError):
        cause = cause.__cause__ or cause.__context__
    assert isinstance(cause, SplitDayError)
    assert _stored(admin_client) == loaded
    assert not pipeline.has_pending_data  # nothing of the failed run is left for a later run to load

    # The same split without the omission: one creative of 810002 is gone (a credit); nothing stale stays.
    final = CappedAnalytics({"810001": 3, "810002": 2, "810003": 2}, START, days=3, cap=4)
    _run(pipeline, final, cap=4)
    assert len(_stored(admin_client)) == 21
    assert "8100020002" not in {creative for _, creative, _ in _stored(admin_client)}
