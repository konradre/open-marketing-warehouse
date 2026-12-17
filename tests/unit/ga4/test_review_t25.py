"""Review T25 of the slices candidate, GA4: a short answer that paging took for a complete one.

``GA4Client.run_report`` pages with ``limit`` and ``offset`` and stopped at the first empty page, even when
that page still reported more rows (``rowCount``) than were read. Before the candidate the days it never
reached kept their stale rows; with clearing rows they are deleted: real rows lost on a short answer.
A page that reports more rows than were read and returns none is now an error, and paging asks for an
order on every dimension so that one offset means the same row on every page.
"""

from __future__ import annotations

import json
from datetime import date
from typing import Any

import pytest
import responses

from omw.sources.ga4 import METRICS, GA4Client, ga4
from omw.sources.ga4.client import GA4PagingError, default_session
from omw.sources.slices import is_cleared
from omw.sources.windows import Window
from tests.unit.ga4.conftest import PROPERTY

URL = GA4Client.report_url(PROPERTY)
WINDOW = Window(date(2026, 10, 1), date(2026, 10, 3))


def _row(day: str, sessions: int = 5) -> dict[str, Any]:
    return {"dimensionValues": [{"value": day}], "metricValues": [{"value": str(sessions)} for _ in METRICS]}


def _client() -> GA4Client:
    return GA4Client(
        lambda: "tok", session=default_session(max_attempts=1, backoff_factor=0.0, timeout=5), limit=2
    )


def _core(client: GA4Client) -> list[dict[str, Any]]:
    resource = ga4(property_ids=[PROPERTY], client=client, window=WINDOW, grains=["core"]).resources["core"]
    return [row for page in resource for row in (page if isinstance(page, list) else [page])]


@responses.activate
def test_an_empty_page_short_of_the_row_count_fails_instead_of_clearing_the_days_it_never_reached() -> None:
    responses.post(URL, json={"rows": [_row("20261001"), _row("20261002")], "rowCount": 3})
    responses.post(URL, json={"rowCount": 3})  # the third row (2026-10-03) never comes
    with pytest.raises(Exception) as failure:
        # Without the error: a clearing row for 2026-10-03, which holds a real row, and the load deletes it.
        _core(_client())
    cause: BaseException | None = failure.value
    while cause is not None and not isinstance(cause, GA4PagingError):
        cause = cause.__cause__ or cause.__context__
    assert isinstance(cause, GA4PagingError)


@responses.activate
def test_an_empty_page_that_reports_no_more_rows_ends_paging() -> None:
    responses.post(URL, json={"rows": [_row("20261001"), _row("20261002")], "rowCount": 3})
    responses.post(URL, json={"rowCount": 2})  # GA4 settled a row away meanwhile
    rows = _core(_client())
    assert len([row for row in rows if not is_cleared(row)]) == 2


@responses.activate
def test_paging_orders_the_report_on_every_dimension() -> None:
    responses.post(URL, json={"rows": [_row("20261001")], "rowCount": 1})
    list(_client().run_report(PROPERTY, WINDOW.start, WINDOW.end, ["date", "sessionSource"], METRICS))
    body = json.loads(responses.calls[0].request.body or "")
    assert body["orderBys"] == [
        {"dimension": {"dimensionName": "date"}},
        {"dimension": {"dimensionName": "sessionSource"}},
    ]
