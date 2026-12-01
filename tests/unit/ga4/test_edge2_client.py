"""GA4 client and entry point, round 2: a row count that moves between pages, a page of the API maximum,
a body that is not JSON, leap-day ranges, the quota log, and the ``daily`` command line."""

from __future__ import annotations

import json
import logging
from collections.abc import Iterator
from datetime import date
from typing import Any

import pytest
import requests
import responses

from omw.pipelines import ga4 as ga4_pipeline
from omw.sources.ga4 import METRICS, RE_PULL_DAYS, GA4Client
from omw.sources.ga4.client import MAX_LIMIT, default_session
from tests.unit.ga4.conftest import PROPERTY

URL = GA4Client.report_url(PROPERTY)
DIMS = ["date", "sessionDefaultChannelGroup"]


def _client(limit: int = MAX_LIMIT) -> GA4Client:
    return GA4Client(
        lambda: "tok", session=default_session(max_attempts=2, backoff_factor=0.0, timeout=5), limit=limit
    )


def _row(channel: str, day: str = "20261001") -> dict[str, Any]:
    return {
        "dimensionValues": [{"value": day}, {"value": channel}],
        "metricValues": [{"value": "1"} for _ in METRICS],
    }


def _pull(client: GA4Client, start: date = date(2026, 10, 1), end: date = date(2026, 10, 3)) -> list[Any]:
    return list(client.run_report(PROPERTY, start, end, DIMS, METRICS))


def _bodies() -> list[dict[str, Any]]:
    return [json.loads(c.request.body or "") for c in responses.calls]


@responses.activate
def test_a_row_count_that_grows_between_pages_is_followed_to_the_end() -> None:
    rows = [_row(f"c{i}") for i in range(5)]
    responses.post(URL, json={"rows": rows[0:2], "rowCount": 3})
    responses.post(URL, json={"rows": rows[2:4], "rowCount": 5})  # GA4 processed more data meanwhile
    responses.post(URL, json={"rows": rows[4:5], "rowCount": 5})
    assert _pull(_client(limit=2)) == rows
    assert [b["offset"] for b in _bodies()] == [0, 2, 4]


@responses.activate
def test_a_row_count_that_shrinks_between_pages_ends_paging_without_an_extra_request() -> None:
    rows = [_row(f"c{i}") for i in range(3)]
    responses.post(URL, json={"rows": rows[0:2], "rowCount": 6})
    responses.post(URL, json={"rows": rows[2:3], "rowCount": 3})
    assert _pull(_client(limit=2)) == rows
    assert len(responses.calls) == 2


class _Response:
    status_code = 200
    text = ""

    def __init__(self, payload: dict[str, Any]) -> None:
        self.payload = payload

    def raise_for_status(self) -> None:
        return None

    def json(self) -> dict[str, Any]:
        return self.payload


class _Session:
    """Serves one page of the API maximum, then the one row past it."""

    def __init__(self) -> None:
        self.offsets: list[int] = []
        self.full = [_row("c")] * MAX_LIMIT

    def post(self, url: str, json: dict[str, Any], **_: Any) -> _Response:
        self.offsets.append(json["offset"])
        assert json["limit"] == MAX_LIMIT
        rows = self.full if json["offset"] == 0 else [_row("last")]
        return _Response({"rows": rows, "rowCount": MAX_LIMIT + 1})


def test_a_report_one_row_past_the_api_maximum_takes_exactly_two_requests() -> None:
    session = _Session()
    client = GA4Client(lambda: "tok", session=session)  # type: ignore[arg-type]
    rows: Iterator[Any] = client.run_report(PROPERTY, date(2026, 1, 1), date(2026, 12, 31), DIMS, METRICS)
    assert sum(1 for _ in rows) == MAX_LIMIT + 1
    assert session.offsets == [0, MAX_LIMIT]


@responses.activate
def test_a_success_status_with_a_body_that_is_not_json_raises_rather_than_reads_empty() -> None:
    responses.post(URL, body="<html>proxy login</html>", status=200, content_type="text/html")
    with pytest.raises(ValueError):
        _pull(_client())


@responses.activate
def test_a_server_error_that_outlasts_the_retries_raises_and_yields_nothing_twice() -> None:
    responses.post(URL, json={"rows": [_row("a"), _row("b")], "rowCount": 3})
    responses.post(URL, json={"error": {"code": 500}}, status=500)
    seen: list[Any] = []
    with pytest.raises(requests.HTTPError):
        for row in _client(limit=2).run_report(PROPERTY, date(2026, 10, 1), date(2026, 10, 1), DIMS, METRICS):
            seen.append(row)
    assert len(seen) == 2  # the first page once; the failed page added nothing


@responses.activate
@pytest.mark.parametrize(
    ("start", "end"),
    [(date(2028, 2, 29), date(2028, 2, 29)), (date(2028, 2, 28), date(2028, 3, 1))],
)
def test_leap_day_ranges_are_sent_as_iso_dates(start: date, end: date) -> None:
    responses.post(URL, json={"rowCount": 0})
    _pull(_client(), start, end)
    assert _bodies()[0]["dateRanges"] == [{"startDate": start.isoformat(), "endDate": end.isoformat()}]


@responses.activate
def test_the_remaining_daily_quota_is_logged_per_property(caplog: pytest.LogCaptureFixture) -> None:
    responses.post(
        URL,
        json={"rows": [_row("a")], "rowCount": 1, "propertyQuota": {"tokensPerDay": {"remaining": 4321}}},
    )
    with caplog.at_level(logging.DEBUG, logger="omw.sources.ga4.client"):
        _pull(_client())
    assert any(PROPERTY in r.getMessage() and "4321" in r.getMessage() for r in caplog.records)


# --- the command line ----------------------------------------------------------------------------------


def _capture(monkeypatch: pytest.MonkeyPatch) -> dict[str, Any]:
    seen: dict[str, Any] = {}
    monkeypatch.setattr(ga4_pipeline, "build_pipeline", lambda: None)
    monkeypatch.setattr(ga4_pipeline, "run_daily", lambda _p, **kwargs: seen.update(kwargs) or {})
    return seen


def test_daily_re_pulls_the_default_days_and_keeps_the_empty_window_guard(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    seen = _capture(monkeypatch)
    assert ga4_pipeline.main(["daily"]) == 0
    assert seen == {"days": RE_PULL_DAYS}  # no window, mode or fail_on_empty override: the guard holds


def test_daily_days_sets_the_backfill_length(monkeypatch: pytest.MonkeyPatch) -> None:
    seen = _capture(monkeypatch)
    assert ga4_pipeline.main(["daily", "--days", "400"]) == 0
    assert seen == {"days": 400}


@pytest.mark.parametrize("argv", [["weekly"], [], ["daily", "--days", "seven"]])
def test_an_unknown_mode_or_a_bad_days_value_exits_with_a_usage_error(
    argv: list[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    seen = _capture(monkeypatch)
    with pytest.raises(SystemExit) as raised:
        ga4_pipeline.main(argv)
    assert raised.value.code == 2 and seen == {}
