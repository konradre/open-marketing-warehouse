"""Stripe windows, round 2: leap day, month and year edges, DST on the host, the edge of the 90-day
re-fetch window, and the hourly events window reaching back past the previous hourly run in every
``[intraday] timezone``."""

from __future__ import annotations

import os
import time
from collections.abc import Iterator
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Any

import dlt
import pytest

from omw.pipelines.stripe import run_daily
from omw.sources.stripe import INVOICE_WINDOW_DAYS, stripe
from omw.sources.stripe.events import EVENT_TYPES
from omw.sources.windows import intraday_today
from tests.unit.stripe.conftest import FakeStripeClient

EVENT_RETENTION = timedelta(days=30)
"""Stripe keeps events for 30 days (omw.sources.stripe.events)."""


class RecordingClient(FakeStripeClient):
    def list(self, resource: str, params: dict[str, Any] | None = None) -> Iterator[dict[str, Any]]:
        self.calls.append((resource, dict(params or {})))
        yield from ()


def _pipeline(tmp_path: Path) -> dlt.Pipeline:
    return dlt.pipeline(
        pipeline_name="stripe_edge2_windows",
        destination=dlt.destinations.dummy(completed_prob=1.0),
        dataset_name="stripe",
        pipelines_dir=str(tmp_path),
    )


def _since(today: date, mode: str = "daily", **kwargs: Any) -> datetime:
    (row,) = list(
        stripe(client=RecordingClient(), today=today, mode=mode, **kwargs).resources["sync_windows"]
    )
    since: datetime = row["invoices_since"]
    return since


@pytest.mark.parametrize(
    ("today", "daily", "hourly"),
    [
        (date(2028, 2, 29), datetime(2027, 12, 1, tzinfo=UTC), datetime(2028, 2, 28, tzinfo=UTC)),
        (date(2028, 3, 1), datetime(2027, 12, 2, tzinfo=UTC), datetime(2028, 2, 29, tzinfo=UTC)),
        (date(2027, 1, 1), datetime(2026, 10, 3, tzinfo=UTC), datetime(2026, 12, 31, tzinfo=UTC)),
        (date(2026, 3, 1), datetime(2025, 12, 1, tzinfo=UTC), datetime(2026, 2, 28, tzinfo=UTC)),
    ],
    ids=["leap-day", "day-after-leap-day", "new-year", "first-of-march"],
)
def test_windows_count_calendar_days_across_leap_day_month_and_year_edges(
    today: date, daily: datetime, hourly: datetime
) -> None:
    assert _since(today) == daily == datetime.combine(today, datetime.min.time(), UTC) - timedelta(days=90)
    assert _since(today, mode="today") == hourly


@pytest.fixture(params=["America/New_York", "Europe/London", "Australia/Lord_Howe"])
def host_zone(request: pytest.FixtureRequest) -> Iterator[str]:
    before = os.environ.get("TZ")
    os.environ["TZ"] = str(request.param)
    time.tzset()
    try:
        yield str(request.param)
    finally:
        if before is None:
            os.environ.pop("TZ", None)
        else:
            os.environ["TZ"] = before
        time.tzset()


@pytest.mark.parametrize(
    "today",
    [date(2026, 3, 8), date(2026, 3, 29), date(2026, 10, 4), date(2026, 10, 25), date(2026, 11, 1)],
    ids=["us-spring", "eu-spring", "lord-howe-spring", "eu-autumn", "us-autumn"],
)
def test_the_window_sent_to_stripe_is_a_utc_midnight_on_a_dst_change_day_in_the_host_zone(
    host_zone: str, today: date, tmp_path: Path
) -> None:
    """The epoch second sent as ``created[gte]`` is a UTC midnight whatever the host's zone and its DST
    shift (Lord Howe shifts by 30 minutes): the hourly events window and a later daily run's invoice
    window."""
    client = RecordingClient()
    pipeline = _pipeline(tmp_path)
    run_daily(pipeline, today=today, client=client, marts_sql=None)  # the first run lists every invoice
    run_daily(pipeline, today=today, client=client, marts_sql=None)
    run_daily(pipeline, today=today, client=client, marts_sql=None, mode="today")
    daily = [p for r, p in client.calls if r == "invoices"][-1]["created[gte]"]
    hourly = [p["created[gte]"] for r, p in client.calls if r == "events"]
    for sent, days in [(daily, INVOICE_WINDOW_DAYS)] + [(h, 1) for h in hourly]:
        expected = datetime.combine(today - timedelta(days=days), datetime.min.time(), UTC)
        assert type(sent) is int and sent == int(expected.timestamp()), (host_zone, sent, expected)
        assert sent % 86400 == 0
    assert len(hourly) == len(EVENT_TYPES)


def test_a_custom_window_is_honoured_and_the_hourly_run_ignores_it() -> None:
    today = date(2026, 10, 5)
    assert _since(today, invoice_window_days=1) == datetime(2026, 10, 4, tzinfo=UTC)
    assert _since(today, invoice_window_days=365) == datetime(2025, 10, 5, tzinfo=UTC)
    assert _since(today, mode="today", invoice_window_days=365) == datetime(2026, 10, 4, tzinfo=UTC)


def test_the_invoice_window_edge_is_inclusive_to_the_second(tmp_path: Path) -> None:
    """``created[gte]`` is inclusive: an invoice created at the window's first second is re-fetched, one a
    second older is not. The fake applies Stripe's filter to the parameter the source sends."""
    today = date(2026, 10, 5)
    edge = int(datetime(2026, 7, 7, tzinfo=UTC).timestamp())
    inside = {"id": "in_T_EDGE_IN", "object": "invoice", "status": "open", "created": edge}
    outside = {"id": "in_T_EDGE_OUT", "object": "invoice", "status": "open", "created": edge - 1}

    class EdgeClient(FakeStripeClient):
        def list(self, resource: str, params: dict[str, Any] | None = None) -> Iterator[dict[str, Any]]:
            if resource != "invoices":
                yield from super().list(resource, params)
                return
            self.calls.append((resource, dict(params or {})))
            since = (params or {}).get("created[gte]")
            yield from (o for o in (inside, outside) if since is None or o["created"] >= since)

    client = EdgeClient()
    pipeline = _pipeline(tmp_path)
    assert run_daily(pipeline, today=today, client=client, marts_sql=None)["invoices"] == 2  # full history
    assert run_daily(pipeline, today=today, client=client, marts_sql=None)["invoices"] == 1  # the window
    assert [p for r, p in client.calls if r == "invoices"][-1] == {"created[gte]": edge}


def _hourly_since(now: datetime) -> datetime:
    return _since(intraday_today(now), mode="today")


@pytest.mark.parametrize(
    "zone",
    ["UTC", "Pacific/Kiritimati", "Pacific/Pago_Pago", "Etc/GMT+12", "Asia/Kathmandu", "America/St_Johns"],
)
def test_every_hourly_window_reaches_back_past_the_previous_hourly_run(
    monkeypatch: pytest.MonkeyPatch, zone: str
) -> None:
    """The hourly run reads what changed from the events since its ``invoices_since``; an invoice older than
    the 90-day window is only ever caught that way. Each run must reach back at least to the run an hour
    before, in any ``[intraday] timezone`` (UTC+14 to UTC-12, half and quarter hours), or a change made
    between two runs is never merged. And it must stay inside the 30 days Stripe keeps events."""
    monkeypatch.setenv("INTRADAY__TIMEZONE", zone)
    start = datetime(2026, 11, 29, 0, 35, tzinfo=UTC)
    for hour in range(48):
        now = start + timedelta(hours=hour)
        since = _hourly_since(now)
        assert since <= now - timedelta(hours=1), (zone, now, since)
        assert since >= now - EVENT_RETENTION, (zone, now, since)


def test_an_hourly_run_asks_for_each_event_type_with_the_same_window() -> None:
    client = RecordingClient()
    source = stripe(client=client, today=date(2028, 3, 1), mode="today")
    for table in ("customers", "subscriptions", "invoices"):
        list(source.resources[table])
    expected = int(datetime(2028, 2, 29, tzinfo=UTC).timestamp())
    assert [(r, p) for r, p in client.calls] == [
        ("events", {"type": kind, "created[gte]": expected}) for kind in EVENT_TYPES
    ]
