"""Stripe source edge cases: windows in UTC, merge keys on every mutable table, the invoice history flag
across failed and hourly runs, incremental boundaries, auth errors, and the events' newest-state rule."""

from __future__ import annotations

from collections.abc import Iterator
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any

import dlt
import pytest
from dlt.pipeline.exceptions import PipelineStepFailed

from omw.pipelines.stripe import run_daily
from omw.sources.stripe import StripeAccessError, stripe
from omw.sources.stripe.events import EVENT_TYPES, latest_changes
from tests.unit.stripe.conftest import FakeStripeClient, fixture_data

TODAY = date(2026, 10, 5)
DAY = 86400


def _pipeline(tmp_path: Path, name: str = "stripe_edge") -> dlt.Pipeline:
    return dlt.pipeline(
        pipeline_name=name,
        destination=dlt.destinations.dummy(completed_prob=1.0),
        dataset_name="stripe",
        pipelines_dir=str(tmp_path),
    )


def _causes(error: BaseException) -> Iterator[BaseException]:
    seen: BaseException | None = error
    while seen is not None:
        yield seen
        seen = seen.__cause__ or seen.__context__


def _event(kind: str, created: int, obj: dict[str, Any]) -> dict[str, Any]:
    return {"id": f"evt_{kind}_{created}", "type": kind, "created": created, "data": {"object": obj}}


class FailingInvoicesClient(FakeStripeClient):
    """Lists two invoices, then loses the connection, while ``fail`` is set."""

    def __init__(self) -> None:
        super().__init__()
        self.fail = True

    def list(self, resource: str, params: dict[str, Any] | None = None) -> Iterator[dict[str, Any]]:
        if resource != "invoices" or not self.fail:
            yield from super().list(resource, params)
            return
        self.calls.append((resource, dict(params or {})))
        yield from fixture_data("invoices")[:2]
        raise ConnectionError("synthetic: connection lost on page 2")


class EmptyClient(FakeStripeClient):
    def list(self, resource: str, params: dict[str, Any] | None = None) -> Iterator[dict[str, Any]]:
        self.calls.append((resource, dict(params or {})))
        yield from ()


class UnauthorizedClient(FakeStripeClient):
    def list(self, resource: str, params: dict[str, Any] | None = None) -> Iterator[dict[str, Any]]:
        self.calls.append((resource, dict(params or {})))
        raise StripeAccessError("Stripe refused the API key (HTTP 401): synthetic")
        yield  # pragma: no cover - makes this a generator like the real client


class EventsOnlyClient(FakeStripeClient):
    def __init__(self, events: dict[str, list[dict[str, Any]]]) -> None:
        super().__init__()
        self.events = events

    def list(self, resource: str, params: dict[str, Any] | None = None) -> Iterator[dict[str, Any]]:
        if resource != "events":
            yield from super().list(resource, params)
            return
        self.calls.append((resource, dict(params or {})))
        yield from self.events.get((params or {})["type"], [])


def test_the_daily_window_starts_at_utc_midnight_ninety_days_back(fake_client: FakeStripeClient) -> None:
    source = stripe(client=fake_client, today=TODAY)
    (row,) = list(source.resources["sync_windows"])
    assert row["mode"] == "daily"
    assert row["invoices_since"] == datetime(2026, 7, 7, tzinfo=UTC)
    assert row["loaded_at"].utcoffset() is not None and row["loaded_at"].utcoffset().total_seconds() == 0


def test_the_hourly_window_starts_at_yesterdays_utc_midnight(fake_client: FakeStripeClient) -> None:
    source = stripe(client=fake_client, today=TODAY, mode="today")
    (row,) = list(source.resources["sync_windows"])
    assert row["mode"] == "today" and row["invoices_since"] == datetime(2026, 10, 4, tzinfo=UTC)


@pytest.mark.parametrize("table", ["customers", "subscriptions", "invoices"])
def test_every_mutable_table_merges_on_id_so_a_changed_object_replaces_its_row(
    fake_client: FakeStripeClient, table: str
) -> None:
    schema: dict[str, Any] = dict(
        stripe(client=fake_client, today=TODAY).resources[table].compute_table_schema()
    )
    assert schema["write_disposition"] == "merge"
    assert [c for c, h in schema["columns"].items() if h.get("primary_key")] == ["id"]
    assert schema["x-clickhouse-sort"] == ["id"]
    assert all(h.get("nullable") is False for h in schema["columns"].values())


def test_a_restated_invoice_comes_back_under_the_same_id_with_its_new_state(
    tmp_path: Path, fake_client: FakeStripeClient
) -> None:
    """The open invoice is paid between two daily runs: the window re-fetch yields it again, once, at its
    new state, so the merge replaces the row instead of adding a second one."""
    pipeline = _pipeline(tmp_path)
    run_daily(pipeline, today=TODAY, client=fake_client, marts_sql=None)
    fake_client.overrides["invoices"] = "invoices_updated"
    counts = run_daily(pipeline, today=TODAY, client=fake_client, marts_sql=None)
    window_call = [p for r, p in fake_client.calls if r == "invoices"][-1]
    assert window_call["created[gte]"] == int(datetime(2026, 7, 7, tzinfo=UTC).timestamp())
    assert counts["invoices"] == 4  # one row per invoice in the window, not the first run's plus these
    rows = list(stripe(client=fake_client, today=TODAY).resources["invoices"])
    ids = [row["id"] for row in rows]
    assert len(ids) == len(set(ids)) == 4
    restated = next(row for row in rows if row["id"] == "in_T50000000000004")
    assert restated["status"] == "paid" and restated["amount_paid"] == 4900


def test_a_rerun_with_nothing_new_appends_no_balance_transaction(
    tmp_path: Path, fake_client: FakeStripeClient
) -> None:
    pipeline = _pipeline(tmp_path)
    first = run_daily(pipeline, today=TODAY, client=fake_client, marts_sql=None)
    assert first["balance_transactions"] == 3
    again = run_daily(pipeline, today=TODAY, client=fake_client, marts_sql=None)
    assert again.get("balance_transactions", 0) == 0  # immutable rows are never appended twice


def test_a_new_balance_transaction_in_the_same_second_as_the_cursor_is_kept(
    tmp_path: Path, fake_client: FakeStripeClient
) -> None:
    """The cursor is ``created[gte]`` the newest second seen; a different transaction created in that same
    second is new and must load, while the one already seen is deduplicated on ``id``."""
    pipeline = _pipeline(tmp_path)
    run_daily(pipeline, today=TODAY, client=fake_client, marts_sql=None)
    newest = fixture_data("balance_transactions")[0]
    twin = {**newest, "id": "txn_T5000000000000X"}

    class SameSecondClient(FakeStripeClient):
        def list(self, resource: str, params: dict[str, Any] | None = None) -> Iterator[dict[str, Any]]:
            if resource != "balance_transactions":
                yield from super().list(resource, params)
                return
            self.calls.append((resource, dict(params or {})))
            yield from [twin, newest]

    counts = run_daily(pipeline, today=TODAY, client=SameSecondClient(), marts_sql=None)
    assert counts.get("balance_transactions", 0) == 1


def test_a_failed_first_invoice_pull_is_retried_in_full_on_the_next_run(tmp_path: Path) -> None:
    """The history flag is set only after every invoice was listed: an interrupted first pull must not leave
    the next run reading only the 90-day window, or the older invoices are never loaded."""
    client = FailingInvoicesClient()
    pipeline = _pipeline(tmp_path)
    with pytest.raises(PipelineStepFailed) as raised:
        run_daily(pipeline, today=TODAY, client=client, marts_sql=None)
    assert any(isinstance(e, ConnectionError) for e in _causes(raised.value))
    client.fail = False
    counts = run_daily(pipeline, today=TODAY, client=client, marts_sql=None)
    second = [p for r, p in client.calls if r == "invoices"][-1]
    assert "created[gte]" not in second and counts["invoices"] == 4


def test_an_hourly_run_never_marks_the_invoice_history_loaded(tmp_path: Path) -> None:
    client = EventsOnlyClient({})
    pipeline = _pipeline(tmp_path)
    run_daily(pipeline, today=TODAY, client=client, marts_sql=None, mode="today")
    assert not any(r == "invoices" for r, _ in client.calls)  # the hourly run never lists invoices
    run_daily(pipeline, today=TODAY, client=client, marts_sql=None)
    first_daily = next(p for r, p in client.calls if r == "invoices")
    assert "created[gte]" not in first_daily  # still the first full pull


def test_an_hourly_run_with_no_events_loads_no_objects_but_still_logs_its_window() -> None:
    client = EventsOnlyClient({})
    source = stripe(client=client, today=TODAY, mode="today")
    for table in ("customers", "subscriptions", "invoices"):
        assert list(source.resources[table]) == []
    events = [p for r, p in client.calls if r == "events"]
    assert len(events) == len(EVENT_TYPES)  # one pass serves all three tables, even when it finds nothing
    assert [row["mode"] for row in source.resources["sync_windows"]] == ["today"]  # quiet hour, still a sync


def test_empty_listings_load_no_rows_and_do_not_fail(tmp_path: Path) -> None:
    client = EmptyClient()
    counts = run_daily(_pipeline(tmp_path), today=TODAY, client=client, marts_sql=None)
    assert all(
        counts.get(t, 0) == 0 for t in ("customers", "subscriptions", "invoices", "balance_transactions")
    )


@pytest.mark.parametrize("mode", ["daily", "today"])
def test_an_auth_error_fails_the_run_instead_of_loading_an_empty_sync(tmp_path: Path, mode: str) -> None:
    client = UnauthorizedClient()
    pipeline = _pipeline(tmp_path, name=f"stripe_edge_{mode}")
    with pytest.raises(PipelineStepFailed) as raised:
        run_daily(pipeline, today=TODAY, client=client, marts_sql=None, mode=mode)
    assert any(isinstance(e, StripeAccessError) for e in _causes(raised.value))
    assert not pipeline.has_pending_data  # nothing, not even the sync log row, is left to load


def test_events_of_other_objects_and_without_an_object_are_ignored() -> None:
    since = int(datetime(2026, 11, 27, tzinfo=UTC).timestamp())
    events = [
        _event("customer.source.created", since + 10, {"id": "card_T1", "object": "card"}),
        _event("customer.discount.created", since + 11, {"id": "di_T1", "object": "discount"}),
        _event("customer.tax_id.created", since + 12, {"id": "txi_T1", "object": "tax_id"}),
        {"id": "evt_nodata", "type": "invoice.paid", "created": since + 13, "data": None},
        _event("invoice.paid", since + 14, {"object": "invoice"}),  # no id
        _event("invoice.paid", since + 15, {"id": "in_T1", "object": "invoice", "status": "paid"}),
    ]
    changed = latest_changes(events)
    assert changed == {
        "customers": {},
        "subscriptions": {},
        "invoices": {"in_T1": {"id": "in_T1", "object": "invoice", "status": "paid"}},
    }


def test_the_newest_event_wins_in_any_listing_order() -> None:
    since = int(datetime(2026, 11, 27, tzinfo=UTC).timestamp())
    older = {"id": "in_T2", "object": "invoice", "status": "open"}
    newer = {"id": "in_T2", "object": "invoice", "status": "paid"}
    for events in (
        [_event("invoice.finalized", since + 10, older), _event("invoice.paid", since + 20, newer)],
        [_event("invoice.paid", since + 20, newer), _event("invoice.finalized", since + 10, older)],
    ):
        assert latest_changes(events)["invoices"] == {"in_T2": newer}


@pytest.mark.xfail(
    strict=True,
    reason="BUG: latest_changes drops customer.subscription.deleted (a cancellation), so an older event's "
    "stale 'active' state wins over the newest one",
)
def test_a_subscription_cancelled_after_an_update_is_not_merged_at_its_older_state() -> None:
    """Stripe sends ``customer.subscription.deleted`` when a subscription ends; its object is the subscription
    with ``status: canceled`` and it stays listed (``status=all``). ``latest_changes`` promises each object
    "as the newest event left it": when the newest event is the cancellation, the hourly run must not merge
    the subscription as it was before (still ``active``) over what Stripe now holds."""
    since = int(datetime(2026, 11, 27, tzinfo=UTC).timestamp())
    active = {"id": "sub_T9", "object": "subscription", "status": "active", "cancel_at_period_end": False}
    canceled = {**active, "status": "canceled", "canceled_at": since + 7200}
    events = [  # newest first, as Stripe lists them
        _event("customer.subscription.deleted", since + 7200, canceled),
        _event("customer.subscription.updated", since + 3600, active),
    ]
    changed = latest_changes(events)["subscriptions"]
    assert "sub_T9" not in changed or changed["sub_T9"]["status"] == "canceled"
