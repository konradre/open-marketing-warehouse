"""Stripe's hourly run: what changed since yesterday comes from the events, at each object's newest state."""

from __future__ import annotations

from collections.abc import Iterator
from datetime import UTC, date, datetime
from typing import Any

from omw.sources.stripe import stripe
from omw.sources.stripe.events import EVENT_TYPES, latest_changes
from tests.unit.stripe.conftest import FakeStripeClient

TODAY = date(2026, 11, 28)
SINCE = int(datetime(2026, 11, 27, tzinfo=UTC).timestamp())


def _event(kind: str, created: int, obj: dict[str, Any]) -> dict[str, Any]:
    return {"id": f"evt_{created}", "type": kind, "created": created, "data": {"object": obj}}


OLD_INVOICE = {"id": "in_T1", "object": "invoice", "status": "open", "created": SINCE - 30 * 86400}
PAID_INVOICE = {**OLD_INVOICE, "status": "paid"}
CUSTOMER = {"id": "cus_T1", "object": "customer", "created": SINCE - 400 * 86400, "metadata": {}}
SUBSCRIPTION = {"id": "sub_T1", "object": "subscription", "status": "active", "created": SINCE + 60}

EVENTS = {
    "invoice.*": [  # newest first, as Stripe lists them
        _event("invoice.paid", SINCE + 7200, PAID_INVOICE),
        _event("invoice.finalized", SINCE + 3600, OLD_INVOICE),
    ],
    "customer.*": [
        _event("customer.updated", SINCE + 600, CUSTOMER),
        _event("customer.subscription.created", SINCE + 60, SUBSCRIPTION),
        _event("customer.deleted", SINCE + 30, {"id": "cus_T2", "object": "customer"}),
    ],
    "customer.subscription.*": [_event("customer.subscription.created", SINCE + 60, SUBSCRIPTION)],
}


class EventsClient(FakeStripeClient):
    def list(self, resource: str, params: dict[str, Any] | None = None) -> Iterator[dict[str, Any]]:
        if resource != "events":
            yield from super().list(resource, params)
            return
        self.calls.append((resource, dict(params or {})))
        yield from EVENTS[(params or {})["type"]]


def test_the_newest_event_wins_and_deletions_are_left_to_the_daily_run() -> None:
    changed = latest_changes(event for kind in EVENT_TYPES for event in EVENTS[kind])
    assert changed["invoices"] == {"in_T1": PAID_INVOICE}  # paid today, created a month ago
    assert changed["customers"] == {"cus_T1": CUSTOMER}
    assert changed["subscriptions"] == {"sub_T1": SUBSCRIPTION}  # named by two listings, kept once


def test_the_hourly_run_merges_what_the_events_name_and_nothing_else() -> None:
    client = EventsClient()
    source = stripe(client=client, today=TODAY, mode="today")
    invoices = list(source.resources["invoices"])
    customers = list(source.resources["customers"])
    subscriptions = list(source.resources["subscriptions"])
    assert [(row["id"], row["status"]) for row in invoices] == [("in_T1", "paid")]
    assert [row["id"] for row in customers] == ["cus_T1"]
    assert [row["id"] for row in subscriptions] == ["sub_T1"]
    events = [params for resource, params in client.calls if resource == "events"]
    assert [params["type"] for params in events] == list(EVENT_TYPES)  # one pass, filtered by type
    assert all(params["created[gte]"] == SINCE for params in events)  # since yesterday's start
    assert {resource for resource, _ in client.calls} == {"events"}  # no full listing
    assert [row["mode"] for row in source.resources["sync_windows"]] == ["today"]
