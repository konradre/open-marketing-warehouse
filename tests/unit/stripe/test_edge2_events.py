"""Stripe events, round 2: the round-1 cancellation fix under ties and overlapping listings, deletions of
objects the window also saw alive, odd ``created`` values, and an event object in an older API shape merging
like the listed one."""

from __future__ import annotations

from collections.abc import Iterator
from datetime import UTC, date, datetime
from typing import Any

import pytest

from omw.sources.stripe import stripe
from omw.sources.stripe.events import EVENT_TYPES, latest_changes
from omw.sources.stripe.objects import shape_invoice, shape_subscription
from tests.unit.stripe.conftest import FakeStripeClient

TODAY = date(2026, 11, 28)
SINCE = int(datetime(2026, 11, 27, tzinfo=UTC).timestamp())
PERIOD_START = SINCE - 10 * 86400
PERIOD_END = SINCE + 20 * 86400


def _event(kind: str, created: Any, obj: dict[str, Any]) -> dict[str, Any]:
    return {"id": f"evt_{kind}_{created}", "type": kind, "created": created, "data": {"object": obj}}


ACTIVE = {
    "id": "sub_T20",
    "object": "subscription",
    "status": "active",
    "customer": "cus_T20",
    "created": SINCE - 40 * 86400,
    "canceled_at": None,
    "items": {
        "data": [
            {
                "current_period_start": PERIOD_START,
                "current_period_end": PERIOD_END,
                "quantity": 2,
                "price": {"id": "price_T20", "product": "prod_T20", "unit_amount": 1500, "currency": "eur"},
            }
        ]
    },
}
ITEM: dict[str, Any] = ACTIVE["items"]["data"][0]  # type: ignore[index]
CANCELED = {**ACTIVE, "status": "canceled", "canceled_at": SINCE + 7200}


class EventsClient(FakeStripeClient):
    """Answers each ``type`` listing from ``events``; ``broken`` fails that listing after its first event."""

    def __init__(self, events: dict[str, list[dict[str, Any]]], broken: str | None = None) -> None:
        super().__init__()
        self.events = events
        self.broken = broken

    def list(self, resource: str, params: dict[str, Any] | None = None) -> Iterator[dict[str, Any]]:
        if resource != "events":
            yield from super().list(resource, params)
            return
        self.calls.append((resource, dict(params or {})))
        kind = (params or {})["type"]
        listed = self.events.get(kind, [])
        if kind == self.broken:
            yield from listed[:1]
            raise ConnectionError("synthetic: events listing dropped")
        yield from listed


@pytest.mark.parametrize(
    "newest_first",
    [
        pytest.param(True, id="deleted-listed-first"),
        pytest.param(
            False,
            id="updated-listed-first",
            marks=pytest.mark.xfail(
                strict=True,
                reason=(
                    "BUG: latest_changes keeps the first event seen on a tie of `created`, so an update "
                    "listed before a cancellation of the same second merges the subscription as active, "
                    "although canceled is terminal in Stripe"
                ),
            ),
        ),
    ],
)
def test_a_cancellation_and_an_update_in_the_same_second_leave_the_subscription_canceled(
    newest_first: bool,
) -> None:
    """Stripe's ``created`` has one-second resolution, so the cancellation and the last update of an
    immediately cancelled subscription can share it; their order in the listing is not a promise. A canceled
    subscription cannot become active again, so no listing order may merge it as active."""
    second = SINCE + 7200
    deleted = _event("customer.subscription.deleted", second, CANCELED)
    updated = _event("customer.subscription.updated", second, ACTIVE)
    events = [deleted, updated] if newest_first else [updated, deleted]
    assert latest_changes(events)["subscriptions"]["sub_T20"]["status"] == "canceled"


def test_the_cancellation_wins_when_only_the_second_listing_carries_it() -> None:
    """``customer.*`` and ``customer.subscription.*`` overlap; the hourly run chains them in that order. A
    cancellation that only the later listing returns (it landed between the two requests) still wins."""
    events = {
        "customer.*": [_event("customer.subscription.updated", SINCE + 3600, ACTIVE)],
        "customer.subscription.*": [
            _event("customer.subscription.deleted", SINCE + 7200, CANCELED),
            _event("customer.subscription.updated", SINCE + 3600, ACTIVE),
        ],
    }
    changed = latest_changes(event for kind in EVENT_TYPES for event in events.get(kind, []))
    assert changed["subscriptions"]["sub_T20"]["status"] == "canceled"


def test_a_cancellation_flows_through_the_hourly_source_as_a_canceled_row() -> None:
    """The round-1 fix end to end: the deleted event's object is shaped like a listed subscription, with its
    cancellation time and the billing period read from its item (basil shape)."""
    client = EventsClient(
        {
            "customer.subscription.*": [
                _event("customer.subscription.deleted", SINCE + 7200, CANCELED),
                _event("customer.subscription.updated", SINCE + 3600, ACTIVE),
            ]
        }
    )
    (row,) = list(stripe(client=client, today=TODAY, mode="today").resources["subscriptions"])
    assert row["id"] == "sub_T20" and row["status"] == "canceled"
    assert row["canceled_at"] == datetime.fromtimestamp(SINCE + 7200, tz=UTC)
    assert row["current_period_start"] == datetime.fromtimestamp(PERIOD_START, tz=UTC)
    assert row["current_period_end"] == datetime.fromtimestamp(PERIOD_END, tz=UTC)
    assert (row["customer_id"], row["price_id"], row["quantity"], row["unit_amount"]) == (
        "cus_T20",
        "price_T20",
        2,
        1500,
    )


def test_a_cancellation_alone_is_merged_and_other_deletions_alone_are_not() -> None:
    """The fix widened the deletion rule for subscriptions only: a customer or invoice deletion with no other
    event in the window still loads nothing."""
    events = [
        _event("customer.subscription.deleted", SINCE + 100, CANCELED),
        _event("customer.deleted", SINCE + 200, {"id": "cus_T21", "object": "customer", "deleted": True}),
        _event("invoice.deleted", SINCE + 300, {"id": "in_T21", "object": "invoice", "status": "draft"}),
    ]
    changed = latest_changes(events)
    assert changed == {"customers": {}, "subscriptions": {"sub_T20": CANCELED}, "invoices": {}}


@pytest.mark.xfail(
    strict=True,
    reason=(
        "BUG: latest_changes skips customer.deleted and invoice.deleted but keeps the object's older event, "
        "so an object created and deleted inside the hourly window is merged at its live state; the daily "
        "run never lists it again and the merge never removes a row, so the warehouse keeps an object Stripe "
        "no longer has"
    ),
)
@pytest.mark.parametrize(
    ("created_kind", "deleted_kind", "table", "obj"),
    [
        ("customer.created", "customer.deleted", "customers", {"id": "cus_T22", "object": "customer"}),
        (
            "invoice.created",
            "invoice.deleted",
            "invoices",
            {"id": "in_T22", "object": "invoice", "status": "draft"},
        ),
    ],
)
def test_an_object_deleted_after_an_earlier_event_is_not_merged_at_its_live_state(
    created_kind: str, deleted_kind: str, table: str, obj: dict[str, Any]
) -> None:
    """``latest_changes`` promises each object "as the newest event left it". When the newest event is the
    deletion, the object must either be left out or carry its deletion, never come back as it was before."""
    events = [  # newest first
        _event(deleted_kind, SINCE + 600, {**obj, "deleted": True}),
        _event(created_kind, SINCE + 60, obj),
    ]
    changed = latest_changes(events)[table]
    assert obj["id"] not in changed or changed[obj["id"]].get("deleted") is True


def test_event_times_as_strings_or_floats_compare_as_seconds_and_a_missing_one_loses() -> None:
    older = {"id": "in_T23", "object": "invoice", "status": "open"}
    newer = {**older, "status": "paid"}
    undated = {**older, "status": "void"}
    events = [
        _event("invoice.voided", None, undated),
        _event("invoice.finalized", str(SINCE + 10), older),
        _event("invoice.paid", float(SINCE + 20), newer),
    ]
    assert latest_changes(events)["invoices"] == {"in_T23": newer}
    assert latest_changes(list(reversed(events)))["invoices"] == {"in_T23": newer}


def test_one_object_id_reused_across_tables_stays_in_each_table() -> None:
    """Tables are keyed separately: a synthetic id clash between kinds never overwrites the other row."""
    events = [
        _event("customer.updated", SINCE + 10, {"id": "T24", "object": "customer"}),
        _event("invoice.paid", SINCE + 20, {"id": "T24", "object": "invoice", "status": "paid"}),
    ]
    changed = latest_changes(events)
    assert set(changed["customers"]) == {"T24"} and set(changed["invoices"]) == {"T24"}


def test_an_event_object_in_an_older_api_shape_shapes_like_the_listed_object() -> None:
    """The events module promises an object from an event "merges like a listed one": an invoice and a
    subscription carried in a pre-basil event shape to the same rows as the basil objects the daily run
    lists, so the two runs never flap a row between values."""
    listed_invoice = {
        "id": "in_T25",
        "customer": "cus_T25",
        "status": "paid",
        "created": SINCE - 5 * 86400,
        "currency": "usd",
        "amount_paid": 4900,
        "parent": {"type": "subscription_details", "subscription_details": {"subscription": "sub_T25"}},
        "status_transitions": {"paid_at": SINCE + 60},
    }
    event_invoice = {k: v for k, v in listed_invoice.items() if k != "parent"} | {"subscription": "sub_T25"}
    assert shape_invoice(event_invoice) == shape_invoice(listed_invoice)
    listed_sub = ACTIVE
    event_sub = {
        **ACTIVE,
        "current_period_start": PERIOD_START,
        "current_period_end": PERIOD_END,
        "items": {"data": [{k: v for k, v in ITEM.items() if "period" not in k}]},
    }
    assert shape_subscription(event_sub) == shape_subscription(listed_sub)


def test_a_failed_events_listing_merges_nothing_and_the_next_pass_lists_every_type_again() -> None:
    """The one pass over the events is cached only once it completes: a listing that drops part way must not
    leave a partial cache that later tables of the same source would read as complete."""
    events = {
        "customer.*": [_event("customer.updated", SINCE + 10, {"id": "cus_T26", "object": "customer"})],
        "customer.subscription.*": [_event("customer.subscription.updated", SINCE + 20, ACTIVE)],
        "invoice.*": [_event("invoice.paid", SINCE + 30, {"id": "in_T26", "object": "invoice"})],
    }
    client = EventsClient(events, broken="customer.subscription.*")
    source = stripe(client=client, today=TODAY, mode="today")
    with pytest.raises(Exception, match="events listing dropped"):  # dlt wraps the ConnectionError
        list(source.resources["customers"])
    client.broken = None
    assert [row["id"] for row in source.resources["invoices"]] == ["in_T26"]
    assert [row["id"] for row in source.resources["customers"]] == ["cus_T26"]
    listed = [params["type"] for resource, params in client.calls if resource == "events"]
    assert listed == ["customer.*", "customer.subscription.*", *EVENT_TYPES]
