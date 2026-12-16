"""The hourly Stripe run reads what changed from Stripe's events, not from the object lists.

An invoice created last month and paid this morning is today's revenue, but no ``created`` filter on the
invoice list finds it. Every change to a customer, subscription or invoice writes an event that carries the
object as it was after the change, so the events since yesterday name every object that changed, whenever
it was created. Stripe keeps events for 30 days, and the restricted key needs read access to them.

An event carries its object in the account's default API version as it was when the event was created, not
in the version the client pins. The shapers read both shapes of the fields that moved (an invoice's
subscription, a subscription's period), so an object from an event merges like a listed one.
"""

from __future__ import annotations

from collections.abc import Iterable
from typing import Any

EVENT_TYPES = ("customer.*", "customer.subscription.*", "invoice.*")
"""Listed one wildcard at a time (Stripe's ``type`` filter), so a busy account's other events are never paged
through. An object two of them name is kept once, at its newest state."""

KINDS = {"customer": "customers", "subscription": "subscriptions", "invoice": "invoices"}
"""Stripe's ``object`` value -> the table the object merges into."""

STATE_CHANGES = frozenset({"customer.subscription.deleted"})
"""``.deleted`` events that are a change of state, not a removal: Stripe sends
``customer.subscription.deleted`` when a subscription ends, and its object is the subscription with
``status: canceled``, still listed with ``status=all``. It is merged like an update, so an older ``active``
state never wins over the cancellation."""


def latest_changes(events: Iterable[dict[str, Any]]) -> dict[str, dict[str, dict[str, Any]]]:
    """table -> object id -> the object as the newest event left it. An object whose newest event is a
    deletion (a deleted customer or draft invoice) is left out, never merged at an older live state; the
    merge removes no row. A subscription's cancellation is not a deletion (see ``STATE_CHANGES``).

    ``created`` has one-second resolution, so on a tie the terminal event wins (a deletion, a cancellation),
    whatever order the events are listed in: a canceled subscription never becomes active again."""
    found: dict[str, dict[str, tuple[tuple[int, bool], bool, dict[str, Any]]]] = {
        t: {} for t in KINDS.values()
    }
    for event in events:
        kind = str(event.get("type", ""))
        removed = kind.endswith(".deleted") and kind not in STATE_CHANGES
        obj = (event.get("data") or {}).get("object") or {}
        table = KINDS.get(str(obj.get("object", "")))
        if table is None or not obj.get("id"):
            continue
        rank = (int(event.get("created") or 0), kind.endswith(".deleted"))
        seen = found[table].get(obj["id"])
        if seen is None or rank > seen[0]:
            found[table][obj["id"]] = (rank, removed, obj)
    return {
        table: {key: obj for key, (_, removed, obj) in objects.items() if not removed}
        for table, objects in found.items()
    }
