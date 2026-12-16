"""Round-2 edge cases of the generated Stripe, Twenty and web sources: records that point at records which do
not exist yet, balance funds that are not available yet, renewals over the year end and a leap day, GA4
breakdown rows that stay plausible, Search Console's country remainder, and the round-1 fix that made the
``marts`` rows follow the *stamped* deletion (a deletion still to come at the sync leaves a record live)."""

from __future__ import annotations

from collections import defaultdict
from datetime import date, datetime
from typing import Any

import pytest

from omw.eval.generate import build_world
from omw.eval.generate.rng import Rng
from omw.eval.generate.stripe import EPOCH, Customer, _renewals, attribution
from omw.eval.world import NOW, World

# --- records that point at other records ----------------------------------------------------------------


@pytest.mark.xfail(
    strict=True,
    reason="BUG: a sign-up invoice is created an hour before its paid time, which is the moment the "
    "customer and the subscription are created, so 82 invoices exist before their customer does",
)
def test_no_invoice_is_created_before_its_customer_and_subscription(world: World) -> None:
    """Stripe drafts the first invoice when the subscription is created, not an hour earlier."""
    customers = {row["id"]: row["created"] for row in world.raw["stripe___customers"]}
    subscriptions = {row["id"]: row["created"] for row in world.raw["stripe___subscriptions"]}
    early = [
        invoice["id"]
        for invoice in world.raw["stripe___invoices"]
        if invoice["created"] < customers[invoice["customer_id"]]
        or (invoice["subscription_id"] and invoice["created"] < subscriptions[invoice["subscription_id"]])
    ]
    assert early == []


@pytest.mark.xfail(
    strict=True,
    reason="BUG: an opportunity picks any of the 50 companies and their contacts, created up to 16 "
    "August and 5 September, so deals from June on name a company or a person that does not exist yet",
)
def test_an_opportunity_names_only_a_company_and_a_person_created_before_it(world: World) -> None:
    companies = {row["id"]: row["created_at"] for row in world.raw["twenty___companies"]}
    people = {row["id"]: row["created_at"] for row in world.raw["twenty___people"]}
    early = [
        deal["id"]
        for deal in world.raw["twenty___opportunities"]
        if companies[deal["company_id"]] > deal["created_at"]
        or (deal["person_id"] and people[deal["person_id"]] > deal["created_at"])
    ]
    assert early == []


@pytest.mark.xfail(
    strict=True,
    reason="BUG: a 'deal+person' note or task falls back to the deal's contact, who can have been "
    "created after the note, so a target points at a person that does not exist yet",
)
def test_a_note_or_task_is_attached_only_to_records_that_exist_when_it_is_written(world: World) -> None:
    created = {
        row["id"]: row["created_at"]
        for table in ("twenty___companies", "twenty___people", "twenty___opportunities")
        for row in world.raw[table]
    }
    early = [
        target["id"]
        for target in world.raw["twenty___note_targets"] + world.raw["twenty___task_targets"]
        for record in (target["company_id"], target["person_id"], target["opportunity_id"])
        if record and created[record] > target["created_at"]
    ]
    assert early == []


@pytest.mark.xfail(
    strict=True,
    reason="BUG: every balance transaction is status 'available' although available_on is two days after "
    "it was created, so a charge from 30 September is available before its funds are (Stripe: pending)",
)
def test_a_balance_transaction_is_available_only_once_its_funds_are(world: World) -> None:
    early = [
        row["id"]
        for row in world.raw["stripe___balance_transactions"]
        if row["status"] == "available" and row["available_on"] > NOW
    ]
    assert early == []


# --- renewals over the year end and a leap day ----------------------------------------------------------


def _customer(created: datetime) -> Customer:
    none = attribution("")
    return Customer(0, created, "EUR", 4500, none, none, none, False, None)


def test_a_customer_from_last_december_renews_inside_the_window_on_the_28th() -> None:
    expected = [date(2026, 6, 28), date(2026, 7, 28), date(2026, 8, 28), date(2026, 9, 28)]
    assert _renewals(_customer(datetime(2025, 12, 31, 23, 0))) == expected
    assert _renewals(_customer(datetime(2024, 2, 29, 12, 0))) == expected  # a leap-day sign-up
    assert _renewals(_customer(datetime(2025, 12, 1, 0, 0)))[0] == date(2026, 6, 1)


# --- GA4 and Search Console breakdown rows --------------------------------------------------------------


@pytest.mark.parametrize("table", ["ga4_channels", "ga4_campaigns", "ga4_landing_pages"])
def test_every_ga4_breakdown_row_has_no_more_users_or_engaged_sessions_than_sessions(
    world: World, table: str
) -> None:
    """Each GA4 measure of a breakdown is split on its own; a row with more engaged sessions or new users
    than sessions is impossible in GA4."""
    for row in world.tables[table]:
        assert 0 <= row["engaged_sessions"] <= row["sessions"], (table, row["date"])
        assert 0 <= row["new_users"] <= row["sessions"], (table, row["date"])
        assert 0 <= row["total_users"] <= row["sessions"] <= row["page_views"], (table, row["date"])


def test_search_console_countries_leave_only_a_small_unknown_remainder_of_core(world: World) -> None:
    """``metrics/search_console.yaml``: countries sum to core "except for a small unknown remainder"."""
    core = {(r["search_type"], r["date"]): r for r in world.tables["search_console_core"]}
    sums: dict[Any, list[int]] = defaultdict(lambda: [0, 0])
    for row in world.tables["search_console_countries"]:
        sums[(row["search_type"], row["date"])][0] += row["clicks"]
        sums[(row["search_type"], row["date"])][1] += row["impressions"]
    assert set(sums) == set(core)
    for key, (clicks, impressions) in sums.items():
        for part, whole in ((clicks, core[key]["clicks"]), (impressions, core[key]["impressions"])):
            assert 0 <= whole - part <= whole * 0.01 + 1, key


# --- a deletion still to come at the sync (round-1 fix) -------------------------------------------------


def _drawn_but_live(world: World) -> dict[str, set[str]]:
    """Records whose deletion the generator drew but whose deletion time falls after ``NOW``."""
    rng = Rng(world.seed)
    found: dict[str, set[str]] = defaultdict(set)
    for row in world.raw["twenty___opportunities"]:
        if row["deleted_at"] == EPOCH and rng.chance(0.05, "opportunity", int(row["id"][-12:]), "deleted"):
            found["opportunity"].add(row["id"])
    for kind in ("notes", "tasks"):
        for row in world.raw[f"twenty___{kind}"]:
            if row["deleted_at"] == EPOCH and rng.chance(0.05, "activity", int(row["id"][-12:]), "deleted"):
                found["activity"].add(row["id"])
    for row in world.raw["twenty___timeline_activities"]:
        number, index = divmod(int(row["id"][-12:]), 10)
        if row["deleted_at"] == EPOCH and rng.chance(0.03, "opportunity", number, "event_deleted", index):
            found["event"].add(row["id"])
    return found


@pytest.mark.parametrize("seed", [5, 6])
def test_a_record_whose_deletion_is_still_to_come_shows_in_the_agents_view(seed: int) -> None:
    """At the sync such a record is live in ``raw``; the ``marts`` rows must follow the stamp, not the
    drawn flag, or the views (which filter ``deleted_at``) and the truth disagree."""
    world = build_world(seed)
    pending = _drawn_but_live(world)
    assert pending, seed
    shown = {
        "opportunity": {row["opportunity_id"] for row in world.tables["twenty_pipeline"]},
        "activity": {row["activity_id"] for row in world.tables["twenty_activity"]},
        "event": {row["event_id"] for row in world.tables["twenty_timeline"]},
    }
    for kind, ids in pending.items():
        assert ids <= shown[kind], kind
    live = {row["id"] for row in world.raw["twenty___opportunities"] if row["deleted_at"] == EPOCH}
    assert shown["opportunity"] == live
