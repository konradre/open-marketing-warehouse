"""Edge cases of the generated Stripe and Twenty data: minor units against the view's amounts, charges, fees
and refunds that balance, renewals that stop at a cancellation, soft-deleted records and events in the right
order, and no record stamped after the moment the seed pretends the pipelines last synced (``world.NOW``)."""

from __future__ import annotations

import calendar
from collections import Counter, defaultdict
from datetime import date, datetime, timedelta
from decimal import Decimal
from typing import Any

import pytest

from omw.eval.generate.crm import _live_at, build_twenty
from omw.eval.generate.rng import Rng
from omw.eval.generate.stripe import EPOCH, Customer, _fees, _renewals, attribution, resolve
from omw.eval.world import END, NOW, START, World


def _deleted(row: dict[str, Any]) -> bool:
    return bool(row["deleted_at"] != EPOCH)


# --- Stripe: money --------------------------------------------------------------------------------------


def test_revenue_is_the_paid_invoice_in_major_units_on_the_utc_day_it_was_paid(world: World) -> None:
    raw = {row["id"]: row for row in world.raw["stripe___invoices"]}
    for row in world.tables["stripe_revenue"]:
        invoice = raw[row["invoice_id"]]
        assert row["amount"] == Decimal(invoice["amount_paid"]) / 100 > 0
        assert row["currency"] == invoice["currency"].upper() and invoice["currency"].islower()
        assert row["date"] == invoice["paid_at"].date() and invoice["paid_at"].tzinfo is None
        assert START <= row["date"] <= END


def test_open_and_void_invoices_are_unpaid_and_carry_the_epoch_for_what_did_not_happen(world: World) -> None:
    for invoice in world.raw["stripe___invoices"]:
        assert invoice["amount_remaining"] == invoice["amount_due"] - invoice["amount_paid"]
        if invoice["status"] == "paid":
            assert invoice["paid_at"] != EPOCH and invoice["voided_at"] == EPOCH
        else:
            assert invoice["amount_paid"] == 0 and invoice["paid_at"] == EPOCH
            assert (invoice["voided_at"] != EPOCH) == (invoice["status"] == "void")
        assert invoice["created"] < (invoice["paid_at"] if invoice["status"] == "paid" else NOW)


def test_a_free_trial_invoice_is_paid_but_never_counted_as_revenue(world: World) -> None:
    free = [r for r in world.raw["stripe___invoices"] if r["status"] == "paid" and r["amount_paid"] == 0]
    revenue = {row["invoice_id"] for row in world.tables["stripe_revenue"]}
    assert free and not {row["id"] for row in free} & revenue
    assert all(row["billing_reason"] == "subscription_create" for row in free)


def test_ids_are_unique_and_every_invoice_points_at_its_own_customer_and_subscription(world: World) -> None:
    for table in (
        "stripe___invoices",
        "stripe___balance_transactions",
        "stripe___customers",
        "stripe___subscriptions",
    ):
        ids = [row["id"] for row in world.raw[table]]
        assert len(ids) == len(set(ids)), table
    customers = {row["id"]: row for row in world.raw["stripe___customers"]}
    subscriptions = {row["id"]: row for row in world.raw["stripe___subscriptions"]}
    for invoice in world.raw["stripe___invoices"]:
        customer = customers[invoice["customer_id"]]
        assert invoice["currency"] == customer["currency"]
        if invoice["billing_reason"] == "manual":
            assert invoice["subscription_id"] == ""
        else:
            assert subscriptions[invoice["subscription_id"]]["customer_id"] == customer["id"]


def test_every_paid_invoice_has_one_charge_that_balances_to_the_cent(world: World) -> None:
    balance = {row["transaction_id"]: row for row in world.tables["stripe_balance"]}
    for row in world.tables["stripe_revenue"]:
        charge = balance[f"txn_ch_{row['invoice_id']}"]
        cents = int(row["amount"] * 100)
        assert charge["gross"] == row["amount"] and charge["currency"] == row["currency"]
        assert charge["fee"] == Decimal(_fees(cents)) / 100
        assert charge["net"] == charge["gross"] - charge["fee"] and charge["date"] == row["date"]


def test_a_refund_or_dispute_never_exceeds_its_charge_and_lands_after_it_inside_the_window(
    world: World,
) -> None:
    balance = {row["transaction_id"]: row for row in world.tables["stripe_balance"]}
    reversals = [row for row in world.tables["stripe_balance"] if row["type"] in ("refund", "adjustment")]
    assert {row["type"] for row in reversals} == {"refund", "adjustment"}
    for row in reversals:
        invoice = row["transaction_id"].split("_", 2)[2]
        charge = balance[f"txn_ch_{invoice}"]
        assert 0 < -row["gross"] <= charge["gross"] and row["currency"] == charge["currency"]
        assert charge["date"] < row["date"] <= END


def test_balance_rows_match_raw_in_minor_units_and_epoch_seconds(world: World) -> None:
    view = {row["transaction_id"]: row for row in world.tables["stripe_balance"]}
    for raw in world.raw["stripe___balance_transactions"]:
        row = view[raw["id"]]
        assert row["gross"] == Decimal(raw["amount"]) / 100 and row["fee"] == Decimal(raw["fee"]) / 100
        assert raw["net"] == raw["amount"] - raw["fee"]
        assert raw["created"] == calendar.timegm(raw["created_at"].timetuple())  # a UTC instant
        assert row["date"] == raw["created_at"].date() and row["currency"] == raw["currency"].upper()


def test_payouts_and_stripe_fees_never_reach_revenue(world: World) -> None:
    kinds = Counter(row["type"] for row in world.tables["stripe_balance"])
    assert kinds["payout"] and kinds["stripe_fee"]
    revenue = {f"txn_ch_{row['invoice_id']}" for row in world.tables["stripe_revenue"]}
    charges = {row["transaction_id"] for row in world.tables["stripe_balance"] if row["type"] == "charge"}
    assert charges == revenue


def test_each_currency_bills_only_its_own_plan_prices(world: World) -> None:
    prices = defaultdict(set)
    for sub in world.tables["stripe_subscriptions"]:
        prices[sub["currency"]].add(sub["unit_amount"])
    assert prices["USD"] == {Decimal("49"), Decimal("99"), Decimal("249")}
    assert prices["EUR"] == {Decimal("45"), Decimal("89"), Decimal("229")}


# --- Stripe: renewals and cancellations ----------------------------------------------------------------


def _customer(created: datetime, canceled: date | None = None) -> Customer:
    none = attribution("")
    return Customer(0, created, "USD", 4900, none, none, none, False, canceled)


def test_a_customer_who_signed_up_on_the_31st_renews_on_the_28th_of_shorter_months() -> None:
    renewals = _renewals(_customer(datetime(2026, 5, 31, 9, 0)))
    assert renewals == [date(2026, 6, 28), date(2026, 7, 28), date(2026, 8, 28), date(2026, 9, 28)]


def test_renewals_stop_before_the_cancellation_day_and_never_start_before_the_window() -> None:
    assert _renewals(_customer(datetime(2026, 1, 10, 9, 0), canceled=date(2026, 8, 10))) == [
        date(2026, 6, 10),
        date(2026, 7, 10),
    ]
    assert _renewals(_customer(datetime(2026, 9, 30, 9, 0))) == []  # first renewal is after the window


def test_no_cycle_invoice_is_issued_on_or_after_a_cancellation(world: World) -> None:
    """A subscription stops billing when it ends (``ended_at``) or when its scheduled cancellation takes
    effect (``cancel_at``); ``canceled_at`` is only when the cancellation was asked for."""
    stops = {
        row["id"]: (row["ended_at"] if row["ended_at"] != EPOCH else row["cancel_at"]).date()
        for row in world.raw["stripe___subscriptions"]
        if row["ended_at"] != EPOCH or row["cancel_at"] != EPOCH
    }
    assert stops
    for invoice in world.raw["stripe___invoices"]:
        if invoice["billing_reason"] == "subscription_cycle" and invoice["subscription_id"] in stops:
            assert invoice["created"].date() < stops[invoice["subscription_id"]]


def test_a_subscription_is_canceled_exactly_when_it_has_ended(world: World) -> None:
    """Stripe's semantics: ``status`` is ``canceled`` once the subscription has ended (``ended_at``); a
    cancellation that is only scheduled leaves it ``active`` with ``canceled_at`` (the request) set."""
    for sub in world.raw["stripe___subscriptions"]:
        assert (sub["status"] == "canceled") == (sub["ended_at"] != EPOCH), sub["id"]
        if sub["status"] == "canceled":
            assert sub["canceled_at"] != EPOCH, sub["id"]
    view = {row["subscription_id"]: row for row in world.tables["stripe_subscriptions"]}
    for sub in world.raw["stripe___subscriptions"]:
        assert view[sub["id"]]["status"] == sub["status"]
        assert view[sub["id"]]["unit_amount"] == Decimal(sub["unit_amount"]) / 100
        for field in ("canceled_at", "cancel_at", "cancel_at_period_end", "ended_at"):
            assert view[sub["id"]][field] == sub[field], (sub["id"], field)


def test_no_subscription_is_canceled_after_the_moment_it_was_synced(world: World) -> None:
    """At ``NOW`` a subscription whose churn day has not come yet is still active; Stripe has no
    ``canceled_at`` in the future (that would be ``cancel_at``)."""
    future = [sub["id"] for sub in world.raw["stripe___subscriptions"] if sub["canceled_at"] > NOW]
    assert future == []


def test_resolve_takes_each_field_from_the_first_level_that_has_it() -> None:
    newsletter = attribution("newsletter")
    brand = attribution("brand_search")
    assert resolve(attribution(""), newsletter, brand) == (
        "brand_search",
        "newsletter",
        "email",
        "monthly_newsletter",
    )
    assert resolve(attribution(""), attribution("")) == ("", "", "", "")
    assert resolve() == ("", "", "", "")


def test_a_trial_or_a_churned_customer_is_drawn_from_the_seed_not_the_order(world: World) -> None:
    from omw.eval.generate.stripe import customers

    first = customers(Rng(world.seed))
    again = customers(Rng(world.seed))
    assert [(c.id, c.created, c.amount, c.canceled, c.trial) for c in first] == [
        (c.id, c.created, c.amount, c.canceled, c.trial) for c in again
    ]
    assert any(c.trial for c in first) and any(c.canceled for c in first)


# --- Twenty: soft deletes and the change feed -----------------------------------------------------------


def test_a_soft_deleted_record_is_deleted_after_it_was_created(world: World) -> None:
    for table in (
        "twenty___opportunities",
        "twenty___notes",
        "twenty___tasks",
        "twenty___timeline_activities",
    ):
        for row in world.raw[table]:
            assert row["updated_at"] >= row["created_at"], table
            if _deleted(row):
                assert row["deleted_at"] > row["created_at"], table


def test_a_soft_deleted_event_never_shows_and_every_shown_event_is_in_raw(world: World) -> None:
    raw = {row["id"]: row for row in world.raw["twenty___timeline_activities"]}
    shown = {row["event_id"] for row in world.tables["twenty_timeline"]}
    assert any(_deleted(row) for row in raw.values())
    assert shown == {event_id for event_id, row in raw.items() if not _deleted(row)}
    for row in world.tables["twenty_timeline"]:
        assert row["date"] == raw[row["event_id"]]["happens_at"].date()
        assert row["became_won"] == (row["stage_after"] == "CUSTOMER")


def test_the_feed_keeps_the_events_of_an_opportunity_deleted_afterwards(world: World) -> None:
    deleted = {row["id"] for row in world.raw["twenty___opportunities"] if _deleted(row)}
    shown = {row["opportunity_id"] for row in world.tables["twenty_timeline"]}
    assert deleted & shown
    assert not deleted & {row["opportunity_id"] for row in world.tables["twenty_pipeline"]}


def test_every_opportunity_has_one_creation_event_and_a_new_one_never_moved(world: World) -> None:
    opportunities = {row["id"]: row for row in world.raw["twenty___opportunities"]}
    events = defaultdict(list)
    for row in world.raw["twenty___timeline_activities"]:
        events[row["opportunity_id"]].append(row)
    assert set(events) == set(opportunities)
    for opportunity_id, found in events.items():
        stage = opportunities[opportunity_id]["stage"]
        assert [e["action"] for e in found] == (["created"] if stage == "NEW" else ["created", "updated"])
        assert found[0]["happens_at"] == opportunities[opportunity_id]["created_at"]
        if stage != "NEW":
            assert found[1]["stage_after"] == stage and found[1]["happens_at"] > found[0]["happens_at"]


def test_no_event_happens_after_its_opportunity_was_deleted(world: World) -> None:
    """The feed keeps the events of an opportunity "that was deleted afterwards" (``_timeline``): deleted
    after its events, not before them."""
    opportunities = {row["id"]: row for row in world.raw["twenty___opportunities"]}
    late = [
        event["id"]
        for event in world.raw["twenty___timeline_activities"]
        if _deleted(opportunities[event["opportunity_id"]])
        and event["happens_at"] > opportunities[event["opportunity_id"]]["deleted_at"]
    ]
    assert late == []


def test_an_opportunity_was_last_updated_no_earlier_than_its_last_change(world: World) -> None:
    opportunities = {row["id"]: row for row in world.raw["twenty___opportunities"]}
    stale = [
        event["opportunity_id"]
        for event in world.raw["twenty___timeline_activities"]
        if event["happens_at"] > opportunities[event["opportunity_id"]]["updated_at"]
    ]
    assert stale == []


def test_no_note_or_task_is_attached_to_an_opportunity_after_it_was_deleted(world: World) -> None:
    opportunities = {row["id"]: row for row in world.raw["twenty___opportunities"]}
    late = [
        target["id"]
        for target in world.raw["twenty___note_targets"] + world.raw["twenty___task_targets"]
        if target["opportunity_id"]
        and _deleted(opportunities[target["opportunity_id"]])
        and target["created_at"] >= opportunities[target["opportunity_id"]]["deleted_at"]
    ]
    assert late == []


@pytest.mark.parametrize("seed", [1, 3, 7, 29])
def test_no_note_or_task_is_attached_to_a_deleted_opportunity_under_any_seed(seed: int) -> None:
    """The rule holds for the generator, not only for the default seed, and the live activity mart names
    no opportunity that was already in the trash when the note or task was written."""
    crm = World(seed=seed)
    build_twenty(Rng(seed), crm)
    test_no_note_or_task_is_attached_to_an_opportunity_after_it_was_deleted(crm)
    opportunities = {row["id"]: row for row in crm.raw["twenty___opportunities"]}
    written = {
        row["id"]: row["created_at"] for kind in ("notes", "tasks") for row in crm.raw[f"twenty___{kind}"]
    }
    trashed = [
        row["activity_id"]
        for row in crm.tables["twenty_activity"]
        if row["opportunity_id"]
        and _deleted(opportunities[row["opportunity_id"]])
        and opportunities[row["opportunity_id"]]["deleted_at"] <= written[row["activity_id"]]
    ]
    assert trashed == []


def test_a_record_takes_a_note_only_between_its_creation_and_its_deletion() -> None:
    created, gone = datetime(2026, 7, 1, 9, 0), datetime(2026, 7, 4, 9, 0)
    live = {"created_at": created, "deleted_at": EPOCH}
    deleted = {"created_at": created, "deleted_at": gone}
    assert not _live_at(live, created)  # a note written in the same minute does not see the record yet
    assert _live_at(live, created + timedelta(minutes=1)) and _live_at(live, NOW)
    assert _live_at(deleted, gone - timedelta(minutes=1))
    assert not _live_at(deleted, gone)  # trashed at that very moment
    assert not _live_at(deleted, gone + timedelta(days=1))


def test_no_record_is_stamped_after_the_moment_it_was_synced(world: World) -> None:
    """Every created, updated, deleted, paid or event time is in the past when the pipelines last ran."""
    columns = ("created", "created_at", "updated_at", "modified_at", "deleted_at", "paid_at", "voided_at")
    columns += ("happens_at", "created_time", "updated_time", "submitted_at")
    future = sorted(
        {
            (table, column)
            for table, rows in world.raw.items()
            for row in rows
            for column in columns
            if isinstance(row.get(column), datetime) and row[column] > NOW
        }
    )
    assert future == []


def test_an_activity_row_exists_for_each_target_of_a_live_note_or_task(world: World) -> None:
    live = {
        row["id"]: kind
        for kind in ("note", "task")
        for row in world.raw[f"twenty___{kind}s"]
        if not _deleted(row)
    }
    targets: Counter[str] = Counter()
    for kind in ("note", "task"):
        for target in world.raw[f"twenty___{kind}_targets"]:
            if target[f"{kind}_id"] in live:
                targets[target[f"{kind}_id"]] += 1
    rows = Counter(row["activity_id"] for row in world.tables["twenty_activity"])
    assert set(rows) == set(live)
    for activity_id, n in rows.items():
        assert n == max(1, targets[activity_id])
    for row in world.tables["twenty_activity"]:
        assert row["kind"] == live[row["activity_id"]]
        assert (row["status"] == "") == (row["kind"] == "note")


def test_a_deal_with_no_currency_has_no_amount(world: World) -> None:
    blank = [row for row in world.tables["twenty_pipeline"] if row["currency"] == ""]
    assert blank and all(row["amount"] == 0 for row in blank)
    assert {row["currency"] for row in world.tables["twenty_pipeline"]} == {"USD", "EUR", ""}
    assert all(row["is_won"] == (row["stage"] == "CUSTOMER") for row in world.tables["twenty_pipeline"])
