"""The synthetic Stripe subscriptions follow Stripe's cancellation semantics at the world's ``NOW``.

``canceled_at`` is when a cancellation was asked for, ``cancel_at`` when a scheduled one takes effect,
``cancel_at_period_end`` that it takes effect at the end of the current period, and ``ended_at`` when the
subscription actually ended. A cancellation scheduled for after ``NOW`` has not happened yet, so the
subscription is still ``active``, and the questions about active subscriptions count it.
"""

from __future__ import annotations

import json
from datetime import date, datetime
from decimal import Decimal
from pathlib import Path

import pytest

from omw.eval.generate.rng import Rng
from omw.eval.generate.stripe import EPOCH, Customer, _period, attribution, customers, lifecycle
from omw.eval.questions.base import Question
from omw.eval.truth import expected
from omw.eval.world import NOW, SEED, World

PUBLISHED = Path(__file__).resolve().parents[3] / "eval" / "questions.json"


def _customer(created: datetime, canceled: date | None = None, number: int = 0) -> Customer:
    none = attribution("")
    return Customer(number, created, "USD", 4900, none, none, none, False, canceled)


# --- every generated subscription -----------------------------------------------------------------------


def test_every_subscription_agrees_with_itself_and_with_now(world: World) -> None:
    for sub in world.raw["stripe___subscriptions"]:
        name = sub["id"]
        assert sub["status"] in {"active", "canceled"}, name
        assert sub["created"] <= sub["current_period_start"] < sub["current_period_end"], name
        # Nothing has happened after the sync: no request, no end in the future.
        assert sub["canceled_at"] <= NOW and sub["ended_at"] <= NOW, name
        if sub["canceled_at"] != EPOCH:
            assert sub["created"] <= sub["canceled_at"], name
        if sub["cancel_at_period_end"]:
            assert sub["cancel_at"] == sub["current_period_end"], name
        if sub["status"] == "active":
            assert sub["ended_at"] == EPOCH, name
            assert sub["current_period_start"] <= NOW < sub["current_period_end"], name
            if sub["canceled_at"] != EPOCH:  # asked to cancel: it must be scheduled for later
                assert sub["cancel_at"] > NOW, name
            else:
                assert sub["cancel_at"] == EPOCH and not sub["cancel_at_period_end"], name
        else:
            assert sub["ended_at"] != EPOCH and sub["canceled_at"] != EPOCH, name
            assert sub["canceled_at"] <= sub["ended_at"], name
            assert sub["current_period_start"] <= sub["ended_at"] <= sub["current_period_end"], name
            assert sub["cancel_at"] in (EPOCH, sub["ended_at"]), name


def test_the_world_holds_both_shapes_of_a_scheduled_cancellation(world: World) -> None:
    pending = [
        sub
        for sub in world.raw["stripe___subscriptions"]
        if sub["status"] == "active" and sub["canceled_at"] != EPOCH
    ]
    assert {sub["cancel_at_period_end"] for sub in pending} == {True, False}
    assert any(sub["status"] == "canceled" for sub in world.raw["stripe___subscriptions"])


# --- the lifecycle on its own ---------------------------------------------------------------------------


def test_a_churn_day_after_now_is_a_scheduled_cancellation_and_the_subscription_stays_active() -> None:
    state = lifecycle(Rng(SEED), _customer(datetime(2026, 9, 11, 18, 15), canceled=date(2026, 11, 5)))
    assert state.status == "active" and state.ended_at == EPOCH
    assert state.current_period_start == datetime(2026, 9, 11, 18, 15)
    assert state.current_period_end == datetime(2026, 10, 11, 18, 15)
    assert state.current_period_start <= state.canceled_at <= NOW < state.cancel_at
    assert state.cancel_at in (state.current_period_end, datetime(2026, 11, 5))
    assert state.cancel_at_period_end == (state.cancel_at == state.current_period_end)


def test_a_churn_day_that_has_come_is_a_cancellation_that_has_ended() -> None:
    state = lifecycle(Rng(SEED), _customer(datetime(2026, 7, 3, 10, 15), canceled=date(2026, 9, 4)))
    assert state.status == "canceled"
    assert state.canceled_at == state.ended_at == datetime(2026, 9, 4)
    assert (state.cancel_at, state.cancel_at_period_end) == (EPOCH, False)
    assert (state.current_period_start, state.current_period_end) == (
        datetime(2026, 9, 3, 10, 15),
        datetime(2026, 10, 3, 10, 15),
    )


def test_a_churn_at_midnight_on_today_has_taken_effect_by_now() -> None:
    state = lifecycle(Rng(SEED), _customer(datetime(2026, 7, 3, 10, 15), canceled=NOW.date()))
    assert state.status == "canceled" and state.ended_at == datetime.combine(NOW.date(), datetime.min.time())


def test_a_customer_who_never_churns_is_active_in_the_period_around_now() -> None:
    state = lifecycle(Rng(SEED), _customer(datetime(2026, 1, 31, 9, 0)))
    assert state.status == "active"
    assert (state.canceled_at, state.cancel_at, state.cancel_at_period_end, state.ended_at) == (
        EPOCH,
        EPOCH,
        False,
        EPOCH,
    )
    # Signed up on the 31st: billed on the 28th of every later month, as the renewals are.
    assert (state.current_period_start, state.current_period_end) == (
        datetime(2026, 9, 28, 9, 0),
        datetime(2026, 10, 28, 9, 0),
    )


@pytest.mark.parametrize(
    ("at", "period"),
    [
        (datetime(2026, 1, 10, 9, 0), (datetime(2026, 1, 10, 9, 0), datetime(2026, 2, 10, 9, 0))),
        (datetime(2026, 2, 10, 8, 59), (datetime(2026, 1, 10, 9, 0), datetime(2026, 2, 10, 9, 0))),
        (datetime(2026, 2, 10, 9, 0), (datetime(2026, 2, 10, 9, 0), datetime(2026, 3, 10, 9, 0))),
        (datetime(2027, 1, 1), (datetime(2026, 12, 10, 9, 0), datetime(2027, 1, 10, 9, 0))),
    ],
)
def test_a_billing_period_starts_on_the_sign_up_anniversary(
    at: datetime, period: tuple[datetime, datetime]
) -> None:
    assert _period(datetime(2026, 1, 10, 9, 0), at) == period


# --- the questions about active subscriptions -----------------------------------------------------------


def _active_at_now() -> list[Customer]:
    """Straight from the seed's draws, without the generator's rows: a customer's subscription is active at
    ``NOW`` unless their churn day has come (it ends at midnight on that day)."""
    return [
        c
        for c in customers(Rng(SEED))
        if c.canceled is None or datetime.combine(c.canceled, datetime.min.time()) > NOW
    ]


def _question(questions: list[Question], name: str) -> Question:
    return next(q for q in questions if q.id == name)


def _published(name: str) -> float:
    found = json.loads(PUBLISHED.read_text())["questions"]
    return float(next(q for q in found if q["id"] == name)["ground_truth"]["value"])


def test_active_subscriptions_count_every_subscription_whose_cancellation_has_not_taken_effect(
    world: World, questions: list[Question]
) -> None:
    active = _active_at_now()
    want = float(len(active))
    scheduled = [c for c in active if c.canceled is not None]
    assert scheduled  # the case the count used to get wrong is in the data
    found = expected(_question(questions, "active_subscriptions"), world)
    assert found is not None and found.value == want
    assert _published("active_subscriptions") == want
    # The raw rows say the same, read the way Stripe means them: not ended yet.
    assert want == sum(1 for sub in world.raw["stripe___subscriptions"] if sub["ended_at"] == EPOCH)


def test_active_dollar_subscription_prices_include_the_scheduled_cancellations(
    world: World, questions: list[Question]
) -> None:
    want = float(sum(Decimal(c.amount) / 100 for c in _active_at_now() if c.currency == "USD"))
    found = expected(_question(questions, "active_subscription_prices_usd"), world)
    assert found is not None and found.value == want
    assert _published("active_subscription_prices_usd") == want
