"""Ground truth against the rows as dlt loaded them (``World.raw``), aggregated here by the documented rules:
minor units by ISO 4217 exponent, Google cost in micros, the UTC day of a payment instant, soft-deleted CRM
records left out. ``World`` generates ``raw`` and ``tables`` separately on purpose; a truth that agrees with
its own table but not with the source rows is computed from a wrong table."""

from __future__ import annotations

from collections.abc import Iterable
from datetime import UTC, datetime
from decimal import Decimal
from typing import Any

import pytest

from omw.eval.questions.base import Question
from omw.eval.truth import expected
from omw.eval.world import AUG, LAST_7, Q3, SEP, World

EPOCH = datetime(1970, 1, 1)
ZERO_DECIMAL = {
    "bif",
    "clp",
    "djf",
    "gnf",
    "jpy",
    "kmf",
    "krw",
    "mga",
    "pyg",
    "rwf",
    "vnd",
    "vuv",
    "xaf",
    "xof",
    "xpf",
}
THREE_DECIMAL = {"bhd", "jod", "kwd", "omr", "tnd"}
NET = {"charge", "refund", "dispute", "dispute_reversal"}


def _major(minor: int, currency: str) -> Decimal:
    """A Stripe amount in its currency's major unit."""
    exponent = 0 if currency in ZERO_DECIMAL else 3 if currency in THREE_DECIMAL else 2
    return Decimal(minor) / (10**exponent)


def _utc_day(instant: datetime) -> Any:
    """The UTC day of a loaded instant; naive instants are UTC, as dlt loads them."""
    if instant.tzinfo is not None:
        instant = instant.astimezone(UTC)
    return instant.date()


def _want(question_id: str, questions: list[Question], world: World) -> Any:
    question = next(q for q in questions if q.id == question_id)
    want = expected(question, world)
    assert want is not None
    return want


def _revenue(world: World) -> list[dict[str, Any]]:
    """Paid invoices with something paid, as the ``stripe_revenue`` view keeps them."""
    return [r for r in world.raw["stripe___invoices"] if r["status"] == "paid" and r["amount_paid"] > 0]


def _sum(values: Iterable[Decimal]) -> float:
    return float(sum(values, Decimal(0)))


def test_major_units_follow_the_currency_exponent() -> None:
    assert _major(9900, "usd") == Decimal("99")
    assert _major(1999, "eur") == Decimal("19.99")
    assert _major(1500, "jpy") == Decimal("1500")
    assert _major(1500, "kwd") == Decimal("1.5")
    assert _utc_day(datetime(2026, 9, 30, 23, 30, tzinfo=UTC)) == SEP.end
    assert _utc_day(datetime.fromisoformat("2026-10-01T01:30:00+02:00")) == SEP.end


def test_usd_revenue_is_paid_minor_units_by_utc_payment_day(questions: list[Question], world: World) -> None:
    rows = [r for r in _revenue(world) if r["currency"] == "usd" and _utc_day(r["paid_at"]) in SEP]
    assert rows
    want = _want("revenue_usd_sep", questions, world)
    assert want.value == _sum(_major(r["amount_paid"], r["currency"]) for r in rows)


def test_revenue_by_currency_uses_upper_case_iso_codes(questions: list[Question], world: World) -> None:
    found: dict[str, Decimal] = {}
    for r in _revenue(world):
        if _utc_day(r["paid_at"]) in SEP:
            code = r["currency"].upper()
            found[code] = found.get(code, Decimal(0)) + _major(r["amount_paid"], r["currency"])
    want = _want("revenue_by_currency_sep", questions, world)
    assert want.rows is not None and {label for label, _ in want.rows} == set(found) == {"EUR", "USD"}
    for label, value in want.rows:
        assert value is not None and round(value, 2) == float(found[label])


def test_invoice_counts_skip_open_void_and_zero_amount_invoices(
    questions: list[Question], world: World
) -> None:
    raw = world.raw["stripe___invoices"]
    assert {r["status"] for r in raw} >= {"paid", "open", "void"}
    assert any(r["status"] == "paid" and r["amount_paid"] == 0 for r in raw)  # the edge is in the data
    aug = [r for r in _revenue(world) if _utc_day(r["paid_at"]) in AUG]
    assert _want("paid_invoices_aug", questions, world).value == len(aug)
    created = [r for r in aug if r["billing_reason"] == "subscription_create"]
    assert _want("new_customers_aug", questions, world).value == len(created)
    sep = {r["customer_id"] for r in _revenue(world) if _utc_day(r["paid_at"]) in SEP}
    assert _want("paying_customers_sep", questions, world).value == len(sep)


def test_balance_measures_come_from_balance_transactions_by_utc_day(
    questions: list[Question], world: World
) -> None:
    txns = [r for r in world.raw["stripe___balance_transactions"] if r["currency"] == "usd"]

    def day(r: dict[str, Any]) -> Any:
        return _utc_day(r["created_at"])

    net = _sum(_major(r["net"], "usd") for r in txns if r["reporting_category"] in NET and day(r) in SEP)
    fees = _sum(_major(r["fee"], "usd") for r in txns if r["reporting_category"] in NET and day(r) in AUG)
    refunded = -_sum(
        _major(r["amount"], "usd") for r in txns if r["reporting_category"] == "refund" and day(r) in Q3
    )
    assert _want("net_revenue_usd_sep", questions, world).value == net
    assert _want("stripe_fees_usd_aug", questions, world).value == fees
    assert _want("refunds_usd_q3", questions, world).value == refunded > 0  # a refund is reported positive
    everything = _sum(_major(r["net"], "usd") for r in txns if day(r) in SEP)
    assert everything != net  # payouts and fee adjustments exist that month and stay out of net revenue


def test_google_cost_is_micros_in_the_account_currency(questions: list[Question], world: World) -> None:
    rows = world.raw["google_ads___performance_campaigns"]
    usd = [r for r in rows if r["currency"] == "USD" and r["date"] in AUG]
    assert usd and all(isinstance(r["cost_micros"], int) for r in usd)
    want = _want("google_spend_usd_aug", questions, world)
    assert want.value == _sum(Decimal(r["cost_micros"]) / 1_000_000 for r in usd)
    by_currency: dict[str, Decimal] = {}
    for r in rows:
        if r["date"] in SEP:
            by_currency[r["currency"]] = (
                by_currency.get(r["currency"], Decimal(0)) + Decimal(r["cost_micros"]) / 10**6
            )
    table = _want("google_spend_by_currency_sep", questions, world)
    assert table.rows is not None
    assert {label: round(v or 0, 2) for label, v in table.rows} == {
        k: float(v) for k, v in by_currency.items()
    }


@pytest.mark.parametrize(
    ("question_id", "table", "money", "period"),
    [
        ("meta_spend_sep", "meta_ads___insights_campaigns", "spend", SEP),
        ("linkedin_spend_last_month", "linkedin_ads___ad_analytics", "cost", SEP),
    ],
)
def test_platform_spend_matches_the_loaded_insights(
    question_id: str, table: str, money: str, period: Any, questions: list[Question], world: World
) -> None:
    rows = [
        r for r in world.raw[table] if r["date"] in period and r.get("report", "campaigns") == "campaigns"
    ]
    assert rows
    assert _want(question_id, questions, world).value == _sum(Decimal(r[money]) for r in rows)


def test_pipeline_counts_leave_soft_deleted_opportunities_out(
    questions: list[Question], world: World
) -> None:
    raw = world.raw["twenty___opportunities"]
    assert any(r["deleted_at"] != EPOCH for r in raw)  # the edge is in the data
    live = [r for r in raw if r["deleted_at"] == EPOCH]
    sep = [r for r in live if _utc_day(r["created_at"]) in SEP]
    assert _want("opportunities_sep", questions, world).value == len(sep)
    won = [r for r in live if _utc_day(r["created_at"]) in Q3 and r["stage"] == "CUSTOMER"]
    assert _want("won_opportunities_q3", questions, world).value == len(won)
    usd = [r for r in live if _utc_day(r["created_at"]) in AUG and r["currency"] == "USD"]
    assert _want("pipeline_amount_usd_aug", questions, world).value == _sum(Decimal(r["amount"]) for r in usd)


def test_organic_and_site_totals_match_the_loaded_core_reports(
    questions: list[Question], world: World
) -> None:
    core = world.raw["search_console___core"]
    clicks = sum(r["clicks"] for r in core if r["date"] in SEP and r["search_type"] == "web")
    assert _want("search_clicks_sep_web", questions, world).value == clicks
    ga4 = world.raw["ga4___core"]
    assert _want("sessions_sep", questions, world).value == sum(
        r["sessions"] for r in ga4 if r["date"] in SEP
    )
    assert _want("key_events_l7", questions, world).value == sum(
        r["key_events"] for r in ga4 if r["date"] in LAST_7
    )
