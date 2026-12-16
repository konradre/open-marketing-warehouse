"""Stripe shaping edge cases: nulls and missing fields, expanded references, minor units in every exponent,
negative amounts, and epoch seconds as UTC instants on any host time zone."""

from __future__ import annotations

import os
import time
from collections.abc import Callable, Iterator, Mapping
from datetime import UTC, datetime
from typing import Any

import pytest
from dlt.common.schema.typing import TColumnSchema

from omw.sources.stripe import ATTRIBUTION_KEYS
from omw.sources.stripe.objects import (
    BALANCE_TRANSACTION_COLUMNS,
    CUSTOMER_COLUMNS,
    INVOICE_COLUMNS,
    SUBSCRIPTION_COLUMNS,
    shape_balance_transaction,
    shape_customer,
    shape_invoice,
    shape_subscription,
)
from tests.unit.stripe.conftest import fixture_data

EPOCH = datetime(1970, 1, 1, tzinfo=UTC)
CREATED = 1790816400  # 2026-10-01 01:00:00 UTC

SHAPERS: list[tuple[str, Callable[[Mapping[str, Any]], dict[str, Any]], dict[str, TColumnSchema]]] = [
    ("customer", shape_customer, CUSTOMER_COLUMNS),
    ("subscription", shape_subscription, SUBSCRIPTION_COLUMNS),
    ("invoice", shape_invoice, INVOICE_COLUMNS),
    ("balance_transaction", shape_balance_transaction, BALANCE_TRANSACTION_COLUMNS),
]
PYTHON_TYPES: dict[str, type] = {"text": str, "bigint": int, "timestamp": datetime, "bool": bool}


def _check_row(row: dict[str, Any], columns: dict[str, TColumnSchema]) -> None:
    """Every hinted column present, nothing else, no NULL (the columns are non-nullable), right type."""
    assert set(row) == set(columns)
    for name, hint in columns.items():
        value = row[name]
        assert value is not None, name
        expected = PYTHON_TYPES[str(hint["data_type"])]
        assert isinstance(value, expected), (name, value)
        if expected is int:
            assert not isinstance(value, bool), name
        if expected is datetime:
            assert value.utcoffset() is not None and value.utcoffset().total_seconds() == 0, name


@pytest.mark.parametrize(("kind", "shape", "columns"), SHAPERS, ids=[s[0] for s in SHAPERS])
def test_an_object_with_only_an_id_shapes_to_a_full_row_without_nulls(
    kind: str, shape: Callable[[Mapping[str, Any]], dict[str, Any]], columns: dict[str, TColumnSchema]
) -> None:
    row = shape({"id": f"{kind}_T_MIN"})
    _check_row(row, columns)
    assert row["source"] == "stripe" and row["id"] == f"{kind}_T_MIN"


@pytest.mark.parametrize(("kind", "shape", "columns"), SHAPERS, ids=[s[0] for s in SHAPERS])
def test_explicit_json_nulls_shape_like_missing_fields(
    kind: str, shape: Callable[[Mapping[str, Any]], dict[str, Any]], columns: dict[str, TColumnSchema]
) -> None:
    """Stripe sends ``null`` for unset fields; every one must land as the column default, never NULL."""
    nulls = {name: None for name in columns if name not in ("id", "source")}
    nulls.update({"metadata": None, "items": None, "status_transitions": None, "parent": None, "price": None})
    row = shape({"id": f"{kind}_T_NULL", **nulls})
    _check_row(row, columns)


@pytest.mark.parametrize(("kind", "shape", "columns"), SHAPERS, ids=[s[0] for s in SHAPERS])
def test_every_recorded_fixture_object_shapes_to_its_columns(
    kind: str, shape: Callable[[Mapping[str, Any]], dict[str, Any]], columns: dict[str, TColumnSchema]
) -> None:
    names = {
        "customer": ["customers_page_1", "customers_page_2"],
        "subscription": ["subscriptions", "subscriptions_currencies", "subscriptions_cancellations"],
        "invoice": ["invoices", "invoices_updated", "invoices_currencies"],
        "balance_transaction": [
            "balance_transactions",
            "balance_transactions_later",
            "balance_transactions_currencies",
        ],
    }[kind]
    for name in names:
        for obj in fixture_data(name):
            _check_row(shape(obj), columns)


def test_missing_and_null_timestamps_become_the_epoch_not_now() -> None:
    invoice = shape_invoice({"id": "in_T_OPEN", "created": CREATED, "status_transitions": {"paid_at": None}})
    assert invoice["paid_at"] == EPOCH and invoice["voided_at"] == EPOCH
    sub = shape_subscription({"id": "sub_T_OPEN", "created": CREATED, "canceled_at": None})
    assert sub["canceled_at"] == EPOCH and sub["created"] == datetime(2026, 10, 1, 1, tzinfo=UTC)
    assert sub["cancel_at"] == EPOCH and sub["ended_at"] == EPOCH and sub["cancel_at_period_end"] is False
    txn = shape_balance_transaction({"id": "txn_T_NOCREATED"})
    assert txn["created"] == 0 and txn["created_at"] == EPOCH and txn["available_on"] == EPOCH


@pytest.fixture
def host_time_zone() -> Iterator[None]:
    """Run the test on a host far from UTC, then restore the zone."""
    before = os.environ.get("TZ")
    os.environ["TZ"] = "Pacific/Kiritimati"  # UTC+14
    time.tzset()
    try:
        yield
    finally:
        if before is None:
            os.environ.pop("TZ", None)
        else:
            os.environ["TZ"] = before
        time.tzset()


@pytest.mark.usefixtures("host_time_zone")
def test_epoch_seconds_are_the_same_utc_instant_on_any_host_time_zone() -> None:
    late = 1790812799  # 2026-09-30 23:59:59 UTC: the host's zone must not move it to 1 October
    row = shape_invoice(
        {"id": "in_T_TZ", "created": late, "status_transitions": {"paid_at": late, "voided_at": None}}
    )
    for name in ("created", "paid_at"):
        assert row[name].timestamp() == late
        assert row[name].utcoffset().total_seconds() == 0
        assert row[name].date().isoformat() == "2026-09-30"
    txn = shape_balance_transaction({"id": "txn_T_TZ", "created": late, "available_on": late + 1})
    assert txn["created"] == late and txn["created_at"].timestamp() == late
    assert txn["available_on"] == datetime(2026, 10, 1, tzinfo=UTC)


@pytest.mark.parametrize(
    ("currency", "minor"),
    [("jpy", 5000), ("isk", 250000), ("ugx", 500000), ("kwd", 5120), ("usd", 1999)],
)
def test_minor_units_are_kept_verbatim_for_every_currency_exponent(currency: str, minor: int) -> None:
    """Zero-decimal (JPY, ISK, UGX) and three-decimal (KWD) currencies are not rescaled in the source: the
    marts views own the conversion, so the raw amount must be exactly what Stripe sent."""
    invoice = next(o for o in fixture_data("invoices_currencies") if o["currency"] == currency)
    shaped = shape_invoice(invoice)
    assert shaped["amount_paid"] == minor and shaped["currency"].lower() == currency
    assert all(isinstance(shaped[k], int) for k in ("amount_due", "amount_paid", "subtotal", "total"))
    txn = next(o for o in fixture_data("balance_transactions_currencies") if o["currency"] == currency)
    shaped_txn = shape_balance_transaction(txn)
    assert (shaped_txn["amount"], shaped_txn["fee"], shaped_txn["net"]) == (
        txn["amount"],
        txn["fee"],
        txn["net"],
    )
    sub = next(o for o in fixture_data("subscriptions_currencies") if o["currency"] == currency)
    shaped_sub = shape_subscription(sub)
    assert shaped_sub["unit_amount"] == sub["items"]["data"][0]["price"]["unit_amount"]


def test_refunds_and_fee_refunds_keep_their_sign() -> None:
    refund = shape_balance_transaction(
        {
            "id": "txn_T_REFUND",
            "type": "refund",
            "created": CREATED,
            "currency": "eur",
            "amount": -4900,
            "fee": -172,
            "net": -4728,
            "reporting_category": "refund",
            "source": {"id": "re_T_1", "object": "refund"},
        }
    )
    assert (refund["amount"], refund["fee"], refund["net"]) == (-4900, -172, -4728)
    assert refund["net"] == refund["amount"] - refund["fee"]
    assert refund["source_id"] == "re_T_1" and refund["reporting_category"] == "refund"


def test_expanded_references_keep_only_the_id() -> None:
    customer = {"id": "cus_T_EXP", "object": "customer", "email": "x@example.invalid"}
    sub = shape_subscription(
        {
            "id": "sub_T_EXP",
            "customer": customer,
            "items": {
                "data": [
                    {
                        "price": {
                            "id": "price_T_EXP",
                            "product": {"id": "prod_T_EXP", "object": "product", "name": "Widget"},
                            "unit_amount": 1200,
                            "recurring": {"interval": "year"},
                        },
                        "quantity": 3,
                    }
                ]
            },
        }
    )
    assert sub["customer_id"] == "cus_T_EXP" and sub["product_id"] == "prod_T_EXP"
    assert sub["price_id"] == "price_T_EXP" and sub["interval"] == "year" and sub["quantity"] == 3
    deleted_customer = {"id": "cus_T_GONE", "object": "customer", "deleted": True}
    invoice = shape_invoice({"id": "in_T_EXP", "customer": deleted_customer})
    assert invoice["customer_id"] == "cus_T_GONE"
    txn = shape_balance_transaction({"id": "txn_T_EXP", "source": None})
    assert txn["source_id"] == ""


def test_a_subscription_without_items_reads_its_currency_and_has_no_price() -> None:
    sub = shape_subscription({"id": "sub_T_EMPTY", "currency": "usd", "items": {"data": []}})
    assert sub["currency"] == "usd" and sub["price_id"] == "" and sub["product_id"] == ""
    assert sub["unit_amount"] == 0 and sub["quantity"] == 0 and sub["interval"] == ""


def test_a_subscription_without_its_own_currency_takes_the_prices() -> None:
    sub = shape_subscription(
        {"id": "sub_T_PRICECUR", "items": {"data": [{"price": {"id": "p", "currency": "jpy"}}]}}
    )
    assert sub["currency"] == "jpy"


def test_attribution_reads_only_the_named_metadata_keys_and_never_null() -> None:
    obj = {
        "id": "cus_T_META",
        "metadata": {"campaign_key": "meta:23850000000000009", "utm_source": "", "other": "ignored"},
    }
    row = shape_customer(obj)
    assert row["campaign_key"] == "meta:23850000000000009" and row["utm_source"] == ""
    assert row["utm_medium"] == "" and row["utm_campaign"] == "" and "other" not in row
    for shape in (shape_customer, shape_subscription, shape_invoice):
        shaped = shape({"id": "x_T_NOMETA", "metadata": None})
        assert all(shaped[key] == "" for key in ATTRIBUTION_KEYS)
    assert not set(ATTRIBUTION_KEYS) & set(
        shape_balance_transaction({"id": "txn_T"})
    )  # never joined to spend


def test_a_customer_with_null_flags_is_not_delinquent_or_deleted() -> None:
    row = shape_customer({"id": "cus_T_FLAGS", "delinquent": None, "deleted": None})
    assert row["delinquent"] is False and row["deleted"] is False


def test_a_scheduled_cancellation_keeps_the_subscription_active_and_says_when_it_takes_effect() -> None:
    """Stripe's semantics, kept as Stripe sends them: ``canceled_at`` is when the cancellation was asked
    for, ``cancel_at`` when it takes effect, ``ended_at`` when the subscription ended. A cancellation that
    is only scheduled leaves the status ``active`` and ``ended_at`` empty."""
    at_period_end, on_a_date, ended = (
        shape_subscription(obj) for obj in fixture_data("subscriptions_cancellations")
    )
    assert at_period_end["status"] == "active" and at_period_end["cancel_at_period_end"] is True
    assert at_period_end["canceled_at"] == datetime(2026, 10, 2, 14, 30, tzinfo=UTC)
    assert (
        at_period_end["cancel_at"]
        == at_period_end["current_period_end"]
        == datetime(2026, 10, 20, 9, tzinfo=UTC)
    )
    assert at_period_end["ended_at"] == EPOCH
    assert on_a_date["status"] == "active" and on_a_date["cancel_at_period_end"] is False
    assert on_a_date["cancel_at"] == datetime(2026, 11, 15, tzinfo=UTC) and on_a_date["ended_at"] == EPOCH
    assert ended["status"] == "canceled" and ended["cancel_at"] == EPOCH
    assert ended["canceled_at"] == ended["ended_at"] == datetime(2026, 9, 25, 16, tzinfo=UTC)
