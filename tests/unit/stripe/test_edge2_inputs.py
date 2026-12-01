"""Stripe inputs, round 2: malformed and hostile values in metadata and amounts, integers past float
precision end to end, odd responses, and the client's promises on keys, cursors and timeouts."""

from __future__ import annotations

import json
from typing import Any
from urllib.parse import parse_qs, urlsplit

import pytest
import requests
import responses

from omw.sources.stripe import ATTRIBUTION_KEYS, StripeAccessError, StripeClient
from omw.sources.stripe.client import API_BASE, default_session
from omw.sources.stripe.objects import (
    shape_balance_transaction,
    shape_customer,
    shape_invoice,
    shape_subscription,
)

KEY = "rk_test_T_EDGE2_secret_value"
BEYOND_FLOAT = 2**53 + 1  # the first integer a float cannot hold
INT64_MAX = 2**63 - 1


def _client(page_limit: int = 100) -> StripeClient:
    return StripeClient(
        KEY, session=default_session(max_attempts=2, backoff_factor=0.0, timeout=5), page_limit=page_limit
    )


@pytest.mark.xfail(
    strict=True,
    reason=(
        "BUG: _attribution turns a null metadata value into the text 'None', so the row carries the "
        "attribution key 'None' (attributed = true in marts.stripe_revenue) instead of an empty, "
        "unattributed value"
    ),
)
@pytest.mark.parametrize("shape", [shape_customer, shape_subscription, shape_invoice])
def test_a_null_metadata_value_is_empty_not_the_text_none(shape: Any) -> None:
    row = shape({"id": "x_T_NULLMETA", "metadata": {key: None for key in ATTRIBUTION_KEYS}})
    assert all(row[key] == "" for key in ATTRIBUTION_KEYS), {key: row[key] for key in ATTRIBUTION_KEYS}


def test_non_text_metadata_values_land_as_their_text() -> None:
    row = shape_customer(
        {"id": "cus_T_NUM", "metadata": {"campaign_key": 23850000000000009, "utm_source": 7}}
    )
    assert row["campaign_key"] == "23850000000000009" and row["utm_source"] == "7"


def test_amounts_sent_as_numeric_text_are_read_as_integers() -> None:
    row = shape_invoice({"id": "in_T_TXT", "amount_paid": "4900", "amount_due": "", "total": "-150"})
    assert (row["amount_paid"], row["amount_due"], row["total"]) == (4900, 0, -150)
    txn = shape_balance_transaction({"id": "txn_T_TXT", "amount": "1000", "fee": "59", "net": "941"})
    assert (txn["amount"], txn["fee"], txn["net"]) == (1000, 59, 941)


@responses.activate
def test_amounts_past_float_precision_survive_the_client_and_the_shaper_exactly() -> None:
    """JSON numbers above 2**53 must reach the bigint columns digit for digit: never through a float."""
    data = [
        {
            "id": "in_T_BIG",
            "object": "invoice",
            "created": 1790816400,
            "amount_paid": BEYOND_FLOAT,
            "amount_due": INT64_MAX,
            "total": -BEYOND_FLOAT,
        }
    ]
    body = '{"object": "list", "has_more": false, "data": ' + json.dumps(data) + "}"
    responses.get(f"{API_BASE}/invoices", body=body, status=200, content_type="application/json")
    (obj,) = list(_client().list("invoices"))
    row = shape_invoice(obj)
    assert (
        row["amount_paid"] == BEYOND_FLOAT
        and row["amount_due"] == INT64_MAX
        and row["total"] == -BEYOND_FLOAT
    )
    assert all(type(row[k]) is int for k in ("amount_paid", "amount_due", "total"))


def test_an_epoch_second_on_leap_day_and_the_last_second_of_a_year_stay_on_their_utc_day() -> None:
    leap = 1835481599  # 2028-02-29 23:59:59 UTC
    year_end = 1798761599  # 2026-12-31 23:59:59 UTC
    row = shape_invoice({"id": "in_T_LEAP", "created": leap, "status_transitions": {"paid_at": year_end}})
    assert row["created"].date().isoformat() == "2028-02-29" and row["created"].timestamp() == leap
    assert row["paid_at"].date().isoformat() == "2026-12-31" and row["paid_at"].timestamp() == year_end
    txn = shape_balance_transaction({"id": "txn_T_LEAP", "created": leap + 1})
    assert txn["created"] == leap + 1 and txn["created_at"].date().isoformat() == "2028-03-01"


@responses.activate
def test_a_non_json_success_body_fails_the_listing_instead_of_ending_it_empty() -> None:
    """A proxy's HTML page with HTTP 200 is not an empty account: the listing must raise."""
    responses.get(
        f"{API_BASE}/customers", body="<html>maintenance</html>", status=200, content_type="text/html"
    )
    with pytest.raises(ValueError):  # requests' JSONDecodeError is a ValueError
        list(_client().list("customers"))


@responses.activate
def test_the_access_error_never_carries_the_clients_key() -> None:
    body = json.dumps({"error": {"message": "Invalid API Key provided: rk_test_****alue", "type": "invalid"}})
    responses.get(f"{API_BASE}/customers", body=body, status=401, content_type="application/json")
    with pytest.raises(StripeAccessError) as raised:
        list(_client().list("customers"))
    assert KEY not in str(raised.value) and "rk_test_****alue" in str(raised.value)


@responses.activate
def test_a_callers_starting_after_resumes_the_listing_then_advances_with_each_page() -> None:
    url = f"{API_BASE}/customers"
    for ids, more in ((["cus_T3", "cus_T4"], True), (["cus_T5"], False)):
        page = {"object": "list", "has_more": more, "data": [{"id": i, "object": "customer"} for i in ids]}
        responses.get(url, body=json.dumps(page), status=200, content_type="application/json")
    rows = list(_client(page_limit=2).list("customers", {"starting_after": "cus_T2"}))
    assert [r["id"] for r in rows] == ["cus_T3", "cus_T4", "cus_T5"]
    cursors = [parse_qs(urlsplit(str(c.request.url)).query)["starting_after"] for c in responses.calls]
    assert cursors == [["cus_T2"], ["cus_T4"]]


def test_an_injected_session_gets_the_clients_timeout_on_every_request() -> None:
    seen: list[Any] = []

    class Session(requests.Session):
        def get(self, url: str | bytes, **kwargs: Any) -> requests.Response:  # type: ignore[override]
            seen.append(kwargs.get("timeout"))
            response = requests.Response()
            response.status_code = 200
            response._content = b'{"has_more": false, "data": [{"id": "cus_T6"}]}'
            return response

    client = StripeClient(KEY, session=Session(), timeout=7.5)
    assert [r["id"] for r in client.list("customers")] == ["cus_T6"]
    assert seen == [7.5]
