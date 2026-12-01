"""Stripe marts SQL, round 2: promises of SEMANTICS.md and the view comments that the text tests in
``tests/unit/test_ga4_stripe_sql.py`` do not pin."""

from __future__ import annotations

import re

from omw.pipelines.marts import SQL_DIR, statements

TEXT = (SQL_DIR / "50_stripe_marts.sql").read_text()
VIEWS = {
    re.search(r"CREATE OR REPLACE VIEW marts\.(\w+)", s).group(1): s  # type: ignore[union-attr]
    for s in statements(TEXT)
}


def _select(view: str) -> str:
    return VIEWS[view].split(" AS\nSELECT ", 1)[1]


def test_every_minor_unit_divisor_reads_the_loaded_lower_case_column_not_the_upper_case_alias() -> None:
    """Each view selects ``upper(x.currency) AS currency``; a bare ``currency`` in a divisor would resolve to
    that alias and match none of the lower-case lists, dividing JPY and KWD by 100."""
    divisors = re.findall(r"([\w.]*)currency IN \(", TEXT)
    assert len(divisors) == 5 * 2  # two lists in each of the five divisors
    assert all(prefix in ("i.", "s.", "b.") for prefix in divisors), divisors


def test_revenue_is_dated_by_the_payment_day_and_never_netted() -> None:
    """SEMANTICS: paid invoice amounts dated by payment day; refunds and voids are not netted."""
    select = _select("stripe_revenue")
    assert "toDate(i.paid_at) AS date" in select
    assert "i.amount_paid" in select and "amount_remaining" not in select and "voided_at" not in select
    assert "toDate(i.created)" not in select


def test_the_subscription_snapshot_keeps_every_status() -> None:
    """SEMANTICS: ``subscriptions`` counts the list in every status; a canceled row merged by the hourly run
    must stay visible, so the view filters nothing."""
    select = _select("stripe_subscriptions")
    assert " WHERE " not in select and "status" in select


def test_every_stripe_view_reads_only_the_raw_tables_the_source_loads() -> None:
    loaded = {"customers", "subscriptions", "invoices", "balance_transactions"}
    read = set(re.findall(r"raw\.stripe___(\w+)", TEXT))
    assert read <= loaded and {"invoices", "balance_transactions"} <= read
