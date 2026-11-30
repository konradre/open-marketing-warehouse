"""Edge cases of the derived arithmetic (every division guarded) and of the campaign key slugs."""

from __future__ import annotations

import re

import pytest

from omw.metrics import Catalog
from omw.metrics.arithmetic import derived_sql, guard_divisions, output_select
from omw.metrics.campaign_keys import (
    CAMPAIGN_KEYS,
    Action,
    list_campaign_keys,
    plan_campaign_keys,
    set_campaign_key,
    slug,
    sync_campaign_keys,
)
from tests.unit.checks.conftest import FakeWarehouse


@pytest.mark.parametrize(
    ("expression", "guarded"),
    [
        ("a + b", "a + b"),
        ("a / b", "a / nullIf(b, 0)"),
        ("a/b", "a/ nullIf(b, 0)"),
        ("a /   b", "a / nullIf(b, 0)"),
        ("a / (b + c)", "a / nullIf((b + c), 0)"),
        ("a / ((b + c) * d)", "a / nullIf(((b + c) * d), 0)"),
        ("a / toFloat64(b)", "a / nullIf(toFloat64(b), 0)"),
        ("a / f(g(b), c) + 1", "a / nullIf(f(g(b), c), 0) + 1"),
        ("(a + b) / c / d", "(a + b) / nullIf(c, 0) / nullIf(d, 0)"),
        ("a / 100", "a / nullIf(100, 0)"),
        ("a / t.b", "a / nullIf(t.b, 0)"),
    ],
)
def test_every_divisor_is_guarded_against_zero(expression: str, guarded: str) -> None:
    assert guard_divisions(expression) == guarded


def test_every_division_of_every_derived_measure_is_guarded(catalog: Catalog) -> None:
    """``roas`` where nothing was spent is NULL, never a division error, nested derived measures included."""
    for name in catalog.derived:
        sql = derived_sql(catalog, name)
        assert sql.count("/") == sql.count("/ nullIf("), (name, sql)
        assert sql.count("(") == sql.count(")"), (name, sql)
        for operand in catalog.base_metrics(name):
            assert f"toFloat64({operand.name})" in sql, (name, sql)
        assert not re.search(r"toFloat64\(toFloat64", sql), sql


def test_output_columns_keep_the_requested_order(catalog: Catalog) -> None:
    select = output_select(catalog, ["roas", "revenue", "ad_spend"])
    assert select[1] == "revenue"
    assert select[0].endswith(" AS roas") and select[2].endswith(" AS ad_spend")


@pytest.mark.parametrize(
    "name",
    ["Widgets - Prospecting", "  A  B  ", "Q4_2026", "2026", "a", "UPPER lower 123", "x--y__z"],
)
def test_a_slug_is_stable_when_slugged_again(name: str) -> None:
    once = slug(name)
    assert slug(once) == once
    assert once == once.strip("_") and "__" not in once and once == once.lower()


@pytest.mark.parametrize(("name", "expected"), [("2026", "2026"), ("\t\n", ""), ("A&B", "a_b"), ("_x_", "x")])
def test_slug_of_digits_whitespace_and_punctuation(name: str, expected: str) -> None:
    assert slug(name) == expected


@pytest.mark.xfail(
    strict=True, reason="BUG: campaign_keys.py slug keeps ASCII only; non-ASCII letters are dropped"
)
@pytest.mark.parametrize(
    "name",
    ["Распродажа", "セール", "Café Promo", "Promo Été"],
)
def test_a_name_with_letters_always_gets_a_key_that_keeps_them(name: str) -> None:
    """The module docstring: runs of anything but *letters* and digits collapse to an underscore; ``no_key``
    is only for a name with no letter or digit. A Cyrillic or accented name has letters: it must get a key,
    and ``Café`` must not collapse onto ``Caf`` (two campaigns would share one key and their spend)."""
    key = slug(name)
    assert key, name
    assert key != slug(name.encode("ascii", "ignore").decode()), (name, key)


def test_blank_and_null_names_get_no_key_and_no_row() -> None:
    warehouse = FakeWarehouse()
    warehouse.objects = {"raw.meta_ads___campaigns"}
    warehouse.when("origin = 'manual'", [])
    warehouse.when("FROM raw.meta_ads___campaigns", [["1", "   "], ["2", None], ["3", "Ok"]])
    written = sync_campaign_keys(warehouse, ensure=False)
    assert written == {"meta_ads": 1}
    assert [row[:3] for _, rows, _ in warehouse.inserted for row in rows] == [["meta_ads", "3", "ok"]]
    plan = plan_campaign_keys(warehouse)
    assert [(p.native_id, p.action) for p in plan] == [
        ("1", Action.NO_KEY),
        ("2", Action.NO_KEY),
        ("3", Action.ADD),
    ]


def test_a_rerun_of_the_sync_writes_the_same_rows() -> None:
    """Idempotent: the same campaigns give the same keys on every run (the table replaces on merge)."""
    runs = []
    for _ in range(2):
        warehouse = FakeWarehouse()
        warehouse.objects = {"raw.linkedin_ads___campaigns"}
        warehouse.when("origin = 'manual'", [])
        warehouse.when("FROM raw.linkedin_ads___campaigns", [["800001", "Brand"], ["800002", "Brand"]])
        sync_campaign_keys(warehouse, ensure=False)
        runs.append([row[:5] for _, rows, _ in warehouse.inserted for row in rows])
    assert (
        runs[0]
        == runs[1]
        == [
            ["linkedin_ads", "800001", "brand", "Brand", "derived"],
            ["linkedin_ads", "800002", "brand", "Brand", "derived"],
        ]
    )


@pytest.mark.parametrize("key", ["", "   ", "\t"])
def test_a_manual_key_must_not_be_blank(key: str) -> None:
    warehouse = FakeWarehouse()
    with pytest.raises(ValueError, match="must not be empty"):
        set_campaign_key(warehouse, "meta_ads", "1", key)
    assert warehouse.inserted == []


@pytest.mark.xfail(
    strict=True, reason="BUG: campaign_keys.py list_campaign_keys pastes --source into SQL unquoted"
)
def test_a_source_name_with_a_quote_cannot_change_the_listing_query() -> None:
    warehouse = FakeWarehouse()
    warehouse.when(f"FROM {CAMPAIGN_KEYS} FINAL", [])
    try:
        list_campaign_keys(warehouse, "meta_ads' OR source != '")
    except ValueError:
        return  # refusing an unknown source is fine
    (sql,) = warehouse.queries
    assert "OR source != ''" not in sql and "source = 'meta_ads\\' OR source != \\''" in sql
