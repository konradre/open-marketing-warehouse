"""The ``raw`` column lists the seed creates: parsed column for column (nested types included), no dlt
bookkeeping, instants in UTC, money in a stated currency and unit, and every report row keyed by source,
report, date and account."""

from __future__ import annotations

import re

import pytest

from omw.eval.raw_schema import RAW_TABLES, columns, source_of

SOURCES = {"meta_ads", "google_ads", "ga4", "search_console", "linkedin_ads", "twenty", "stripe"}
ACCOUNT_KEYS = {"account_id", "customer_id", "property_id", "site_url"}
TYPE = re.compile(
    r"^(String|Bool|Date|Int64|Float64|Decimal\(38, 9\)|DateTime64\(6, 'UTC'\)"
    r"|Nullable\((String|DateTime64\(6, 'UTC'\))\))$"
)
MONEY = {"spend", "cost", "cost_micros", "budget_micros", "amount", "amount_due", "amount_paid",
         "amount_remaining", "subtotal", "total", "fee", "net", "unit_amount", "daily_budget",
         "total_budget", "unit_cost", "annual_recurring_revenue"}  # fmt: skip

# Meta's campaign and ad set budgets are text in the account's minor unit; the currency is on insights.
MONEY_TABLES = sorted(
    t
    for t in RAW_TABLES
    if dict(columns(t)).keys() & MONEY and not (source_of(t) == "meta_ads" and "date" not in dict(columns(t)))
)


def test_nested_types_stay_one_column() -> None:
    meta = dict(columns("meta_ads___ad_sets"))
    assert meta["start_time"] == "Nullable(DateTime64(6, 'UTC'))"
    assert meta["updated_time"] == "Nullable(DateTime64(6, 'UTC'))"
    linkedin = columns("linkedin_ads___campaign_groups")
    assert linkedin[-1] == ("modified_at", "DateTime64(6, 'UTC')")  # split over two source lines
    assert dict(linkedin)["total_budget"] == "Decimal(38, 9)"


def test_a_single_column_table_parses() -> None:
    assert columns("twenty___sync_windows") == [("mode", "String"), ("loaded_at", "DateTime64(6, 'UTC')")]


@pytest.mark.parametrize("table", sorted(RAW_TABLES))
def test_every_column_has_a_name_a_known_type_and_no_dlt_bookkeeping(table: str) -> None:
    parsed = columns(table)
    names = [name for name, _ in parsed]
    assert len(names) == len(set(names)), f"{table} repeats a column"
    for name, kind in parsed:
        assert re.fullmatch(r"[a-z][a-z0-9_]*", name), f"{table}.{name}"
        assert not name.startswith("_dlt"), f"{table}.{name} is dlt's own column"
        assert TYPE.match(kind), f"{table}.{name} has type {kind!r}"


@pytest.mark.parametrize("table", sorted(RAW_TABLES))
def test_every_instant_is_utc(table: str) -> None:
    for name, kind in columns(table):
        if "DateTime" in kind:
            assert "'UTC'" in kind, f"{table}.{name} is an instant without a time zone"


@pytest.mark.parametrize("table", sorted(RAW_TABLES))
def test_every_table_belongs_to_one_of_the_seven_sources(table: str) -> None:
    assert source_of(table) in SOURCES and "___" in table


def test_source_of_a_name_without_a_separator_is_the_whole_name() -> None:
    assert source_of("stripe") == "stripe" and source_of("meta_ads___insights___x") == "meta_ads"


def test_an_unknown_table_is_an_error() -> None:
    with pytest.raises(KeyError):
        columns("meta_ads___nope")


@pytest.mark.parametrize("table", sorted(t for t in RAW_TABLES if "report" in dict(columns(t))))
def test_every_report_row_carries_source_report_date_and_its_account(table: str) -> None:
    names = dict(columns(table))
    assert {"source", "report"} <= names.keys()
    assert names.get("date") == "Date", f"{table} has no Date column"
    assert names.keys() & ACCOUNT_KEYS, f"{table} has no account key"


@pytest.mark.parametrize("table", MONEY_TABLES)
def test_money_carries_its_currency_and_a_fixed_unit(table: str) -> None:
    names = dict(columns(table))
    assert "currency" in names, f"{table} holds money without a currency"
    for name in names.keys() & MONEY:
        if name.endswith("_micros"):
            assert names[name] == "Int64", f"{table}.{name}: micros are whole numbers"
        elif source_of(table) == "stripe":
            assert names[name] == "Int64", f"{table}.{name}: Stripe amounts are minor units"
        else:
            assert names[name] == "Decimal(38, 9)", f"{table}.{name}: money is never a float"


def test_each_source_records_its_sync_windows() -> None:
    for source in SOURCES:
        assert f"{source}___sync_windows" in RAW_TABLES, source
        assert "loaded_at" in dict(columns(f"{source}___sync_windows"))
