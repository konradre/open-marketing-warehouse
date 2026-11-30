"""Micro-unit to currency conversion in the Google Ads marts, checked against ClickHouse's Decimal ranges.

No ClickHouse here: the conversions are read from the SQL text and their range computed from the documented
Decimal rule. ``toDecimalNN(x, S)`` reads ``x`` as whole units and holds ``|x| < 10^(P - S)``, with P = 9,
18, 38 or 76 for Decimal32/64/128/256; past that ClickHouse throws instead of returning a value.
"""

from __future__ import annotations

import re

import pytest

from omw.pipelines.marts import SQL_DIR

SQL = (SQL_DIR / "30_google_ads_marts.sql").read_text()
PRECISION = {"32": 9, "64": 18, "128": 38, "256": 76}
CAST = re.compile(r"toDecimal(32|64|128|256)\((\w*_micros), (\d+)\)")

# A campaign-day in a large-unit currency: 2 500 000 IDR (about 150 USD), 40 000 000 VND, 9 000 000 KRW.
LARGE_UNIT_DAYS_MICROS = {
    "IDR": 2_500_000 * 1_000_000,
    "VND": 40_000_000 * 1_000_000,
    "KRW": 9_000_000 * 1_000_000,
}


def _casts() -> list[tuple[str, int, int]]:
    return [(column, PRECISION[bits], int(scale)) for bits, column, scale in CAST.findall(SQL)]


def test_every_micros_column_is_converted() -> None:
    columns = {column for column, _, _ in _casts()}
    assert columns == {"cost_micros", "budget_micros"}
    assert len([c for c in _casts() if c[0] == "cost_micros"]) == 4  # campaigns, ad groups, terms, assets


def test_the_conversion_divides_by_one_million_into_the_scale_six() -> None:
    for statement in SQL.split(";"):
        for bits, column, scale in CAST.findall(statement):
            assert f"toDecimal{bits}({column}, {scale}) / 1000000" in statement
            assert int(scale) == 6


@pytest.mark.xfail(
    strict=True,
    reason="BUG: toDecimal64(micros, 6) overflows past 1e12 micros; a 1M+ IDR/VND/KRW day breaks the view",
)
@pytest.mark.parametrize("currency", sorted(LARGE_UNIT_DAYS_MICROS))
def test_a_large_unit_currency_day_converts_without_overflow(currency: str) -> None:
    """``cost`` is declared ``Decimal(18, 6)``: it holds amounts below 10^12 currency units. The intermediate
    cast of the raw micros must not be the narrower bound. Reading ``cost_micros`` as whole units with six
    decimals leaves room for only 10^12 micros (one million units), which one ordinary day of an Indonesian,
    Vietnamese or Korean account exceeds, and every query on the view then fails."""
    micros = LARGE_UNIT_DAYS_MICROS[currency]
    for column, precision, scale in _casts():
        assert micros < 10 ** (precision - scale), (column, currency, micros)
