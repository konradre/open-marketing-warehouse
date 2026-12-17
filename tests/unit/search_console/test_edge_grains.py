"""Edge cases of shaping one API row into one warehouse row: numeric coercion, the property-day date and
odd dimension values kept verbatim."""

from __future__ import annotations

from datetime import date
from typing import Any

import pytest

from omw.sources.search_console.grains import GRAINS, METRICS, column_hints, shape_row
from tests.unit.search_console.conftest import SITE


def _api_row(keys: list[str], **metrics: Any) -> dict[str, Any]:
    row: dict[str, Any] = {"keys": keys, "clicks": 0, "impressions": 0, "ctr": 0, "position": 0}
    row.update(metrics)
    return row


def test_date_is_the_property_day_as_a_plain_date() -> None:
    """``date`` is the day the property reports, never an instant shifted through a timezone."""
    row = shape_row(GRAINS["core"], SITE, "web", _api_row(["2026-03-29"]))
    assert type(row["date"]) is date
    assert row["date"] == date(2026, 3, 29)


def test_json_doubles_for_counts_become_ints_and_int_rates_become_floats() -> None:
    """The API sends every metric as a JSON number; counts may arrive as ``3.0`` and rates as ``0``/``1``."""
    row = shape_row(
        GRAINS["core"],
        SITE,
        "web",
        _api_row(["2026-10-01"], clicks=3.0, impressions=1200.0, ctr=0, position=1),
    )
    assert row["clicks"] == 3 and type(row["clicks"]) is int
    assert row["impressions"] == 1200 and type(row["impressions"]) is int
    assert row["ctr"] == 0.0 and type(row["ctr"]) is float
    assert row["position"] == 1.0 and type(row["position"]) is float


def test_ctr_stays_a_fraction_and_keeps_its_precision() -> None:
    row = shape_row(GRAINS["core"], SITE, "web", _api_row(["2026-10-02"], ctr=0.051923, position=12.1))
    assert row["ctr"] == 0.051923  # a fraction of impressions, not a percentage
    assert row["position"] == 12.1


def test_zero_impression_day_keeps_zero_metrics() -> None:
    row = shape_row(GRAINS["core"], SITE, "image", _api_row(["2026-10-01"]))
    assert {m: row[m] for m in METRICS} == {"clicks": 0, "impressions": 0, "ctr": 0.0, "position": 0.0}
    assert row["search_type"] == "image"


@pytest.mark.parametrize(
    "query",
    ["Größe widgets", "widgets 🚀", "  leading and trailing  ", "a'b;c", "x" * 2000, "UPPER lower"],
)
def test_odd_query_text_is_kept_verbatim(query: str) -> None:
    row = shape_row(GRAINS["queries"], SITE, "web", _api_row(["2026-10-01", query], clicks=1))
    assert row["query"] == query


def test_page_url_with_query_string_and_fragment_is_kept_verbatim() -> None:
    page = "https://example.test/p?utm_source=x&b=2#top"
    row = shape_row(GRAINS["query_page"], SITE, "web", _api_row(["2026-10-01", "widgets", page]))
    assert row["query"] == "widgets" and row["page"] == page


def test_too_many_keys_are_rejected() -> None:
    with pytest.raises(ValueError):
        shape_row(GRAINS["core"], SITE, "web", _api_row(["2026-10-01", "extra"]))


@pytest.mark.parametrize("key", ["2026-13-01", "01/10/2026", ""])
def test_unparseable_date_key_is_rejected(key: str) -> None:
    with pytest.raises(ValueError):
        shape_row(GRAINS["core"], SITE, "web", _api_row([key]))


def test_row_columns_match_hints_for_every_grain() -> None:
    for grain in GRAINS.values():
        keys = ["2026-10-01", *(f"v-{d}" for d in grain.dimensions)]
        row = shape_row(grain, SITE, "web", _api_row(keys))
        assert list(row) == list(column_hints(grain))
        assert all(value is not None for value in row.values())
