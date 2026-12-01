"""Round-2 edge cases of row shaping: too few keys, large and fractional counts, tiny rates, and the
sort key every grain hands ClickHouse. Round 1 (``test_edge_grains.py``) covers coercion of whole
numbers, odd dimension text and bad dates."""

from __future__ import annotations

import json
from typing import Any

import pytest

from omw.sources.search_console.grains import GRAINS, MERGE_KEY, shape_row
from tests.unit.search_console.conftest import SITE


def _api_row(keys: list[str], **metrics: Any) -> dict[str, Any]:
    row: dict[str, Any] = {"keys": keys, "clicks": 0, "impressions": 0, "ctr": 0.0, "position": 0.0}
    row.update(metrics)
    return row


@pytest.mark.parametrize("grain", [g for g in GRAINS.values() if g.dimensions])
def test_too_few_keys_are_rejected_for_every_breakdown_grain(grain: Any) -> None:
    """A breakdown row that lost its dimension value would otherwise land as a ``core`` row in disguise."""
    with pytest.raises(ValueError):
        shape_row(grain, SITE, "web", _api_row(["2026-10-01"]))


def test_counts_above_two_to_the_53_stay_exact_through_json() -> None:
    """JSON integers parse to Python ints; ``int()`` keeps them exact (no detour through a float)."""
    big = 2**53 + 1
    api_row = json.loads(
        json.dumps({"keys": ["2026-10-01"], "clicks": big, "impressions": big + 2, "ctr": 0.5, "position": 1})
    )
    row = shape_row(GRAINS["core"], SITE, "web", api_row)
    assert row["clicks"] == big and row["impressions"] == big + 2


def test_tiny_and_exact_rates_keep_full_double_precision() -> None:
    row = shape_row(
        GRAINS["core"],
        SITE,
        "web",
        _api_row(["2026-10-01"], ctr=1.2345678901234567e-07, position=1.0000000001),
    )
    assert row["ctr"] == 1.2345678901234567e-07
    assert row["position"] == 1.0000000001


@pytest.mark.xfail(
    strict=True,
    reason="BUG: shape_row coerces clicks/impressions with int(), so a fractional count from the API "
    "(3.7) is silently truncated to 3 instead of being rejected or kept",
)
def test_a_fractional_count_is_not_silently_truncated() -> None:
    try:
        row = shape_row(GRAINS["core"], SITE, "web", _api_row(["2026-10-01"], clicks=3.7, impressions=10))
    except ValueError:
        return  # rejecting a malformed count is correct
    assert row["clicks"] == 3.7


def test_numeric_strings_are_parsed_not_kept_as_text() -> None:
    row = shape_row(
        GRAINS["devices"],
        SITE,
        "web",
        _api_row(["2026-10-01", "MOBILE"], clicks="12", impressions="340", ctr="0.035", position="7.5"),
    )
    assert (row["clicks"], row["impressions"], row["ctr"], row["position"]) == (12, 340, 0.035, 7.5)


def test_metric_missing_from_a_row_is_an_error_not_a_zero() -> None:
    api_row = _api_row(["2026-10-01"])
    del api_row["impressions"]
    with pytest.raises(KeyError):
        shape_row(GRAINS["core"], SITE, "web", api_row)


def test_extra_fields_on_the_api_row_are_dropped() -> None:
    row = shape_row(GRAINS["core"], SITE, "web", _api_row(["2026-10-01"], unexpected="x", keys2=["y"]))
    assert "unexpected" not in row and "keys2" not in row and "keys" not in row


def test_every_sort_key_leads_with_the_merge_key_and_names_each_dimension_once() -> None:
    """ClickHouse ``ORDER BY`` is the sort key: it must start with the replaced slice and identify a row."""
    for grain in GRAINS.values():
        assert grain.sort_key[: len(MERGE_KEY)] == MERGE_KEY, grain.name
        assert len(set(grain.sort_key)) == len(grain.sort_key), grain.name
        assert set(grain.sort_key) == {*MERGE_KEY, *grain.dimensions}, grain.name
        assert grain.api_dimensions[0] == "date" and "date" not in grain.dimensions, grain.name
