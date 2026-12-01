"""Round 2 of campaign keys and request rules: the round-1 fixes (Unicode slugs, alias duplicates,
Meta's ``cost`` alias, the pages trap) against each other, a second identical sync, and a sync that fails
part way."""

from __future__ import annotations

import unicodedata
from datetime import UTC, datetime
from typing import Any

import pytest

from omw.metrics import Answer, Catalog, MetricRequest, Mood, Plan
from omw.metrics.campaign_keys import (
    CAMPAIGN_KEYS,
    Action,
    plan_campaign_keys,
    set_campaign_key,
    slug,
    sync_campaign_keys,
)
from omw.metrics.runner import plan_request
from omw.metrics.server import list_dimensions_payload
from tests.unit.checks.conftest import FakeWarehouse
from tests.unit.metrics.conftest import TODAY

NOW = datetime(2026, 10, 5, 6, 0, tzinfo=UTC)
JANUARY = {"start": "2026-01-01", "end": "2026-01-31"}
UNICODE_NAMES = ["Café Promo", "Распродажа — осень", "セール 2026", "Été / Hiver", "Ünïcödé--Ñame", "naïve_ß"]


@pytest.mark.parametrize("name", UNICODE_NAMES)
def test_a_name_typed_composed_or_decomposed_gets_one_key(name: str) -> None:
    """The slug docstring: ``é`` typed as one character or as ``e`` plus an accent gives one key."""
    composed, decomposed = unicodedata.normalize("NFC", name), unicodedata.normalize("NFD", name)
    assert slug(composed) == slug(decomposed) == slug(name.lower())
    if name.upper().lower() == name.lower():  # ß upper-cases to SS: lower() alone cannot bring it back
        assert slug(unicodedata.normalize("NFD", name.upper())) == slug(name)


@pytest.mark.parametrize("name", [*UNICODE_NAMES, "á̂b", "́lead", "x -́ y", "Q4–2026"])
def test_a_unicode_slug_is_stable_when_slugged_again(name: str) -> None:
    once = slug(name)
    assert slug(once) == once
    assert once == unicodedata.normalize("NFC", once)
    assert "__" not in once and once == once.strip("_")
    assert not once or not unicodedata.category(once[0]).startswith("M")  # a key never starts with a mark


def test_accents_keep_two_campaigns_apart_and_the_same_name_on_two_platforms_together() -> None:
    assert slug("Café") != slug("Cafe")
    warehouse = FakeWarehouse()
    warehouse.objects = {"raw.meta_ads___campaigns", "raw.google_ads___campaigns"}
    warehouse.when("origin = 'manual'", [])
    warehouse.when("FROM raw.meta_ads___campaigns", [["1", "Café Promo"], ["2", "Cafe Promo"]])
    warehouse.when("FROM raw.google_ads___campaigns", [["9", unicodedata.normalize("NFD", "CAFÉ promo")]])
    sync_campaign_keys(warehouse, now=NOW, ensure=False)
    keys = {(row[0], row[1]): row[2] for _, rows, _ in warehouse.inserted for row in rows}
    assert keys[("meta_ads", "1")] == keys[("google_ads", "9")] == "café_promo"
    assert keys[("meta_ads", "2")] == "cafe_promo"


def _unicode_warehouse(listed: list[list[Any]]) -> FakeWarehouse:
    warehouse = FakeWarehouse()
    warehouse.objects = {"raw.meta_ads___campaigns", CAMPAIGN_KEYS}
    warehouse.when("origin = 'manual'", [row[:2] for row in listed if row[4] == "manual"])
    warehouse.when(f"FROM {CAMPAIGN_KEYS} FINAL ORDER BY", listed)
    warehouse.when(
        "FROM raw.meta_ads___campaigns",
        [["1", unicodedata.normalize("NFD", "Café Promo")], ["2", "Распродажа"], ["3", "🔥🔥"]],
    )
    return warehouse


def test_a_second_sync_of_unchanged_unicode_names_is_planned_unchanged() -> None:
    """Idempotent across a run: what the first sync wrote, read back, is ``unchanged`` on the next plan, even
    for a name loaded decomposed (the key is NFC, the stored name is the name as loaded)."""
    first = _unicode_warehouse([])
    sync_campaign_keys(first, now=NOW, ensure=False)
    written = [row for _, rows, _ in first.inserted for row in rows]
    assert [row[2] for row in written] == ["café_promo", "распродажа"]
    listed = [row[:5] for row in written]
    plan = plan_campaign_keys(_unicode_warehouse(listed))
    assert [(p.native_id, p.action) for p in plan] == [
        ("1", Action.UNCHANGED),
        ("2", Action.UNCHANGED),
        ("3", Action.NO_KEY),
    ]
    second = _unicode_warehouse(listed)
    sync_campaign_keys(second, now=NOW, ensure=False)
    assert [row[:5] for _, rows, _ in second.inserted for row in rows] == listed


class _FailingInsert(FakeWarehouse):
    """Fails the insert of one source, as a lost connection part way through a sync would."""

    def __init__(self, failing: str) -> None:
        super().__init__()
        self.failing = failing

    def insert(self, table: str, data: list[list[Any]], column_names: list[str]) -> None:
        if data and data[0][0] == self.failing:
            raise ConnectionError("connection reset")
        super().insert(table, data, column_names)


def _three_platforms(warehouse: FakeWarehouse) -> FakeWarehouse:
    warehouse.objects = {
        "raw.meta_ads___campaigns",
        "raw.google_ads___campaigns",
        "raw.linkedin_ads___campaigns",
    }
    warehouse.when("origin = 'manual'", [["linkedin_ads", "800002"]])
    warehouse.when("FROM raw.meta_ads___campaigns", [["1", "Widgets - Prospecting"]])
    warehouse.when("FROM raw.google_ads___campaigns", [["20010001", "Widgets – Prospecting"]])
    warehouse.when("FROM raw.linkedin_ads___campaigns", [["800001", "Brand"], ["800002", "Brand"]])
    return warehouse


def test_a_sync_that_fails_part_way_is_resumed_by_running_it_again() -> None:
    """A failed insert stops the sync; the rows already written are a subset of a clean run's, and the rerun
    writes exactly a clean run's rows, the manual mapping still untouched."""
    clean = _three_platforms(FakeWarehouse())
    assert sync_campaign_keys(clean, now=NOW, ensure=False) == {
        "meta_ads": 1,
        "google_ads": 1,
        "linkedin_ads": 1,
    }
    clean_rows = [row for _, rows, _ in clean.inserted for row in rows]

    broken = _three_platforms(_FailingInsert("google_ads"))
    with pytest.raises(ConnectionError):
        sync_campaign_keys(broken, now=NOW, ensure=False)
    partial = [row for _, rows, _ in broken.inserted for row in rows]
    assert partial and all(row in clean_rows for row in partial)

    rerun = _three_platforms(FakeWarehouse())
    sync_campaign_keys(rerun, now=NOW, ensure=False)
    assert [row for _, rows, _ in rerun.inserted for row in rows] == clean_rows
    assert not any(row[:2] == ["linkedin_ads", "800002"] for row in clean_rows)
    assert {row[2] for row in clean_rows if row[0] != "linkedin_ads"} == {"widgets_prospecting"}


def test_a_manual_key_keeps_its_text_as_typed() -> None:
    """A hand-set key is the operator's: it is stored as given, never slugged or trimmed into another key."""
    warehouse = FakeWarehouse()
    set_campaign_key(warehouse, "meta_ads", "1", "Café_Q4", "Café Promo")
    ((table, rows, columns),) = warehouse.inserted
    assert table == CAMPAIGN_KEYS and rows[0][:5] == ["meta_ads", "1", "Café_Q4", "Café Promo", "manual"]
    assert rows[0][5].tzinfo is not None and columns[-1] == "updated_at"


def _plan(catalog: Catalog, **request: Any) -> Plan | Answer:
    return plan_request(catalog, MetricRequest.model_validate(request), TODAY)


@pytest.mark.parametrize(
    "metrics",
    [
        ["spend", "no_such_metric"],
        ["no_such_metric", "spend"],
        ["spend", "meta_spend", "ad_spend_meta"],
        ["meta_spend", "cost", "ad_spend_meta"],
        ["cost", "ad_spend", "total_spend"],
    ],
)
def test_a_refusal_wins_over_a_question_back_wherever_the_ambiguous_name_sits(
    catalog: Catalog, metrics: list[str]
) -> None:
    """rules.resolve_metrics: refusals first (an unknown name, a metric named twice through an alias), then
    the question back, whatever the order of the names."""
    planned = _plan(catalog, metrics=metrics, filters={"currency": "USD"}, time_range=JANUARY)
    assert isinstance(planned, Answer) and planned.mood is Mood.REFUSE, planned


def test_an_ambiguous_name_beside_one_of_its_meanings_is_still_asked_back(catalog: Catalog) -> None:
    planned = _plan(catalog, metrics=["meta_spend", "cost"], filters={"currency": "USD"}, time_range=JANUARY)
    assert isinstance(planned, Answer) and planned.mood is Mood.CLARIFY
    assert {c["name"] for c in planned.candidates} == {"meta_spend", "google_spend", "linkedin_spend"}


def test_the_cost_alias_answers_like_spend_once_a_platform_is_named(catalog: Catalog) -> None:
    """Meta's ``cost`` alias does not make ``cost`` a Meta name: each platform's own name still answers."""
    assert set(catalog.resolve("cost")) == set(catalog.resolve("spend"))
    for metric in catalog.resolve("cost"):
        planned = _plan(catalog, metrics=[metric], dimensions=["date", "currency"], time_range=JANUARY)
        assert isinstance(planned, Plan), metric


@pytest.mark.parametrize(
    ("report", "metric", "dimension"),
    [
        ("search_console.pages", "page_clicks", "page"),
        ("search_console.queries", "query_clicks", "query"),
        ("search_console.query_page", "search_query_page_clicks", "page"),
    ],
)
def test_every_breakdown_that_undercounts_core_says_so_in_answers_and_listings(
    catalog: Catalog, report: str, metric: str, dimension: str
) -> None:
    """SEMANTICS: the query, page and query-and-page grains undercount core. The trap travels with the
    numbers and is listed by list_dimensions, where the agent reads it before asking."""
    planned = _plan(catalog, metrics=[metric], dimensions=[dimension], time_range=JANUARY)
    assert isinstance(planned, Plan)
    assert any(c.startswith(f"{report}: ") and "lower than core" in c for c in planned.caveats), (
        planned.caveats
    )
    listed = {r["report"]: r for r in list_dimensions_payload(catalog)["reports"]}
    assert any("lower than core" in trap for trap in listed[report]["traps"])


@pytest.mark.parametrize(
    "report", ["search_console.devices", "search_console.countries", "search_console.core"]
)
def test_grains_that_sum_to_core_carry_no_undercount_trap(catalog: Catalog, report: str) -> None:
    assert not any("lower than core" in trap for trap in catalog.reports[report].traps)
