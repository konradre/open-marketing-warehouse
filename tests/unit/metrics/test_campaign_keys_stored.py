"""A stored campaign key survives a change of the slug rule (T21).

Until T19 the slug kept ASCII letters only: ``Café Promo`` was stored as ``caf_promo``, and Stripe or Twenty
metadata was tagged with that form. Today's slug is ``café_promo``. Re-deriving the stored key would leave
that revenue and pipeline joined to no spend, so a sync keeps the stored key while the campaign keeps its
name, and gives it to every campaign of that name.
"""

from __future__ import annotations

import unicodedata
from datetime import datetime

from omw.metrics.campaign_keys import (
    CAMPAIGN_KEYS,
    WRITTEN,
    Action,
    PlannedKey,
    plan_campaign_keys,
    slug,
    stored_rule_keys,
    sync_campaign_keys,
)
from tests.unit.checks.conftest import FakeWarehouse

NOW = datetime(2026, 10, 5, 4, 0)


def _warehouse(stored: list[list[str]], meta: list[list[str]], google: list[list[str]]) -> FakeWarehouse:
    warehouse = FakeWarehouse()
    warehouse.objects = {"raw.meta_ads___campaigns", "raw.google_ads___campaigns", CAMPAIGN_KEYS}
    warehouse.when("WHERE origin = 'manual'", [[row[0], row[1]] for row in stored if row[4] == "manual"])
    warehouse.when("FROM marts.campaign_keys FINAL ORDER BY", stored)
    warehouse.when("FROM raw.meta_ads___campaigns", meta)
    warehouse.when("FROM raw.google_ads___campaigns", google)
    return warehouse


def _written(warehouse: FakeWarehouse) -> dict[tuple[str, str], str]:
    sync_campaign_keys(warehouse, now=NOW, ensure=False)
    return {(row[0], row[1]): row[2] for _, rows, _ in warehouse.inserted for row in rows}


def test_the_rule_changed_for_letters_outside_ascii() -> None:
    assert slug("Café Promo") == "café_promo"  # stored before T19 as caf_promo


def test_a_key_stored_under_the_ascii_rule_is_kept_while_the_name_is() -> None:
    stored = [["meta_ads", "1", "caf_promo", "Café Promo", "derived"]]
    warehouse = _warehouse(stored, [["1", "Café Promo"]], [])
    assert _written(warehouse) == {("meta_ads", "1"): "caf_promo"}
    plan = plan_campaign_keys(_warehouse(stored, [["1", "Café Promo"]], []))
    assert plan == [PlannedKey("meta_ads", "1", "Café Promo", "caf_promo", "caf_promo", Action.UNCHANGED)]


def test_a_new_campaign_of_that_name_shares_the_stored_key() -> None:
    """Google gains a campaign named like the Meta one: both keep joining the same Stripe revenue."""
    stored = [["meta_ads", "1", "caf_promo", "Café Promo", "derived"]]
    meta, google = [["1", "Café Promo"]], [["20010001", "CAFÉ - Promo"]]
    assert _written(_warehouse(stored, meta, google)) == {
        ("meta_ads", "1"): "caf_promo",
        ("google_ads", "20010001"): "caf_promo",
    }
    plan = plan_campaign_keys(_warehouse(stored, meta, google))
    assert [(p.native_id, p.campaign_key, p.action) for p in plan] == [
        ("1", "caf_promo", Action.UNCHANGED),
        ("20010001", "caf_promo", Action.ADD),
    ]


def test_a_fresh_mapping_uses_the_slug_of_any_script() -> None:
    meta = [["1", "Café Promo"], ["2", "Распродажа"], ["3", "Widgets - Prospecting"]]
    assert _written(_warehouse([], meta, [])) == {
        ("meta_ads", "1"): "café_promo",
        ("meta_ads", "2"): "распродажа",
        ("meta_ads", "3"): "widgets_prospecting",
    }


def test_a_renamed_campaign_takes_the_slug_of_its_new_name() -> None:
    stored = [["meta_ads", "1", "caf_promo", "Café Promo", "derived"]]
    warehouse = _warehouse(stored, [["1", "Café Promo d'été"]], [])
    assert _written(warehouse) == {("meta_ads", "1"): "café_promo_d_été"}
    plan = plan_campaign_keys(_warehouse(stored, [["1", "Café Promo d'été"]], []))
    assert plan[0].action is Action.CHANGE and plan[0].current_key == "caf_promo"


def test_a_manual_key_is_never_shared_with_other_campaigns() -> None:
    """A key set by hand belongs to its campaign: a same-named campaign elsewhere still gets the slug."""
    stored = [["meta_ads", "1", "summer_cafe", "Café Promo", "manual"]]
    meta, google = [["1", "Café Promo"]], [["20010001", "Café Promo"]]
    assert _written(_warehouse(stored, meta, google)) == {("google_ads", "20010001"): "café_promo"}


def test_two_stored_forms_of_one_name_settle_on_one_key() -> None:
    """``Café`` typed as one character or as ``e`` plus an accent slugged to ``caf`` and ``cafe``."""
    stored = [
        ["meta_ads", "1", "cafe_promo", "Café Promo", "derived"],
        ["meta_ads", "2", "caf_promo", "Café Promo", "derived"],
    ]
    assert stored_rule_keys({(r[0], r[1]): (r[2], r[3], r[4]) for r in stored}) == {"café_promo": "caf_promo"}
    # Each stored campaign keeps its own key; a new one takes the agreed one.
    written = _written(_warehouse(stored, [["1", "Café Promo"], ["2", "Café Promo"]], [["7", "Café Promo"]]))
    assert written == {
        ("meta_ads", "1"): "cafe_promo",
        ("meta_ads", "2"): "caf_promo",
        ("google_ads", "7"): "caf_promo",
    }


def test_the_plan_and_the_sync_agree_on_stored_keys() -> None:
    stored = [["meta_ads", "1", "caf_promo", "Café Promo", "derived"]]
    meta, google = [["1", "Café Promo"], ["2", "Été"]], [["20010001", "Café Promo"]]
    plan = plan_campaign_keys(_warehouse(stored, meta, google))
    planned = {(p.source, p.native_id): p.campaign_key for p in plan if p.action in WRITTEN}
    assert planned == _written(_warehouse(stored, meta, google))


def test_an_old_collision_of_two_names_is_kept_by_its_rows_but_given_to_no_new_campaign() -> None:
    """Under the ASCII rule ``Promo ü`` and ``Promo`` both slugged to ``promo``. The stored Meta row keeps it
    (its name has not changed), but a new ``Promo ü`` gets today's slug: ``promo`` is Google's ``Promo``."""
    stored = [
        ["meta_ads", "1", "promo", "Promo ü", "derived"],
        ["google_ads", "9", "promo", "Promo", "derived"],
    ]
    meta, google = [["1", "Promo ü"], ["5", "Promo ü"]], [["9", "Promo"]]
    assert _written(_warehouse(stored, meta, google)) == {
        ("meta_ads", "1"): "promo",
        ("meta_ads", "5"): "promo_ü",
        ("google_ads", "9"): "promo",
    }


def test_a_name_changed_only_in_case_spacing_or_unicode_form_keeps_its_row_key() -> None:
    """``Café Promo`` written once in NFD and once in NFC: two stored forms for one slug. A campaign whose
    name changes only in case, spacing or Unicode form has kept its name and keeps its own key."""
    nfd = unicodedata.normalize("NFD", "Café Promo")
    stored = [
        ["meta_ads", "1", "cafe_promo", nfd, "derived"],
        ["meta_ads", "2", "caf_promo", "Café Promo", "derived"],
    ]
    written = _written(_warehouse(stored, [["1", "café promo "], ["2", "Café Promo"]], []))
    assert written == {("meta_ads", "1"): "cafe_promo", ("meta_ads", "2"): "caf_promo"}
