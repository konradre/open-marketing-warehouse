"""Edge cases of the generated ad platforms and web sources: one row per day and grain member (a restated day
replaced, never duplicated), currencies and Google's micros, Meta's pass-through rate columns, the campaign
keys shared across platforms, and lead submissions that point at ads and creatives that exist."""

from __future__ import annotations

from collections import Counter, defaultdict
from decimal import Decimal
from typing import Any

import pytest

from omw.eval.generate.campaigns import CAMPAIGNS, GOOGLE_EUR, LAUNCH, Day, money, parts
from omw.eval.generate.meta import _meta_raw
from omw.eval.generate.rng import Rng
from omw.eval.world import END, START, World
from omw.metrics.campaign_keys import slug

GRAIN_KEYS: dict[str, tuple[str, ...]] = {
    "meta_ads_campaigns": ("campaign_id", "date"),
    "meta_ads_age_gender": ("campaign_id", "date", "age", "gender"),
    "meta_ads_countries": ("campaign_id", "date", "country"),
    "meta_ads_placements": ("campaign_id", "date", "publisher_platform", "platform_position"),
    "meta_ads_ads": ("ad_id", "date"),
    "google_ads_campaigns": ("campaign_id", "date"),
    "google_ads_ad_groups": ("campaign_id", "ad_group_id", "date"),
    "google_ads_asset_groups": ("asset_group_id", "date"),
    "google_ads_search_terms": ("campaign_id", "ad_group_id", "search_term", "date"),
    "linkedin_ads_campaigns": ("campaign_id", "date"),
    "linkedin_ads_creatives": ("creative_id", "date"),
    "search_console_core": ("search_type", "date"),
    "search_console_queries": ("search_type", "query", "date"),
    "search_console_pages": ("search_type", "page", "date"),
    "search_console_query_page": ("search_type", "query", "page", "date"),
    "search_console_countries": ("search_type", "country", "date"),
    "search_console_devices": ("search_type", "device", "date"),
    "ga4_core": ("date",),
    "ga4_channels": ("channel_group", "date"),
    "ga4_campaigns": ("campaign", "source_name", "medium", "date"),
    "ga4_landing_pages": ("landing_page", "date"),
}
RAW_OF = {
    "meta_ads_campaigns": "meta_ads___insights_campaigns",
    "meta_ads_age_gender": "meta_ads___insights_age_gender",
    "meta_ads_countries": "meta_ads___insights_countries",
    "meta_ads_placements": "meta_ads___insights_placements",
    "meta_ads_ads": "meta_ads___insights_ads",
    "google_ads_campaigns": "google_ads___performance_campaigns",
    "google_ads_ad_groups": "google_ads___performance_ad_groups",
    "google_ads_asset_groups": "google_ads___performance_asset_groups",
    "google_ads_search_terms": "google_ads___performance_search_terms",
    "linkedin_ads_campaigns": "linkedin_ads___ad_analytics",
    "linkedin_ads_creatives": "linkedin_ads___ad_analytics_creatives",
}


def _duplicates(rows: list[dict[str, Any]], keys: tuple[str, ...]) -> list[tuple[Any, ...]]:
    counts = Counter(tuple(row[key] for key in keys) for row in rows)
    return [key for key, n in counts.items() if n > 1]


@pytest.mark.parametrize("table", sorted(GRAIN_KEYS))
def test_a_day_appears_once_per_grain_member_in_the_agents_view(world: World, table: str) -> None:
    assert world.tables[table] and _duplicates(world.tables[table], GRAIN_KEYS[table]) == []


def _raw_of(table: str) -> str:
    for source in ("search_console", "ga4"):
        if table.startswith(f"{source}_"):
            return f"{source}___" + table.removeprefix(f"{source}_")
    return RAW_OF[table]


@pytest.mark.parametrize("table", sorted(GRAIN_KEYS))
def test_a_day_is_loaded_once_per_grain_member_in_raw(world: World, table: str) -> None:
    """A restated day replaces its slice; dlt never leaves a second copy of it in ``raw``."""
    raw = world.raw[_raw_of(table)]
    assert len(raw) == len(world.tables[table])
    assert _duplicates(raw, GRAIN_KEYS[table]) == []


def test_a_google_ad_group_id_belongs_to_one_campaign(world: World) -> None:
    """Google ad group ids are unique across accounts. Two campaigns in two currencies that share an id make
    a filter on ``ad_group_id`` add dollars to euros."""
    owners: dict[str, set[str]] = defaultdict(set)
    for row in world.tables["google_ads_ad_groups"] + world.tables["google_ads_search_terms"]:
        owners[row["ad_group_id"]].add(row["campaign_id"])
    shared = {group: campaigns for group, campaigns in owners.items() if len(campaigns) > 1}
    assert shared == {}


@pytest.mark.parametrize(
    ("table", "column"),
    [
        ("google_ads_ad_groups", "ad_group_id"),
        ("google_ads_search_terms", "ad_group_id"),
        ("google_ads_asset_groups", "asset_group_id"),
    ],
)
def test_a_google_child_id_belongs_to_one_campaign_account_and_currency_in_raw_too(
    world: World, table: str, column: str
) -> None:
    """The raw tables carry the same ids as the agent's view, and no id spans two accounts or currencies."""
    for rows in (world.tables[table], world.raw[_raw_of(table)]):
        owners: dict[str, set[tuple[str, str, str]]] = defaultdict(set)
        for row in rows:
            owners[row[column]].add((row["campaign_id"], row["customer_id"], row["currency"]))
        assert rows and {k: v for k, v in owners.items() if len(v) > 1} == {}


def test_google_ad_group_and_asset_group_ids_never_collide(world: World) -> None:
    """An ad group id is never also an asset group id: a join on either id reaches one kind of child."""
    groups = {row["ad_group_id"] for row in world.tables["google_ads_ad_groups"]}
    assets = {row["asset_group_id"] for row in world.tables["google_ads_asset_groups"]}
    assert groups and assets and groups.isdisjoint(assets)


def test_every_search_term_ad_group_is_a_reported_ad_group_of_its_campaign(world: World) -> None:
    """A search term's ad group is one the ad group report carries, under the same campaign."""
    known = {(row["campaign_id"], row["ad_group_id"]) for row in world.tables["google_ads_ad_groups"]}
    terms = {(row["campaign_id"], row["ad_group_id"]) for row in world.tables["google_ads_search_terms"]}
    assert terms and terms <= known


def test_campaigns_sharing_trailing_digits_get_distinct_ad_group_ids(world: World) -> None:
    """The USD and EUR accounts number their campaigns alike (20010001 / 20020001); their ad groups differ."""
    by_campaign: dict[str, set[str]] = defaultdict(set)
    for row in world.tables["google_ads_ad_groups"]:
        by_campaign[row["campaign_id"]].add(row["ad_group_id"])
    for usd, eur in (("20010001", "20020001"), ("20010002", "20020002")):
        assert len(by_campaign[usd]) == 3 and len(by_campaign[eur]) == 3
        assert by_campaign[usd].isdisjoint(by_campaign[eur])


def test_meta_ad_set_and_ad_and_linkedin_creative_ids_belong_to_one_campaign(world: World) -> None:
    for table, column in (
        ("meta_ads___ad_sets", "id"),
        ("meta_ads___ads", "id"),
        ("linkedin_ads___creatives", "id"),
    ):
        ids = [row[column] for row in world.raw[table]]
        assert len(ids) == len(set(ids)), table


@pytest.mark.parametrize(
    ("parent", "child", "columns"),
    [
        ("meta_ads_campaigns", "meta_ads_age_gender", ("impressions", "clicks", "spend")),
        ("meta_ads_campaigns", "meta_ads_countries", ("impressions", "clicks", "spend")),
        ("meta_ads_campaigns", "meta_ads_placements", ("impressions", "clicks", "spend")),
        (
            "linkedin_ads_campaigns",
            "linkedin_ads_creatives",
            ("impressions", "clicks", "cost", "conversions"),
        ),
    ],
)
def test_every_additive_measure_of_a_breakdown_sums_to_its_campaign_day(
    world: World, parent: str, child: str, columns: tuple[str, ...]
) -> None:
    for column in columns:
        whole: dict[tuple[Any, ...], Decimal] = defaultdict(Decimal)
        part: dict[tuple[Any, ...], Decimal] = defaultdict(Decimal)
        for row in world.tables[parent]:
            whole[(row["campaign_id"], row["date"])] += Decimal(str(row[column]))
        for row in world.tables[child]:
            part[(row["campaign_id"], row["date"])] += Decimal(str(row[column]))
        assert part == whole, column


def test_google_ad_group_and_asset_group_conversions_sum_to_the_campaign(world: World) -> None:
    for column in ("impressions", "clicks", "conversions", "conversions_value"):
        whole: dict[tuple[Any, ...], float] = defaultdict(float)
        part: dict[tuple[Any, ...], float] = defaultdict(float)
        for row in world.tables["google_ads_campaigns"]:
            whole[(row["campaign_id"], row["date"])] += float(row[column])
        for table in ("google_ads_ad_groups", "google_ads_asset_groups"):
            for row in world.tables[table]:
                part[(row["campaign_id"], row["date"])] += float(row[column])
        assert part == pytest.approx(whole, abs=0.011), column


@pytest.mark.parametrize("child", ["ga4_channels", "ga4_campaigns", "ga4_landing_pages"])
def test_every_ga4_breakdown_sums_to_core_including_revenue_to_the_cent(world: World, child: str) -> None:
    core = {row["date"]: row for row in world.tables["ga4_core"]}
    sums: dict[Any, dict[str, Decimal]] = defaultdict(lambda: defaultdict(Decimal))
    for row in world.tables[child]:
        for column in (
            "sessions",
            "new_users",
            "engaged_sessions",
            "page_views",
            "key_events",
            "total_revenue",
        ):
            sums[row["date"]][column] += Decimal(str(row[column]))
    for day, totals in sums.items():
        for column, value in totals.items():
            assert value == Decimal(str(core[day][column])), (day, column)


def test_clicks_never_exceed_impressions_and_no_measure_is_negative(world: World) -> None:
    for table in GRAIN_KEYS:
        for row in world.tables[table]:
            if "impressions" in row:
                assert 0 <= row["clicks"] <= row["impressions"], table
            for column in ("spend", "cost", "conversions", "sessions", "total_revenue"):
                if column in row:
                    assert row[column] >= 0, (table, column)


def test_search_console_rows_carry_a_consistent_ctr_and_a_position_of_at_least_one(world: World) -> None:
    for report in ("core", "queries", "pages", "query_page", "countries", "devices"):
        for row in world.tables[f"search_console_{report}"]:
            expected = row["clicks"] / row["impressions"] if row["impressions"] else 0.0
            assert row["ctr"] == pytest.approx(expected), report
            assert row["position"] >= 1.0, report


# --- currencies and units -------------------------------------------------------------------------------


def test_every_ad_row_carries_its_campaigns_currency_and_only_the_eur_account_spends_euros(
    world: World,
) -> None:
    currency_of = {(c.source, c.campaign_id): c.currency for c in CAMPAIGNS}
    for table in (
        "meta_ads_campaigns",
        "google_ads_campaigns",
        "linkedin_ads_campaigns",
        "google_ads_search_terms",
    ):
        for row in world.tables[table]:
            assert row["currency"] == currency_of[(row["source"], row["campaign_id"])], table
    eur = {row["customer_id"] for row in world.tables["google_ads_campaigns"] if row["currency"] == "EUR"}
    assert eur == {GOOGLE_EUR}
    assert {row["currency"] for row in world.tables["meta_ads_campaigns"]} == {"USD"}


def test_google_raw_cost_is_whole_micros_of_the_view_cost_and_never_both(world: World) -> None:
    views = {(r["campaign_id"], r["date"]): r for r in world.tables["google_ads_campaigns"]}
    for raw in world.raw["google_ads___performance_campaigns"]:
        assert "cost" not in raw and isinstance(raw["cost_micros"], int)
        assert Decimal(raw["cost_micros"]) / 1_000_000 == views[(raw["campaign_id"], raw["date"])]["cost"]
        assert raw["cost_micros"] % 10_000 == 0  # micros of a whole number of cents


def test_google_budget_micros_match_the_campaign_lists_daily_budget(world: World) -> None:
    listed = {row["campaign_id"]: row["daily_budget"] for row in world.tables["google_ads_campaign_list"]}
    for raw in world.raw["google_ads___campaigns"]:
        assert Decimal(raw["budget_micros"]) / 1_000_000 == listed[raw["campaign_id"]]


def test_google_conversions_are_tenths_and_their_value_follows_the_accounts_currency(world: World) -> None:
    for row in world.tables["google_ads_campaigns"]:
        assert row["conversions"] * 10 == pytest.approx(round(row["conversions"] * 10))
        per = 80.0 if row["currency"] == "USD" else 72.0
        assert row["conversions_value"] == pytest.approx(round(row["conversions"] * per, 2))


def test_meta_spend_is_cents_and_its_budget_is_minor_units_in_raw(world: World) -> None:
    for row in world.tables["meta_ads_campaigns"]:
        assert row["spend"] == row["spend"].quantize(Decimal("0.01"))
    listed = {row["campaign_id"]: row["daily_budget"] for row in world.tables["meta_ads_campaign_list"]}
    for raw in world.raw["meta_ads___campaigns"]:
        assert Decimal(raw["daily_budget"]) / 100 == listed[raw["id"]]
    assert money(1) == Decimal("0.01") and money(0) == 0


def test_meta_raw_rate_columns_are_recomputed_from_the_counts(world: World) -> None:
    for raw in world.raw["meta_ads___insights_campaigns"]:
        impressions, clicks, spend = raw["impressions"], raw["clicks"], float(raw["spend"])
        assert raw["ctr"] == pytest.approx(100 * clicks / impressions)
        assert raw["cpm"] == pytest.approx(1000 * spend / impressions)
        assert raw["cpc"] == pytest.approx(spend / clicks)
        assert raw["frequency"] == pytest.approx(impressions / raw["reach"])
        assert raw["level"] == "campaign"
    assert {raw["level"] for raw in world.raw["meta_ads___insights_ads"]} == {"ad"}


def test_a_meta_row_with_no_delivery_gets_zero_rates_not_a_division_error() -> None:
    raw = _meta_raw({"impressions": 0, "clicks": 0, "reach": 0, "spend": Decimal(0)})
    assert (raw["ctr"], raw["cpc"], raw["cpm"], raw["frequency"]) == (0.0, 0.0, 0.0, 0.0)


def test_a_day_with_no_delivery_splits_into_zero_parts() -> None:
    zero = Day(0, 0, 0, 0)
    assert parts(Rng(1), zero, [0.5, 0.5], "k") == [zero, zero]


# --- campaign keys --------------------------------------------------------------------------------------


def test_every_campaign_not_mapped_by_hand_gets_its_key_from_the_slug_of_its_name() -> None:
    """The seed relies on the pipeline's own sync to derive keys from names; a key that is not the slug would
    silently split a campaign from its namesakes on other platforms."""
    for campaign in CAMPAIGNS:
        if campaign.manual_key:
            assert slug(campaign.name) != campaign.key, campaign.name  # else no manual row would be needed
        else:
            assert slug(campaign.name) == campaign.key, campaign.name


def test_manual_keys_are_exactly_the_hand_mapped_campaigns_and_shared_keys_span_platforms(
    world: World,
) -> None:
    assert [(row["source"], row["native_id"]) for row in world.manual_keys] == [
        (c.source, c.campaign_id) for c in CAMPAIGNS if c.manual_key
    ]
    platforms: dict[str, set[str]] = defaultdict(set)
    for (source, _), key in world.campaign_keys.items():
        platforms[key].add(source)
    assert platforms["widgets_prospecting"] == {"meta_ads", "google_ads", "linkedin_ads"}
    assert platforms["gadgets_launch"] == {"meta_ads", "google_ads", "linkedin_ads"}
    for table in ("meta_ads_campaigns", "google_ads_campaigns", "linkedin_ads_campaigns"):
        for row in world.tables[table]:
            assert (row["source"], row["campaign_id"]) in world.campaign_keys


def test_campaign_attribution_in_stripe_and_twenty_names_known_keys_only(world: World) -> None:
    known = set(world.campaign_keys.values()) | {"partner_referral", ""}
    for table in (
        "stripe_revenue",
        "stripe_subscriptions",
        "twenty_pipeline",
        "twenty_activity",
        "twenty_timeline",
    ):
        unknown = {row["campaign_key"] for row in world.tables[table]} - known
        assert unknown == set(), table


def test_a_euro_invoice_is_never_attributed_to_a_dollar_campaign(world: World) -> None:
    eur_keys = {c.key for c in CAMPAIGNS if c.currency == "EUR"} | {""}
    usd_keys = {c.key for c in CAMPAIGNS if c.currency == "USD"} | {"partner_referral", ""}
    for row in world.tables["stripe_revenue"]:
        assert row["campaign_key"] in (eur_keys if row["currency"] == "EUR" else usd_keys)


# --- dates, launches and leads --------------------------------------------------------------------------


def test_a_launch_campaign_has_no_rows_before_its_launch_on_any_platform(world: World) -> None:
    for table in ("meta_ads_campaigns", "google_ads_campaigns", "linkedin_ads_campaigns", "ga4_campaigns"):
        rows = world.tables[table]
        name = "campaign" if table == "ga4_campaigns" else "campaign_name"
        launch = [row["date"] for row in rows if "gadgets" in slug(row[name]) and "launch" in slug(row[name])]
        assert launch and min(launch) == LAUNCH, table
    for table in GRAIN_KEYS:
        assert all(START <= row["date"] <= END for row in world.tables[table]), table


def test_a_paused_meta_ad_has_no_insights_but_is_still_listed(world: World) -> None:
    paused = {row["id"] for row in world.raw["meta_ads___ads"] if row["status"] == "PAUSED"}
    assert paused and not paused & {row["ad_id"] for row in world.tables["meta_ads_ads"]}


def test_every_meta_lead_points_at_a_live_ad_of_its_campaign_on_a_day_it_delivered(world: World) -> None:
    ads = {row["id"]: row for row in world.raw["meta_ads___ads"]}
    delivered = {(row["campaign_id"], row["date"]) for row in world.tables["meta_ads_campaigns"]}
    leads = world.tables["meta_ads_leads"]
    assert leads and len({row["lead_id"] for row in leads}) == len(leads)
    for lead in leads:
        ad = ads[lead["ad_id"]]
        assert ad["status"] == "ACTIVE" and ad["campaign_id"] == lead["campaign_id"]
        assert ad["adset_id"] == lead["adset_id"] and ad["name"] == lead["ad_name"]
        assert (lead["campaign_id"], lead["date"]) in delivered
    for raw in world.raw["meta_ads___leads"]:
        assert raw["created_time"].date() == raw["date"]


def test_every_linkedin_lead_points_at_a_creative_of_its_campaign(world: World) -> None:
    creatives = {row["id"]: row["campaign_id"] for row in world.raw["linkedin_ads___creatives"]}
    leads = world.tables["linkedin_ads_leads"]
    assert leads and len({row["lead_id"] for row in leads}) == len(leads)
    assert all(creatives[lead["creative_id"]] == lead["campaign_id"] for lead in leads)
    for raw in world.raw["linkedin_ads___lead_form_responses"]:
        assert raw["submitted_at"].date() == raw["date"] and raw["form_urn"].endswith(raw["form_id"])
