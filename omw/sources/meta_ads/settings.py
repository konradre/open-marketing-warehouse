"""Field lists and column hints for the Meta Ads source."""

from __future__ import annotations

from typing import Literal

from dlt.common.schema.typing import TColumnSchema

from omw.sources.search_console.grains import column

InsightsLevel = Literal["campaign", "ad"]

ENTITY_COMMON_FIELDS = (
    "id",
    "account_id",
    "name",
    "status",
    "effective_status",
    "created_time",
    "updated_time",
)

CAMPAIGN_FIELDS = (
    *ENTITY_COMMON_FIELDS,
    "objective",
    "start_time",
    "stop_time",
    "daily_budget",
    "lifetime_budget",
    "buying_type",
)
ADSET_FIELDS = (
    *ENTITY_COMMON_FIELDS,
    "campaign_id",
    "start_time",
    "end_time",
    "daily_budget",
    "lifetime_budget",
    "optimization_goal",
    "billing_event",
    "bid_strategy",
    "bid_amount",
)
AD_FIELDS = (*ENTITY_COMMON_FIELDS, "adset_id", "campaign_id", "creative")

ENTITY_RESOURCES: dict[str, tuple[str, tuple[str, ...]]] = {
    # resource name -> (AdAccount method, fields)
    "campaigns": ("get_campaigns", CAMPAIGN_FIELDS),
    "ad_sets": ("get_ad_sets", ADSET_FIELDS),
    "ads": ("get_ads", AD_FIELDS),
}

ENTITY_TEXT_DEFAULTS: dict[str, tuple[str, ...]] = {
    # Fields Meta omits when unset. They get an empty string so the raw column always exists for the
    # entity marts views (budgets and bids are strings in minor currency units).
    "campaigns": ("objective", "buying_type", "daily_budget", "lifetime_budget"),
    "ad_sets": (
        "campaign_id",
        "optimization_goal",
        "billing_event",
        "bid_strategy",
        "bid_amount",
        "daily_budget",
        "lifetime_budget",
    ),
    "ads": ("adset_id", "campaign_id"),
}
ENTITY_OPTIONAL_TIMES: dict[str, tuple[str, ...]] = {
    # Schedules Meta omits when open-ended: nullable timestamps, so the column exists without a value.
    "campaigns": ("start_time", "stop_time"),
    "ad_sets": ("start_time", "end_time"),
    "ads": (),
}


def entity_columns(name: str) -> dict[str, TColumnSchema]:
    hints: dict[str, TColumnSchema] = {
        "id": column("text"),
        "account_id": column("text"),
        "name": column("text"),
        "status": column("text"),
        "effective_status": column("text"),
    }
    for field in ENTITY_TEXT_DEFAULTS[name]:
        hints[field] = column("text")
    for field in ENTITY_OPTIONAL_TIMES[name]:
        hints[field] = {"data_type": "timestamp", "nullable": True}
    return hints


CAMPAIGN_STATUSES = ("ACTIVE", "PAUSED", "IN_PROCESS", "WITH_ISSUES", "ARCHIVED", "DELETED")
AD_STATUSES = (
    *CAMPAIGN_STATUSES,
    "CAMPAIGN_PAUSED",
    "ADSET_PAUSED",
    "PENDING_REVIEW",
    "PREAPPROVED",
    "PENDING_BILLING_INFO",
    "DISAPPROVED",
)
"""Every ``effective_status`` Meta documents for a campaign and for an ad. The insights requests name them
all: asked without a status, ``act_<id>/insights?level=campaign`` (or ``ad``) leaves the archived and the
deleted objects out, and as every sync replaces the (account, day) slices of its window, archiving a campaign
would delete what it had spent on those days."""

INSIGHT_FIELDS = (
    "account_id",
    "campaign_id",
    "campaign_name",
    "adset_id",
    "adset_name",
    "ad_id",
    "ad_name",
    "date_start",
    "date_stop",
    "impressions",
    "clicks",
    "reach",
    "frequency",
    "spend",
    "ctr",
    "cpc",
    "cpm",
    "actions",
    "action_values",
)

ACTION_ATTRIBUTION_WINDOWS = ("7d_click", "1d_view")
"""Meta's default attribution setting; SEMANTICS.md (T6) documents it next to the metrics."""

LEVEL_REPORT: dict[InsightsLevel, str] = {"campaign": "campaigns", "ad": "ads"}
LEVEL_KEYS: dict[InsightsLevel, tuple[str, ...]] = {
    "campaign": ("campaign_id",),
    "ad": ("campaign_id", "adset_id", "ad_id"),
}

INSIGHTS_MERGE_KEY = ("account_id", "date")
"""The slice a run replaces: every (account, day) it fetched, per level table."""
AD_LEVEL_MERGE_KEY = (*INSIGHTS_MERGE_KEY, "adset_id")
"""Ad-level insights are pulled for live ad sets only, so a run replaces only the (account, day, ad set)
slices it fetched. An ad set paused since is not in the answer; replacing the whole day would delete what
its ads spent while it ran."""


def insights_merge_key(level: InsightsLevel) -> tuple[str, ...]:
    return AD_LEVEL_MERGE_KEY if level == "ad" else INSIGHTS_MERGE_KEY


BREAKDOWNS: dict[str, tuple[str, ...]] = {
    # report name -> Meta `breakdowns` fields, pulled at campaign level into their own table
    "age_gender": ("age", "gender"),
    "countries": ("country",),
    "placements": ("publisher_platform", "platform_position"),
}


def insights_columns(level: InsightsLevel, breakdown: str | None = None) -> dict[str, TColumnSchema]:
    hints: dict[str, TColumnSchema] = {
        "source": column("text"),
        "report": column("text"),
        "level": column("text"),
        "account_id": column("text"),
        "currency": column("text"),
        "date": column("date"),
        "campaign_id": column("text"),
        "campaign_name": column("text"),
    }
    if level == "ad":
        for name in ("adset_id", "adset_name", "ad_id", "ad_name"):
            hints[name] = column("text")
    for name in BREAKDOWNS[breakdown] if breakdown else ():
        hints[name] = column("text")
    hints.update(
        {
            "impressions": column("bigint"),
            "clicks": column("bigint"),
            "reach": column("bigint"),
            "spend": column("decimal"),
            "frequency": column("double"),
            "ctr": column("double"),
            "cpc": column("double"),
            "cpm": column("double"),
            "actions": column("text"),
            "action_values": column("text"),
        }
    )
    return hints


def insights_sort_key(level: InsightsLevel, breakdown: str | None = None) -> list[str]:
    return [*INSIGHTS_MERGE_KEY, *LEVEL_KEYS[level], *(BREAKDOWNS[breakdown] if breakdown else ())]
