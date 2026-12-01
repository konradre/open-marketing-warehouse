"""Round 2 on the contract between the rows and the marts: every shape writes exactly the columns it declares
(no column left to dlt's inference, which would make it Nullable), and every raw column a marts view reads is
one the source declares. And large counts and long decimals reach the row exactly, through the HTTP layer."""

from __future__ import annotations

import json
import re
from datetime import date
from decimal import Decimal
from typing import Any

import pytest
import responses
from dlt.common.schema.typing import TColumnSchema

from omw.pipelines.linkedin_ads import LEADS_SQL, MARTS_SQL
from omw.pipelines.marts import statements
from omw.sources.linkedin_ads import LinkedInAuth, linkedin_ads
from omw.sources.linkedin_ads.leads import LEAD_RESPONSE_COLUMNS, shape_lead_response
from omw.sources.linkedin_ads.shapes import (
    ACCOUNT_COLUMNS,
    CAMPAIGN_COLUMNS,
    CAMPAIGN_GROUP_COLUMNS,
    CREATIVE_COLUMNS,
    analytics_columns,
    shape_account,
    shape_analytics,
    shape_campaign,
    shape_campaign_group,
    shape_creative,
)
from omw.sources.linkedin_ads.source import API_BASE
from omw.sources.windows import Window
from tests.unit.linkedin_ads.conftest import ACCOUNT, fast_session, fixture

RAW_COLUMNS: dict[str, dict[str, TColumnSchema]] = {
    "ad_accounts": ACCOUNT_COLUMNS,
    "campaign_groups": CAMPAIGN_GROUP_COLUMNS,
    "campaigns": CAMPAIGN_COLUMNS,
    "creatives": CREATIVE_COLUMNS,
    "ad_analytics": analytics_columns("CAMPAIGN"),
    "ad_analytics_creatives": analytics_columns("CREATIVE"),
    "lead_form_responses": LEAD_RESPONSE_COLUMNS,
}
_TABLE = re.compile(r"(?:FROM|JOIN)\s+raw\.linkedin_ads___(\w+)\s+AS\s+(\w+)")


@pytest.mark.parametrize(
    ("shape", "obj", "columns"),
    [
        (shape_account, fixture("ad_accounts")["elements"][0], ACCOUNT_COLUMNS),
        (shape_campaign_group, fixture("campaign_groups")["elements"][0], CAMPAIGN_GROUP_COLUMNS),
        (shape_campaign, fixture("campaigns_page_1")["elements"][0], CAMPAIGN_COLUMNS),
        (shape_creative, fixture("creatives")["elements"][0], CREATIVE_COLUMNS),
        (
            lambda o: shape_lead_response(ACCOUNT, o),
            fixture("lead_form_responses")["elements"][0],
            LEAD_RESPONSE_COLUMNS,
        ),
        (
            lambda o: shape_analytics(ACCOUNT, "EUR", o, "CREATIVE"),
            fixture("ad_analytics_creatives")["elements"][0],
            analytics_columns("CREATIVE"),
        ),
    ],
    ids=["accounts", "campaign_groups", "campaigns", "creatives", "leads", "creative_analytics"],
)
def test_every_shape_writes_exactly_its_declared_non_null_columns(
    shape: Any, obj: dict[str, Any], columns: dict[str, TColumnSchema]
) -> None:
    row = shape(obj)
    assert set(row) == set(columns)
    assert all(value is not None for value in row.values())
    assert all(hint.get("nullable") is False for hint in columns.values())


@pytest.mark.parametrize("sql", [MARTS_SQL, LEADS_SQL], ids=["marts", "leads"])
def test_every_raw_column_a_view_reads_is_declared_by_the_source(sql: Any) -> None:
    for statement in statements(sql.read_text()):
        aliases = {alias: table for table, alias in _TABLE.findall(statement)}
        assert aliases, statement[:80]
        body = statement.split(" AS\nSELECT", 1)[-1]
        references = re.findall(r"\b([a-z]{1,2})\.([a-z_]+)\b", body)
        assert len(references) >= 10 and "SELECT" not in body.split("FROM", 1)[0]
        for alias, name in references:
            assert alias in aliases, f"{alias}.{name} in {statement[:60]}"
            table = aliases[alias]
            assert name in RAW_COLUMNS[table], f"{table}.{name} is read by a view but not declared"


@responses.activate
def test_large_counts_and_long_decimal_costs_arrive_exactly(auth: LinkedInAuth) -> None:
    """Counts past 2**53, where a float rounds, and a cost string with more digits than a float keeps."""
    element = {
        "dateRange": {"start": {"year": 2026, "month": 10, "day": 1}},
        "pivotValues": ["urn:li:sponsoredCampaign:800001"],
        "impressions": 2**53 + 1,
        "clicks": 9_007_199_254_740_993,
        "costInLocalCurrency": "123456789012.123456789012",
    }
    responses.get(
        f"{API_BASE}adAccounts/{ACCOUNT}",
        body=json.dumps({"currency": "JPY"}),
        content_type="application/json",
    )
    responses.get(
        re.compile(re.escape(f"{API_BASE}adAnalytics") + r".*"),
        body=json.dumps({"elements": [element], "paging": {"start": 0}}),
        content_type="application/json",
    )
    window = Window(date(2026, 10, 1), date(2026, 10, 1))
    source = linkedin_ads(account_ids=[ACCOUNT], auth=auth, session=fast_session(auth), window=window)
    (row,) = list(source.resources["ad_analytics"])
    assert row["impressions"] == 9_007_199_254_740_993 and row["clicks"] == 9_007_199_254_740_993
    assert row["cost"] == Decimal("123456789012.123456789012")
