"""Edge cases for reading Meta's usage headers (DESIGN.md §5): odd values, ties, many business ids.

The module promise under test: the pacer acts on the highest percentage across all four headers, and
malformed headers are ignored, never fatal.
"""

from __future__ import annotations

import json

import pytest
from requests.structures import CaseInsensitiveDict

from omw.pacing import read_usage
from omw.pacing.headers import AD_ACCOUNT_USAGE, APP_USAGE, BUSINESS_USE_CASE_USAGE, INSIGHTS_THROTTLE


def _business(*entries: dict[str, object], business_id: str = "100200300400500") -> dict[str, str]:
    return {BUSINESS_USE_CASE_USAGE: json.dumps({business_id: list(entries)})}


def test_numeric_strings_are_read_and_booleans_are_not() -> None:
    usage = read_usage(
        {APP_USAGE: json.dumps({"call_count": "61.5", "total_cputime": True, "total_time": 2})}
    )
    assert usage.pct == 61.5
    assert usage.source == f"{APP_USAGE}:call_count"
    assert {r.metric for r in usage.readings} == {"call_count", "total_time"}


def test_null_and_missing_metrics_are_skipped() -> None:
    usage = read_usage({INSIGHTS_THROTTLE: json.dumps({"app_id_util_pct": None, "acc_id_util_pct": 12})})
    assert [(r.metric, r.pct) for r in usage.readings] == [("acc_id_util_pct", 12.0)]


def test_an_empty_header_value_is_ignored() -> None:
    usage = read_usage({APP_USAGE: "", AD_ACCOUNT_USAGE: "{}", INSIGHTS_THROTTLE: "null"})
    assert usage.readings == ()
    assert usage.pct == 0.0 and usage.tier is None and usage.regain_access_minutes == 0


def test_one_malformed_header_does_not_hide_the_others() -> None:
    usage = read_usage(
        {
            APP_USAGE: "{not json",
            AD_ACCOUNT_USAGE: json.dumps({"acc_id_util_pct": 81}),
            BUSINESS_USE_CASE_USAGE: json.dumps(
                {"1": [42, "x", {"type": "ads_management", "call_count": 3}]}
            ),
        }
    )
    assert usage.pct == 81.0
    assert usage.source == f"{AD_ACCOUNT_USAGE}:acc_id_util_pct"
    assert f"{BUSINESS_USE_CASE_USAGE}:1.ads_management.call_count" in {
        f"{r.header}:{r.metric}" for r in usage.readings
    }


def test_utilisation_above_one_hundred_is_kept_as_is() -> None:
    assert read_usage({APP_USAGE: json.dumps({"call_count": 120})}).pct == 120.0


def test_requests_case_insensitive_headers_are_accepted() -> None:
    headers = CaseInsensitiveDict({"X-Fb-Ads-Insights-Throttle": json.dumps({"app_id_util_pct": 77})})
    usage = read_usage(headers)
    assert usage.pct == 77.0
    assert usage.source == f"{INSIGHTS_THROTTLE}:app_id_util_pct"


def test_tier_comes_from_the_ad_account_header_when_the_insights_header_is_absent() -> None:
    usage = read_usage(
        {AD_ACCOUNT_USAGE: json.dumps({"acc_id_util_pct": 5, "ads_api_access_tier": "standard_access"})}
    )
    assert usage.tier == "standard_access"


def test_a_non_string_tier_is_ignored() -> None:
    assert read_usage({INSIGHTS_THROTTLE: json.dumps({"ads_api_access_tier": 3})}).tier is None


def test_regain_time_is_the_longest_across_business_ids_and_use_cases() -> None:
    headers = {
        BUSINESS_USE_CASE_USAGE: json.dumps(
            {
                "111": [{"type": "ads_insights", "call_count": 10, "estimated_time_to_regain_access": 4}],
                "222": [
                    {"type": "ads_management", "call_count": 20, "estimated_time_to_regain_access": 0},
                    {"type": "ads_insights", "call_count": 30, "estimated_time_to_regain_access": 22},
                ],
            }
        )
    }
    usage = read_usage(headers)
    assert usage.regain_access_minutes == 22
    assert usage.pct == 30.0
    assert usage.source == f"{BUSINESS_USE_CASE_USAGE}:222.ads_insights.call_count"


def test_a_business_entry_without_a_type_is_labelled_unknown() -> None:
    usage = read_usage(_business({"total_time": 9}))
    assert usage.source == f"{BUSINESS_USE_CASE_USAGE}:100200300400500.unknown.total_time"


def test_a_zero_regain_time_is_not_a_block() -> None:
    assert (
        read_usage(
            _business({"type": "ads_insights", "estimated_time_to_regain_access": 0})
        ).regain_access_minutes
        == 0
    )


@pytest.mark.xfail(
    strict=True,
    reason="BUG: _number accepts NaN as a percentage, so a malformed metric can become the peak",
)
@pytest.mark.parametrize(
    "raw", ['{"call_count": NaN, "total_time": 40}', '{"call_count": "nan", "total_time": 40}']
)
def test_a_nan_percentage_is_malformed_and_ignored(raw: str) -> None:
    usage = read_usage({APP_USAGE: raw})
    assert [(r.metric, r.pct) for r in usage.readings] == [("total_time", 40.0)]
    assert usage.pct == 40.0


@pytest.mark.xfail(
    strict=True,
    reason="BUG: int() of a NaN/Infinity regain time raises; malformed headers must not be fatal",
)
@pytest.mark.parametrize("raw", ["NaN", "Infinity", '"nan"', "1e400"])
def test_a_non_finite_regain_time_is_ignored_not_fatal(raw: str) -> None:
    entry = '{"type": "ads_insights", "call_count": 50, "estimated_time_to_regain_access": ' + raw + "}"
    usage = read_usage({BUSINESS_USE_CASE_USAGE: '{"100200300400500": [' + entry + "]}"})
    assert usage.pct == 50.0
