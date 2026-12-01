"""Round-2 edge cases for reading Meta's usage headers: hostile JSON, very large numbers, the round-1
non-finite fix, ties and fractional regain times.

The module promise under test (``omw/pacing/headers.py``): the pacer acts on the highest percentage across
all four headers, and malformed headers are ignored, never fatal.
"""

from __future__ import annotations

import json

import pytest

from omw.pacing import read_usage
from omw.pacing.headers import AD_ACCOUNT_USAGE, APP_USAGE, BUSINESS_USE_CASE_USAGE, INSIGHTS_THROTTLE

BUSINESS = "100200300400500"
HUGE_INT = "1" + "0" * 400  # a JSON integer literal no float can hold
DEEP = "[" * 100_000 + "]" * 100_000  # valid JSON nested past the parser's recursion limit


def _entry(**fields: object) -> str:
    return json.dumps({BUSINESS: [{"type": "ads_insights", **fields}]})


# ---- hostile JSON: never fatal ----------------------------------------------------------------------


@pytest.mark.xfail(
    strict=True,
    reason="BUG: _number calls float() on a JSON integer too large for a float; OverflowError escapes "
    "read_usage although malformed headers must never be fatal",
)
def test_an_integer_percentage_too_large_for_a_float_is_ignored_not_fatal() -> None:
    usage = read_usage(
        {
            APP_USAGE: '{"call_count": ' + HUGE_INT + ', "total_time": 40}',
            AD_ACCOUNT_USAGE: json.dumps({"acc_id_util_pct": 12}),
        }
    )
    assert [(r.metric, r.pct) for r in usage.readings if r.header == APP_USAGE] == [("total_time", 40.0)]
    assert usage.pct == 40.0


@pytest.mark.xfail(
    strict=True,
    reason="BUG: the round-1 non-finite fix covers 1e400 but not an integer literal of the same size; "
    "int-too-large raises OverflowError out of read_usage instead of being ignored",
)
def test_an_integer_regain_time_too_large_for_a_float_is_ignored_not_fatal() -> None:
    raw = '{"' + BUSINESS + '": [{"type": "ads_insights", "call_count": 50, '
    raw += '"estimated_time_to_regain_access": ' + HUGE_INT + "}]}"
    usage = read_usage({BUSINESS_USE_CASE_USAGE: raw})
    assert usage.pct == 50.0


@pytest.mark.xfail(
    strict=True,
    reason="BUG: _parse catches TypeError/ValueError only; a deeply nested header raises RecursionError "
    "out of read_usage although malformed headers must never be fatal",
)
@pytest.mark.parametrize("header", [INSIGHTS_THROTTLE, AD_ACCOUNT_USAGE, APP_USAGE, BUSINESS_USE_CASE_USAGE])
def test_a_deeply_nested_header_is_ignored_not_fatal(header: str) -> None:
    other = APP_USAGE if header != APP_USAGE else AD_ACCOUNT_USAGE
    other_value = json.dumps({"call_count": 33} if other == APP_USAGE else {"acc_id_util_pct": 33})
    usage = read_usage({header: DEEP, other: other_value})
    assert usage.pct == 33.0


def test_a_long_digit_string_inside_json_is_read_as_a_number_not_rejected_by_the_int_digit_limit() -> None:
    # 5,000 digits passes json.loads as a *string* value; float() of a string has no digit cap
    usage = read_usage({APP_USAGE: json.dumps({"call_count": "9" * 5000, "total_time": 3})})
    assert [(r.metric, r.pct) for r in usage.readings] == [("total_time", 3.0)]  # inf -> malformed


def test_a_top_level_integer_over_the_digit_limit_is_a_malformed_header() -> None:
    usage = read_usage({APP_USAGE: "9" * 5000, AD_ACCOUNT_USAGE: json.dumps({"acc_id_util_pct": 21})})
    assert usage.pct == 21.0


@pytest.mark.parametrize(
    "value",
    ["[1, 2]", '"x"', "42", "true", '{"a": {"b": {"c": 1}}}', '{"call_count": {"nested": 90}}'],
)
def test_json_that_is_not_a_flat_object_yields_no_reading(value: str) -> None:
    usage = read_usage({APP_USAGE: value})
    assert usage.readings == () and usage.pct == 0.0 and usage.source == "none"


@pytest.mark.parametrize(
    "value",
    [
        "[]",
        '[{"type": "ads_insights", "call_count": 90}]',  # a list where a dict of business ids belongs
        json.dumps({BUSINESS: {"type": "ads_insights", "call_count": 90}}),  # a dict where a list belongs
        json.dumps({BUSINESS: [None, [], "x", 7]}),
    ],
)
def test_a_misshapen_business_header_yields_no_reading_and_no_block(value: str) -> None:
    usage = read_usage({BUSINESS_USE_CASE_USAGE: value})
    assert usage.readings == () and usage.regain_access_minutes == 0


# ---- the round-1 fix: non-finite numbers ------------------------------------------------------------


@pytest.mark.parametrize("raw", ["Infinity", "-Infinity", '"inf"', '"-inf"', '"Infinity"', "1e400", "-1e400"])
def test_a_non_finite_percentage_is_malformed_and_the_finite_ones_still_count(raw: str) -> None:
    usage = read_usage({APP_USAGE: '{"call_count": ' + raw + ', "total_cputime": 41}'})
    assert [(r.metric, r.pct) for r in usage.readings] == [("total_cputime", 41.0)]
    assert usage.pct == 41.0


@pytest.mark.parametrize("raw", ["1.7e308", '"1.7e308"'])
def test_the_largest_finite_percentage_is_still_read(raw: str) -> None:
    usage = read_usage({APP_USAGE: '{"call_count": ' + raw + "}"})
    assert usage.pct == 1.7e308


def test_a_huge_but_finite_regain_time_is_a_block() -> None:
    usage = read_usage({BUSINESS_USE_CASE_USAGE: _entry(estimated_time_to_regain_access=1e300)})
    assert usage.regain_access_minutes == int(1e300)


@pytest.mark.parametrize("raw", ["15", 15, 15.0, " 15 "])
def test_a_regain_time_may_be_a_number_or_a_numeric_string(raw: object) -> None:
    usage = read_usage({BUSINESS_USE_CASE_USAGE: _entry(estimated_time_to_regain_access=raw)})
    assert usage.regain_access_minutes == 15


@pytest.mark.parametrize("raw", [True, False, None, "soon", [15], {"minutes": 15}])
def test_a_regain_time_that_is_not_a_number_is_not_a_block(raw: object) -> None:
    usage = read_usage({BUSINESS_USE_CASE_USAGE: _entry(call_count=20, estimated_time_to_regain_access=raw)})
    assert usage.regain_access_minutes == 0 and usage.pct == 20.0


def test_a_negative_regain_time_is_not_a_block_and_does_not_hide_a_positive_one() -> None:
    headers = {
        BUSINESS_USE_CASE_USAGE: json.dumps(
            {
                "1": [{"type": "ads_insights", "estimated_time_to_regain_access": -30}],
                "2": [{"type": "ads_management", "estimated_time_to_regain_access": 3}],
            }
        )
    }
    assert read_usage(headers).regain_access_minutes == 3
    only_negative = {BUSINESS_USE_CASE_USAGE: _entry(estimated_time_to_regain_access=-30)}
    assert read_usage(only_negative).regain_access_minutes == 0


@pytest.mark.xfail(
    strict=True,
    reason="BUG: int() truncates a fractional regain time, so 0.5 minutes still to wait reads as 0 "
    "(not blocked) and the pacer keeps calling a blocked use case",
)
@pytest.mark.parametrize("raw", [0.5, "0.9", 0.01])
def test_a_fractional_positive_regain_time_is_still_a_block(raw: object) -> None:
    usage = read_usage({BUSINESS_USE_CASE_USAGE: _entry(estimated_time_to_regain_access=raw)})
    assert usage.regain_access_minutes > 0


def test_a_nan_regain_time_on_one_entry_does_not_hide_the_block_on_another() -> None:
    raw = (
        '{"1": [{"type": "ads_insights", "estimated_time_to_regain_access": NaN}],'
        ' "2": [{"type": "ads_management", "call_count": 5, "estimated_time_to_regain_access": 9}]}'
    )
    usage = read_usage({BUSINESS_USE_CASE_USAGE: raw})
    assert usage.regain_access_minutes == 9 and usage.pct == 5.0


# ---- the highest percentage: ties, negatives, many ids ----------------------------------------------


def test_a_tie_is_credited_to_the_first_header_in_reading_order() -> None:
    headers = {
        BUSINESS_USE_CASE_USAGE: _entry(call_count=80),
        APP_USAGE: json.dumps({"call_count": 80}),
        AD_ACCOUNT_USAGE: json.dumps({"acc_id_util_pct": 80}),
        INSIGHTS_THROTTLE: json.dumps({"acc_id_util_pct": 80, "app_id_util_pct": 80}),
    }
    usage = read_usage(headers)
    assert usage.pct == 80.0
    assert usage.source == f"{INSIGHTS_THROTTLE}:app_id_util_pct"  # stable whatever the dict order


def test_negative_percentages_are_kept_but_never_beat_a_real_one() -> None:
    usage = read_usage({APP_USAGE: json.dumps({"call_count": -50, "total_time": 4})})
    assert usage.pct == 4.0
    assert read_usage({APP_USAGE: json.dumps({"call_count": -50})}).pct == -50.0


def test_hundreds_of_business_ids_are_all_read_and_the_highest_wins() -> None:
    payload = {
        str(900_000_000_000_000 + n): [{"type": "ads_insights", "call_count": n % 97}] for n in range(500)
    }
    payload["900000000000777"] = [{"type": "ads_management", "total_cputime": 96.5}]
    usage = read_usage({BUSINESS_USE_CASE_USAGE: json.dumps(payload)})
    assert len(usage.readings) == 501
    assert usage.pct == 96.5
    assert usage.source == f"{BUSINESS_USE_CASE_USAGE}:900000000000777.ads_management.total_cputime"


def test_reading_is_a_pure_function_of_the_headers() -> None:
    headers = {
        INSIGHTS_THROTTLE: json.dumps({"app_id_util_pct": 61, "ads_api_access_tier": "standard_access"}),
        BUSINESS_USE_CASE_USAGE: _entry(call_count=70, estimated_time_to_regain_access=2),
    }
    snapshot = dict(headers)
    assert read_usage(headers) == read_usage(headers)
    assert headers == snapshot  # the caller's mapping is not changed
