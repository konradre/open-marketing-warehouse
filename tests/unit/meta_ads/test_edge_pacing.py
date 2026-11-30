"""Edge cases of the Meta pacer and the paced, retrying session (DESIGN.md §5, dlt-custom-source skill).

Header parsing at the boundaries, the stop thresholds, every rate-limit code, and how the retrying session
under the SDK treats 5xx, 429, Meta's transient codes, auth errors and rate-limit errors. Recorded headers
and synthetic bodies only; ``responses`` stands in for the network.
"""

from __future__ import annotations

import json
import time
from typing import Any

import pytest
import requests
import responses

from omw.pacing import RATE_LIMIT_ERROR_CODES, MetaPacer, PacerConfig, PacerStop, StopReason, read_usage
from omw.pacing.pacer import rate_limit_error
from omw.sources.meta_ads.api import TRANSIENT_ERROR_CODES, paced_session, transient_error
from tests.unit.meta_ads.conftest import fixture

URL = "https://graph.facebook.com/v26.0/act_100000000000001/insights"


def _header(payload: Any) -> str:
    return json.dumps(payload)


def _pacer(**config: Any) -> tuple[MetaPacer, list[float]]:
    sleeps: list[float] = []
    return MetaPacer(PacerConfig(**config), sleep=sleeps.append), sleeps


@pytest.fixture
def backoff(monkeypatch: pytest.MonkeyPatch) -> list[float]:
    """The retrying session's backoff waits, recorded instead of slept (tenacity calls ``time.sleep``)."""
    waits: list[float] = []
    monkeypatch.setattr(time, "sleep", waits.append)
    return waits


# ---- headers ---------------------------------------------------------------------------------------------


def test_percentages_sent_as_numeric_strings_count_and_booleans_do_not() -> None:
    usage = read_usage(
        {
            "x-app-usage": _header({"call_count": "88", "total_cputime": True, "total_time": "n/a"}),
            "x-ad-account-usage": _header({"acc_id_util_pct": False}),
        }
    )
    assert usage.pct == 88.0 and usage.source == "x-app-usage:call_count"
    assert [r.metric for r in usage.readings] == ["call_count"]


def test_business_use_case_regain_time_is_the_longest_across_businesses_and_zero_is_not_blocked() -> None:
    open_case = read_usage(
        {
            "x-business-use-case-usage": _header(
                {"111": [{"type": "ads_management", "call_count": 10, "estimated_time_to_regain_access": 0}]}
            )
        }
    )
    assert open_case.regain_access_minutes == 0
    pacer, _ = _pacer()
    assert pacer.decide(open_case).stop is None

    blocked = read_usage(
        {
            "x-business-use-case-usage": _header(
                {
                    "111": [
                        {"type": "ads_insights", "call_count": 20, "estimated_time_to_regain_access": "5"}
                    ],
                    "222": [
                        {"type": "ads_management", "call_count": 30, "estimated_time_to_regain_access": 12}
                    ],
                }
            )
        }
    )
    assert blocked.regain_access_minutes == 12
    assert blocked.source == "x-business-use-case-usage:222.ads_management.call_count"
    assert pacer.decide(blocked).stop is StopReason.ACCESS_BLOCKED


def test_an_empty_header_value_is_ignored_and_the_tier_is_kept_from_any_header() -> None:
    usage = read_usage(
        {
            "X-App-Usage": "",
            "X-Ad-Account-Usage": _header(
                {"acc_id_util_pct": 12.5, "ads_api_access_tier": "standard_access"}
            ),
        }
    )
    assert usage.pct == 12.5 and usage.tier == "standard_access"


def test_malformed_headers_leave_the_pacer_running_without_a_sleep() -> None:
    pacer, sleeps = _pacer()
    response = fixture("headers_malformed")
    pacer.apply(pacer.check(response["status"], response["headers"]))
    assert sleeps == [] and pacer.stopped is None
    assert pacer.summary.requests == 1 and pacer.summary.peak_utilisation == 0.0


# ---- thresholds ------------------------------------------------------------------------------------------


def test_exactly_slow_at_does_not_sleep_and_exactly_stop_at_stops() -> None:
    pacer, sleeps = _pacer(slow_at=75, stop_at=95, max_sleep_seconds=100)
    pacer.apply(pacer.observe({"x-app-usage": _header({"call_count": 75})}))
    assert sleeps == []
    with pytest.raises(PacerStop) as info:
        pacer.apply(pacer.observe({"x-app-usage": _header({"call_count": 95})}))
    assert info.value.reason is StopReason.UTILISATION and info.value.utilisation == 95.0


def test_pacer_config_bounds() -> None:
    PacerConfig(slow_at=0, stop_at=100, max_sleep_seconds=0)  # the widest valid range
    for slow_at, stop_at in ((80, 80), (-1, 50), (50, 101)):
        with pytest.raises(ValueError):
            PacerConfig(slow_at=slow_at, stop_at=stop_at)


def test_a_zero_max_sleep_never_sleeps_but_still_stops() -> None:
    pacer, sleeps = _pacer(slow_at=50, stop_at=90, max_sleep_seconds=0)
    pacer.apply(pacer.observe({"x-app-usage": _header({"call_count": 89})}))
    assert sleeps == [] and pacer.summary.sleeps == 0
    with pytest.raises(PacerStop):
        pacer.apply(pacer.observe({"x-app-usage": _header({"call_count": 90})}))


def test_the_summary_keeps_the_peak_and_the_total_sleep_and_the_last_tier() -> None:
    pacer, sleeps = _pacer(slow_at=50, stop_at=90, max_sleep_seconds=40)
    for pct, tier in ((60, "development_access"), (80, "standard_access"), (55, None)):
        payload: dict[str, Any] = {"app_id_util_pct": pct}
        if tier:
            payload["ads_api_access_tier"] = tier
        pacer.apply(pacer.observe({"x-fb-ads-insights-throttle": _header(payload)}))
    assert sleeps == [10.0, 30.0, 5.0]
    summary = pacer.summary
    assert summary.requests == 3 and summary.sleeps == 3 and summary.total_sleep_seconds == 45.0
    assert summary.peak_utilisation == 80.0 and summary.tier == "standard_access"


# ---- rate-limit codes ------------------------------------------------------------------------------------


@pytest.mark.parametrize("code", [4, 17, 32, 613, 80000, 80004, 80014])
def test_every_rate_limit_code_stops(code: int) -> None:
    body = _header({"error": {"code": code, "message": f"(#{code}) limit"}})
    assert rate_limit_error(400, body) == (code, f"(#{code}) limit")
    pacer, sleeps = _pacer()
    with pytest.raises(PacerStop) as info:
        pacer.apply(pacer.check(400, {}, body))
    assert info.value.reason is StopReason.RATE_LIMITED and sleeps == []


@pytest.mark.parametrize("code", [1, 2, 100, 190, 341, 80015])
def test_codes_outside_the_rate_limit_set_are_not_a_stop(code: int) -> None:
    assert code not in RATE_LIMIT_ERROR_CODES
    assert rate_limit_error(400, _header({"error": {"code": code, "message": "x"}})) is None


def test_odd_error_bodies_are_not_a_stop() -> None:
    assert rate_limit_error(400, "") is None
    assert rate_limit_error(500, "<html>Service Unavailable</html>") is None
    assert rate_limit_error(400, _header({"error": "Application request limit reached"})) is None
    assert rate_limit_error(400, _header(["error", 4])) is None
    assert rate_limit_error(400, _header({"error": {"code": "4"}})) is None


def test_a_rate_limit_error_wins_over_low_usage_headers() -> None:
    pacer, _ = _pacer()
    body = _header({"error": {"code": 17, "message": "User request limit reached"}})
    decision = pacer.check(400, {"x-app-usage": _header({"call_count": 5})}, body)
    assert decision.stop is StopReason.RATE_LIMITED and decision.utilisation == 5.0


# ---- the transient-error predicate -----------------------------------------------------------------------


def _response(status: int, body: Any) -> requests.Response:
    response = requests.Response()
    response.status_code = status
    response._content = (body if isinstance(body, str) else json.dumps(body)).encode()
    return response


def test_transient_error_reads_only_metas_try_again_codes() -> None:
    for code in TRANSIENT_ERROR_CODES:
        assert transient_error(_response(500, {"error": {"code": code}}), None)
    assert not transient_error(_response(400, {"error": {"code": 190}}), None)  # auth: never retried
    assert not transient_error(_response(400, {"error": {"code": 4}}), None)  # rate limit: a stop
    assert not transient_error(_response(502, "<html>bad gateway</html>"), None)
    assert not transient_error(_response(400, {"error": "x"}), None)
    assert not transient_error(None, requests.ConnectionError())


# ---- the paced, retrying session -------------------------------------------------------------------------


@responses.activate
def test_a_5xx_is_retried_a_bounded_number_of_times_with_backoff(backoff: list[float]) -> None:
    for _ in range(6):
        responses.get(URL, json={"error": {"message": "Service temporarily unavailable"}}, status=503)
    pacer, _ = _pacer()
    session = paced_session(pacer, "tok", max_attempts=3)
    response = session.get(URL)
    assert response.status_code == 503  # surfaced to the SDK after the last attempt, not swallowed
    assert len(responses.calls) == 3
    assert len(backoff) == 2 and backoff[1] > backoff[0] > 0


@responses.activate
def test_a_5xx_that_recovers_returns_the_good_response(backoff: list[float]) -> None:
    responses.get(URL, json={"error": {"code": 2, "message": "Service temporarily unavailable"}}, status=500)
    responses.get(URL, json={"data": [{"spend": "1.00"}]}, status=200)
    pacer, _ = _pacer()
    response = paced_session(pacer, "tok", max_attempts=5).get(URL)
    assert response.ok and response.json()["data"][0]["spend"] == "1.00"
    assert len(responses.calls) == 2 and pacer.stopped is None


@responses.activate
def test_a_transient_code_on_a_400_is_retried(backoff: list[float]) -> None:
    responses.get(URL, json={"error": {"code": 1, "message": "An unknown error occurred"}}, status=400)
    responses.get(URL, json={"data": []}, status=200)
    response = paced_session(_pacer()[0], "tok", max_attempts=5).get(URL)
    assert response.ok and len(responses.calls) == 2


@responses.activate
def test_an_auth_error_is_surfaced_at_once_and_never_retried(backoff: list[float]) -> None:
    body = {"error": {"code": 190, "type": "OAuthException", "message": "Error validating access token"}}
    for _ in range(3):
        responses.get(URL, json=body, status=400)
    pacer, _ = _pacer()
    response = paced_session(pacer, "tok", max_attempts=5).get(URL)
    assert response.status_code == 400 and response.json()["error"]["code"] == 190
    assert len(responses.calls) == 1 and backoff == []
    assert pacer.stopped is None  # an auth error is not a pacing stop: the SDK raises it as an error


@responses.activate
def test_the_access_token_rides_on_every_request(backoff: list[float]) -> None:
    responses.get(URL, json={"data": []}, status=200)
    paced_session(_pacer()[0], "synthetic-token").get(URL)
    assert "access_token=synthetic-token" in str(responses.calls[0].request.url)


@pytest.mark.xfail(
    strict=True,
    reason="BUG: the retrying send sits inside the pacer, so a 429 rate-limit error is retried before the "
    "pacer sees it",
)
@responses.activate
def test_a_rate_limit_error_on_a_429_is_a_stop_without_a_retry(backoff: list[float]) -> None:
    """DESIGN.md §5: at the limit, error 4 is a stop, never a retry storm. The pacer must see the first
    rate-limited response; retrying it with backoff spends the quota that is already gone."""
    error = fixture("headers_error4")
    for _ in range(5):
        responses.get(URL, json=error["body"], status=429, headers=error["headers"])
    pacer, _ = _pacer()
    session = paced_session(pacer, "tok", max_attempts=5)
    with pytest.raises(PacerStop) as info:
        session.get(URL)
    assert info.value.reason is StopReason.RATE_LIMITED
    assert len(responses.calls) == 1
    assert backoff == []


@responses.activate
def test_a_rate_limit_error_on_a_400_stops_at_once_and_later_requests_never_leave(
    backoff: list[float],
) -> None:
    error = fixture("headers_error80004")
    responses.get(URL, json=error["body"], status=error["status"], headers=error["headers"])
    responses.get(URL, json={"data": []}, status=200)
    pacer, _ = _pacer()
    session = paced_session(pacer, "tok", max_attempts=5)
    with pytest.raises(PacerStop):
        session.get(URL)
    with pytest.raises(PacerStop):
        session.get(URL)
    assert len(responses.calls) == 1 and backoff == []


@responses.activate
def test_an_html_5xx_body_is_read_without_crashing_the_pacer(backoff: list[float]) -> None:
    responses.get(URL, body="<html>Bad Gateway</html>", status=502, content_type="text/html")
    pacer, _ = _pacer()
    response = paced_session(pacer, "tok", max_attempts=1).get(URL)
    assert response.status_code == 502 and pacer.stopped is None and pacer.summary.requests == 1
