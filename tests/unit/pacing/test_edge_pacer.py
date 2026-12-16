"""Edge cases for the Meta pacer (DESIGN.md §5): boundaries, stop precedence, errors it must pass through.

A rate-limit code is a stop, never a retry; any other error (auth, 5xx, transport) is not the pacer's to
swallow and reaches the caller unchanged. A stopped pacer fails every later send without touching the network.
"""

from __future__ import annotations

import json
from typing import Any

import pytest
import requests
import responses

from omw.pacing import RATE_LIMIT_ERROR_CODES, MetaPacer, PacerConfig, PacerStop, StopReason
from omw.pacing.headers import APP_USAGE, BUSINESS_USE_CASE_USAGE, INSIGHTS_THROTTLE
from omw.pacing.pacer import rate_limit_error

URL = "https://graph.facebook.com/v26.0/act_100000000000001/insights"


class Recorder:
    def __init__(self) -> None:
        self.sleeps: list[float] = []

    def __call__(self, seconds: float) -> None:
        self.sleeps.append(seconds)


def _pacer(**config: Any) -> tuple[MetaPacer, Recorder]:
    recorder = Recorder()
    return MetaPacer(PacerConfig(**config), sleep=recorder), recorder


def _app(pct: float) -> dict[str, str]:
    return {APP_USAGE: json.dumps({"call_count": pct})}


def _error(code: int, message: str = "limit") -> str:
    return json.dumps({"error": {"code": code, "message": message, "type": "OAuthException"}})


# ---- configuration ----------------------------------------------------------------------------------


def test_defaults_follow_design_section_5() -> None:
    config = PacerConfig()
    assert config.slow_at == 75.0  # "above about 75%"
    assert 90 <= config.stop_at <= 100  # "near 100%"
    assert config.max_sleep_seconds > 0


@pytest.mark.parametrize(
    ("slow_at", "stop_at"), [(80, 80), (-1, 50), (50, 101), (float("nan"), 95), (75, float("nan"))]
)
def test_invalid_thresholds_are_rejected(slow_at: float, stop_at: float) -> None:
    with pytest.raises(ValueError):
        PacerConfig(slow_at=slow_at, stop_at=stop_at)


def test_extreme_but_valid_thresholds_are_accepted() -> None:
    pacer, _ = _pacer(slow_at=0, stop_at=100, max_sleep_seconds=0)
    assert pacer.sleep_for(99.9) == 0.0
    assert pacer.observe(_app(99.9)).stop is None
    assert pacer.observe(_app(100)).stop is StopReason.UTILISATION


def test_pacers_do_not_share_state() -> None:
    first, _ = _pacer()
    second, _ = _pacer()
    first.apply(first.observe(_app(10)))
    assert first.summary.requests == 1
    assert second.summary.requests == 0 and second.summary.decisions == []


# ---- thresholds -------------------------------------------------------------------------------------


def test_stop_at_is_inclusive_and_just_below_it_sleeps_the_maximum_fraction() -> None:
    pacer, recorder = _pacer(slow_at=75, stop_at=95, max_sleep_seconds=300)
    below = pacer.observe(_app(94.99))
    assert below.stop is None and below.sleep_seconds == pytest.approx(299.85)
    at = pacer.observe(_app(95))
    assert at.stop is StopReason.UTILISATION and at.sleep_seconds == 0.0
    with pytest.raises(PacerStop) as info:
        pacer.apply(at)
    assert info.value.utilisation == 95.0
    assert recorder.sleeps == []  # a stop never sleeps first


def test_just_above_slow_at_sleeps_a_little_and_rounds_to_milliseconds() -> None:
    pacer, recorder = _pacer(slow_at=75, stop_at=95, max_sleep_seconds=300)
    pacer.apply(pacer.observe(_app(75.0001)))
    assert recorder.sleeps == [0.002]
    assert pacer.summary.sleeps == 1


def test_zero_max_sleep_never_calls_sleep() -> None:
    pacer, recorder = _pacer(slow_at=75, stop_at=95, max_sleep_seconds=0)
    for pct in (80, 90, 94):
        pacer.apply(pacer.observe(_app(pct)))
    assert recorder.sleeps == [] and pacer.summary.sleeps == 0 and pacer.summary.total_sleep_seconds == 0.0


def test_utilisation_over_one_hundred_stops() -> None:
    pacer, _ = _pacer()
    decision = pacer.observe(_app(120))
    assert decision.stop is StopReason.UTILISATION
    assert "120.0%" in decision.detail


def test_no_headers_at_all_is_zero_utilisation_and_no_sleep() -> None:
    pacer, recorder = _pacer()
    decision = pacer.check(200, {})
    pacer.apply(decision)
    assert decision.utilisation == 0.0 and decision.source == "none" and decision.stop is None
    assert recorder.sleeps == []


@pytest.mark.xfail(
    strict=True,
    reason="BUG: a NaN usage metric becomes the peak; sleep_for(nan) then sleeps max_sleep_seconds",
)
def test_a_nan_metric_does_not_force_the_maximum_sleep() -> None:
    pacer, recorder = _pacer(slow_at=75, stop_at=95, max_sleep_seconds=300)
    pacer.apply(pacer.check(200, {APP_USAGE: '{"call_count": NaN, "total_time": 40}'}))
    assert recorder.sleeps == []
    assert pacer.summary.peak_utilisation == 40.0


# ---- stop precedence --------------------------------------------------------------------------------


def test_a_rate_limit_error_wins_over_a_blocked_use_case() -> None:
    pacer, _ = _pacer()
    headers = {
        BUSINESS_USE_CASE_USAGE: json.dumps(
            {"1": [{"type": "ads_insights", "call_count": 100, "estimated_time_to_regain_access": 30}]}
        )
    }
    decision = pacer.check(400, headers, _error(80004, "too many calls to this ad account"))
    assert decision.stop is StopReason.RATE_LIMITED
    assert decision.utilisation == 100.0
    assert decision.detail == "Graph API error 80004: too many calls to this ad account"


def test_a_blocked_use_case_wins_over_utilisation() -> None:
    pacer, _ = _pacer()
    headers = {
        APP_USAGE: json.dumps({"call_count": 99}),
        BUSINESS_USE_CASE_USAGE: json.dumps(
            {"1": [{"type": "ads_insights", "call_count": 10, "estimated_time_to_regain_access": 7}]}
        ),
    }
    decision = pacer.check(200, headers)
    assert decision.stop is StopReason.ACCESS_BLOCKED
    assert "7 min" in decision.detail and decision.utilisation == 99.0


def test_stop_reasons_are_the_strings_written_to_ops() -> None:
    assert [str(r) for r in StopReason] == ["utilisation", "rate_limited", "access_blocked"]


def test_pacer_stop_carries_its_reason_in_the_message() -> None:
    stop = PacerStop(StopReason.RATE_LIMITED, 33.0, "Graph API error 4: x")
    assert isinstance(stop, RuntimeError)
    assert str(stop) == "meta pacing stop (rate_limited): Graph API error 4: x"


# ---- error bodies -----------------------------------------------------------------------------------


@pytest.mark.parametrize("code", [4, 17, 32, 613, 80000, 80004, 80014])
@pytest.mark.parametrize("status", [400, 403, 429, 500])
def test_every_rate_limit_code_is_a_stop_at_any_error_status(code: int, status: int) -> None:
    assert rate_limit_error(status, _error(code, "m")) == (code, "m")


@pytest.mark.parametrize("code", [1, 2, 3, 100, 190, 200, 341, 368, 612, 79999, 80015])
def test_other_codes_are_not_rate_limits(code: int) -> None:
    assert code not in RATE_LIMIT_ERROR_CODES
    assert rate_limit_error(400, _error(code)) is None


@pytest.mark.parametrize(
    "body",
    [
        "",
        "[]",
        "null",
        '"error"',
        json.dumps({"error": "rate limited"}),
        json.dumps({"error": {"code": "4"}}),
        json.dumps({"error": {"code": None}}),
        json.dumps({"error": {"message": "no code"}}),
        "<html>502 Bad Gateway</html>",
    ],
)
def test_odd_error_bodies_are_not_rate_limits_and_not_fatal(body: str) -> None:
    assert rate_limit_error(502, body) is None


def test_a_rate_limit_error_without_a_message_still_stops() -> None:
    assert rate_limit_error(400, json.dumps({"error": {"code": 4}})) == (4, "")


# ---- summary ----------------------------------------------------------------------------------------


def test_the_summary_keeps_the_last_known_tier_and_one_decision_per_request() -> None:
    pacer, _ = _pacer()
    pacer.apply(
        pacer.check(
            200,
            {
                INSIGHTS_THROTTLE: json.dumps(
                    {"app_id_util_pct": 5, "ads_api_access_tier": "development_access"}
                )
            },
        )
    )
    pacer.apply(pacer.check(200, _app(6)))  # no tier on this response
    assert pacer.summary.tier == "development_access"
    assert pacer.summary.requests == len(pacer.summary.decisions) == 2


def test_a_rate_limit_stop_records_peak_utilisation_from_the_headers() -> None:
    pacer, _ = _pacer()
    pacer.apply(pacer.check(200, _app(60)))
    with pytest.raises(PacerStop):
        pacer.apply(pacer.check(400, _app(20), _error(4)))
    s = pacer.summary
    assert s.peak_utilisation == 60.0 and s.stop is StopReason.RATE_LIMITED
    assert s.stop_detail == "Graph API error 4: limit" and s.requests == 2


# ---- installed on a session -------------------------------------------------------------------------


@responses.activate
def test_an_auth_error_reaches_the_caller_and_does_not_stop_the_pacer() -> None:
    pacer, recorder = _pacer()
    responses.get(URL, body=_error(190, "Error validating access token"), status=400, headers=_app(10))
    responses.get(URL, json={"data": []}, headers=_app(10))
    session = pacer.install(requests.Session())
    first = session.get(URL)
    assert first.status_code == 400 and first.json()["error"]["code"] == 190
    assert pacer.stopped is None and pacer.summary.stop is None
    assert session.get(URL).ok  # never stopped, never slept
    assert recorder.sleeps == [] and len(responses.calls) == 2


@responses.activate
@pytest.mark.parametrize("status", [500, 502, 503])
def test_a_server_error_is_passed_through_for_the_bounded_retry(status: int) -> None:
    pacer, _ = _pacer()
    responses.get(URL, body="<html>upstream error</html>", status=status, headers=_app(30))
    response = pacer.install(requests.Session()).get(URL)
    assert response.status_code == status
    assert pacer.stopped is None and pacer.summary.requests == 1


@responses.activate
def test_a_429_with_a_rate_limit_code_stops_without_a_retry() -> None:
    pacer, recorder = _pacer()
    responses.get(URL, body=_error(613, "Calls to this api have exceeded the rate limit."), status=429)
    responses.get(URL, json={"data": []})
    session = pacer.install(requests.Session())
    with pytest.raises(PacerStop) as info:
        session.get(URL)
    assert info.value.reason is StopReason.RATE_LIMITED and "613" in info.value.detail
    with pytest.raises(PacerStop) as again:
        session.get(URL)
    assert again.value is info.value
    assert len(responses.calls) == 1 and recorder.sleeps == []
    assert pacer.summary.requests == 1  # the fast-failed send is not counted as a request


def test_a_transport_error_propagates_and_is_not_recorded() -> None:
    pacer, _ = _pacer()
    session = requests.Session()

    def broken_send(request: requests.PreparedRequest, **kwargs: Any) -> requests.Response:
        raise requests.ConnectionError("connection reset")

    session.send = broken_send  # type: ignore[method-assign]
    pacer.install(session)
    with pytest.raises(requests.ConnectionError):
        session.get(URL)
    assert pacer.stopped is None and pacer.summary.requests == 0


def test_send_keyword_arguments_and_the_response_object_pass_through_unchanged() -> None:
    pacer, _ = _pacer()
    session = requests.Session()
    seen: dict[str, Any] = {}
    canned = requests.Response()
    canned.status_code = 200
    canned.headers.update(_app(12))

    def fake_send(request: requests.PreparedRequest, **kwargs: Any) -> requests.Response:
        seen.update(kwargs)
        return canned

    session.send = fake_send  # type: ignore[method-assign]
    pacer.install(session)
    assert session.get(URL, timeout=7, stream=True) is canned
    assert seen["timeout"] == 7 and seen["stream"] is True
    assert pacer.summary.peak_utilisation == 12.0


def test_a_successful_streamed_body_is_never_read() -> None:
    class Unreadable(requests.Response):
        @property
        def text(self) -> str:
            raise AssertionError("the pacer read a successful body")

    pacer, _ = _pacer()
    session = requests.Session()
    canned = Unreadable()
    canned.status_code = 200

    def fake_send(request: requests.PreparedRequest, **kwargs: Any) -> requests.Response:
        return canned

    session.send = fake_send  # type: ignore[method-assign]
    pacer.install(session)
    assert session.get(URL) is canned
