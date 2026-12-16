"""Round-2 edge cases for the pacer's decisions and its record: config gaps, the shape of the sleep curve,
status and value boundaries, hostile bodies, a second identical run, and what reaches ``ops``.
"""

from __future__ import annotations

import json
import math
import threading
from typing import Any

import pytest
import requests

from omw.pacing import MetaPacer, PacerConfig, PacerStop, StopReason
from omw.pacing.headers import APP_USAGE, BUSINESS_USE_CASE_USAGE, INSIGHTS_THROTTLE
from omw.pacing.pacer import rate_limit_error
from omw.pipelines.meta_ads import pacing_events
from tests.unit.pacing.conftest import recorded

URL = "https://graph.facebook.com/v26.0/act_100000000000001/insights"
DEEP = "[" * 100_000 + "]" * 100_000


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
    return json.dumps({"error": {"code": code, "message": message}})


# ---- configuration ----------------------------------------------------------------------------------


@pytest.mark.xfail(
    strict=True,
    reason="BUG: PacerConfig rejects NaN thresholds but accepts a NaN max_sleep_seconds (nan < 0 is "
    "False); every delay becomes NaN and the pacer silently never sleeps above slow_at",
)
def test_a_nan_max_sleep_is_rejected() -> None:
    with pytest.raises(ValueError):
        PacerConfig(max_sleep_seconds=float("nan"))


@pytest.mark.xfail(
    strict=True,
    reason="BUG: PacerConfig accepts an infinite max_sleep_seconds; the first sleep above slow_at is "
    "time.sleep(inf), which raises OverflowError mid-run",
)
def test_an_infinite_max_sleep_is_rejected() -> None:
    with pytest.raises(ValueError):
        PacerConfig(max_sleep_seconds=float("inf"))


def test_the_default_config_is_shared_by_value_not_by_state() -> None:
    first, second = MetaPacer(), MetaPacer()
    assert first.config == second.config == PacerConfig()
    first.summary.requests = 3
    assert second.summary.requests == 0


# ---- the sleep curve --------------------------------------------------------------------------------


@pytest.mark.parametrize(("slow_at", "stop_at", "most"), [(75, 95, 300), (0, 100, 60), (50, 51, 1000)])
def test_the_sleep_never_falls_as_utilisation_rises_and_stays_within_bounds(
    slow_at: float, stop_at: float, most: float
) -> None:
    pacer, _ = _pacer(slow_at=slow_at, stop_at=stop_at, max_sleep_seconds=most)
    grid = [n / 100 for n in range(-1000, 20_001)]  # -10% .. 200% in 0.01 steps
    sleeps = [pacer.sleep_for(pct) for pct in grid]
    assert all(0.0 <= s <= most for s in sleeps)
    assert all(a <= b for a, b in zip(sleeps, sleeps[1:], strict=False))
    assert pacer.sleep_for(slow_at) == 0.0
    assert pacer.sleep_for(stop_at) == most


def test_the_sleep_is_linear_between_the_thresholds() -> None:
    pacer, _ = _pacer(slow_at=60, stop_at=90, max_sleep_seconds=120)
    for pct in (61, 67.5, 75, 82.25, 89):
        assert pacer.sleep_for(pct) == pytest.approx((pct - 60) / 30 * 120, abs=0.0005)


def test_a_huge_finite_utilisation_stops_without_sleeping_or_raising_anything_else() -> None:
    pacer, recorder = _pacer()
    decision = pacer.check(200, {APP_USAGE: '{"call_count": 1.7e308}'})
    assert decision.stop is StopReason.UTILISATION and decision.sleep_seconds == 0.0
    with pytest.raises(PacerStop):
        pacer.apply(decision)
    assert recorder.sleeps == [] and pacer.summary.peak_utilisation == 1.7e308


def test_a_negative_utilisation_neither_sleeps_nor_lowers_the_recorded_peak() -> None:
    pacer, recorder = _pacer()
    pacer.apply(pacer.check(200, _app(-40)))
    assert recorder.sleeps == [] and pacer.stopped is None
    assert pacer.summary.peak_utilisation == 0.0


def test_a_huge_regain_time_is_a_block_with_a_readable_detail() -> None:
    pacer, _ = _pacer()
    headers = {
        BUSINESS_USE_CASE_USAGE: json.dumps(
            {"1": [{"type": "ads_insights", "call_count": 2, "estimated_time_to_regain_access": 1e18}]}
        )
    }
    decision = pacer.check(200, headers)
    assert decision.stop is StopReason.ACCESS_BLOCKED
    assert f"about {int(1e18)} min" in decision.detail


# ---- error status and body boundaries ---------------------------------------------------------------


def test_status_399_is_never_parsed_and_400_is() -> None:
    assert rate_limit_error(399, _error(4)) is None
    assert rate_limit_error(400, _error(4)) == (4, "limit")


@pytest.mark.parametrize("status", [600, 999])
def test_a_status_beyond_the_5xx_range_is_still_an_error_status(status: int) -> None:
    assert rate_limit_error(status, _error(17)) == (17, "limit")


@pytest.mark.parametrize("code", [True, 4.0, [4], {"code": 4}])
def test_a_code_that_is_not_an_integer_is_not_a_rate_limit(code: object) -> None:
    assert rate_limit_error(400, json.dumps({"error": {"code": code}})) is None


def test_a_rate_limit_message_with_unicode_and_newlines_is_kept_verbatim() -> None:
    message = "Zu viele Aufrufe — bitte warten\nline two"
    pacer, _ = _pacer()
    decision = pacer.check(400, {}, _error(80004, message))
    assert decision.detail == f"Graph API error 80004: {message}"


def test_a_non_string_message_is_rendered_not_fatal() -> None:
    body = json.dumps({"error": {"code": 4, "message": {"text": "nested"}}})
    assert rate_limit_error(400, body) == (4, "{'text': 'nested'}")


@pytest.mark.xfail(
    strict=True,
    reason="BUG: rate_limit_error catches ValueError only; a deeply nested error body raises "
    "RecursionError out of MetaPacer.check instead of returning 'not a rate limit'",
)
def test_a_deeply_nested_error_body_is_not_a_rate_limit_and_not_fatal() -> None:
    assert rate_limit_error(502, DEEP) is None


@pytest.mark.xfail(
    strict=True,
    reason="BUG: a usage header holding an integer too large for a float raises OverflowError through "
    "MetaPacer.check; the response is lost and the run fails instead of being paced",
)
def test_check_survives_an_oversized_integer_in_a_usage_header() -> None:
    pacer, _ = _pacer()
    headers = {
        APP_USAGE: '{"call_count": 1' + "0" * 400 + "}",
        INSIGHTS_THROTTLE: json.dumps({"app_id_util_pct": 20}),
    }
    assert pacer.check(200, headers).utilisation == 20.0


# ---- a second identical run -------------------------------------------------------------------------


def _drive(pacer: MetaPacer) -> int | None:
    for index, response in enumerate(recorded("headers_rising")):
        try:
            pacer.apply(pacer.check(response["status"], response["headers"]))
        except PacerStop:
            return index
    return None


def test_a_second_identical_run_with_a_fresh_pacer_decides_exactly_the_same() -> None:
    first, first_sleeps = _pacer(slow_at=75, stop_at=95, max_sleep_seconds=300)
    second, second_sleeps = _pacer(slow_at=75, stop_at=95, max_sleep_seconds=300)
    assert _drive(first) == _drive(second) == 5
    assert first.summary == second.summary
    assert first_sleeps.sleeps == second_sleeps.sleeps


def test_a_pacer_reused_after_a_stop_stays_stopped_for_the_next_run() -> None:
    pacer, _ = _pacer()
    assert _drive(pacer) == 5
    stop = pacer.stopped
    session = requests.Session()
    calls: list[object] = []

    def counting_send(request: requests.PreparedRequest, **kwargs: Any) -> requests.Response:
        calls.append(request)
        raise AssertionError("a stopped pacer reached the network")

    session.send = counting_send  # type: ignore[method-assign]
    pacer.install(session)
    with pytest.raises(PacerStop) as info:
        session.get(URL)
    assert info.value is stop and calls == []


# ---- what reaches ops -------------------------------------------------------------------------------


def test_a_run_that_only_slowed_leaves_one_summary_row() -> None:
    pacer, _ = _pacer(slow_at=75, stop_at=95, max_sleep_seconds=100)
    for response in recorded("headers_recovery"):
        pacer.apply(pacer.check(response["status"], response["headers"]))
    [event] = pacing_events("daily", ["1", "2"], pacer, None)
    assert (event.source, event.account_id, event.mode, event.event, event.reason) == (
        "meta_ads",
        "1,2",
        "daily",
        "slowed",
        "utilisation",
    )
    assert event.sleep_seconds == pacer.summary.total_sleep_seconds == 100.0
    assert event.utilisation == pacer.summary.peak_utilisation
    assert pacer.summary.tier is not None
    assert event.detail == f"2 sleeps over {pacer.summary.requests} requests; tier {pacer.summary.tier}"


def test_a_slowed_run_without_any_tier_header_says_the_tier_is_unknown() -> None:
    pacer, _ = _pacer(slow_at=75, stop_at=95, max_sleep_seconds=100)
    for pct in (10, 85):
        pacer.apply(pacer.check(200, _app(pct)))
    [event] = pacing_events("daily", ["1"], pacer, None)
    assert event.detail == "1 sleeps over 2 requests; tier unknown"
    assert event.utilisation == 85.0 and event.sleep_seconds == 50.0


def test_a_run_that_slowed_then_stopped_leaves_only_the_stop_row_with_the_total_sleep() -> None:
    pacer, _ = _pacer(slow_at=75, stop_at=95, max_sleep_seconds=300)
    assert _drive(pacer) == 5
    events = pacing_events("weekly", ["1"], pacer, pacer.stopped)
    assert [e.event for e in events] == ["stopped"]
    assert events[0].reason == "utilisation" and events[0].utilisation == 97.0
    assert events[0].sleep_seconds == 435.0


def test_a_quiet_run_leaves_no_row() -> None:
    pacer, _ = _pacer()
    for pct in (5, 30, 75):  # 75 is slow_at itself: no sleep
        pacer.apply(pacer.check(200, _app(pct)))
    assert pacing_events("hourly", ["1"], pacer, None) == []


def test_a_rate_limit_before_any_usage_header_is_recorded_at_zero_utilisation() -> None:
    pacer, _ = _pacer()
    with pytest.raises(PacerStop) as info:
        pacer.apply(pacer.check(400, {}, _error(4, "Application request limit reached")))
    [event] = pacing_events("daily", ["1"], pacer, info.value)
    assert event.reason == "rate_limited" and event.utilisation == 0.0 and event.sleep_seconds == 0.0
    assert event.detail == "Graph API error 4: Application request limit reached"
    assert not math.isnan(event.utilisation)


# ---- several threads on one paced session -----------------------------------------------------------


def test_after_a_stop_every_thread_fails_fast_with_the_same_stop() -> None:
    pacer, _ = _pacer()
    session = requests.Session()
    sent: list[object] = []
    lock = threading.Lock()

    def fake_send(request: requests.PreparedRequest, **kwargs: Any) -> requests.Response:
        with lock:
            sent.append(request)
        response = requests.Response()
        response.status_code = 400
        response._content = _error(613).encode()
        return response

    session.send = fake_send  # type: ignore[method-assign]
    pacer.install(session)
    with pytest.raises(PacerStop) as first:
        session.get(URL)

    seen: list[BaseException] = []
    barrier = threading.Barrier(8)

    def worker() -> None:
        barrier.wait()
        for _ in range(25):
            try:
                session.get(URL)
            except PacerStop as stop:
                with lock:
                    seen.append(stop)

    threads = [threading.Thread(target=worker) for _ in range(8)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    assert len(seen) == 200 and all(stop is first.value for stop in seen)
    assert len(sent) == 1 and pacer.summary.requests == 1
