"""Round 2: the pacer under the retries (the round-1 fix ``PacedAdapter``), seen attempt by attempt.

Every attempt the retrying session makes must reach the pacer: its usage headers are read, its delay is
slept, and a stop on any attempt ends the retries at once. ``responses`` stands in for the network.
"""

from __future__ import annotations

import json
import time
from typing import Any

import pytest
import requests
import responses

from omw.pacing import MetaPacer, PacerConfig, PacerStop, StopReason
from omw.sources.meta_ads.api import connect, paced_session, transient_error

URL = "https://graph.facebook.com/v26.0/act_100000000000001/insights"


def _usage(pct: float) -> dict[str, str]:
    return {"x-app-usage": json.dumps({"call_count": pct})}


def _pacer(**config: Any) -> tuple[MetaPacer, list[float]]:
    sleeps: list[float] = []
    return MetaPacer(PacerConfig(**config), sleep=sleeps.append), sleeps


@pytest.fixture
def backoff(monkeypatch: pytest.MonkeyPatch) -> list[float]:
    """The retrying session's backoff waits, recorded instead of slept."""
    waits: list[float] = []
    monkeypatch.setattr(time, "sleep", waits.append)
    return waits


@responses.activate
def test_every_retried_attempt_is_paced_once(backoff: list[float]) -> None:
    """Under the retries, each attempt is one paced response: three attempts, three in the summary."""
    responses.get(URL, json={"error": {"code": 2, "message": "unavailable"}}, status=503)
    responses.get(URL, json={"error": {"code": 2, "message": "unavailable"}}, status=503)
    responses.get(URL, json={"data": []}, status=200)
    pacer, _ = _pacer()
    response = paced_session(pacer, "tok", max_attempts=5).get(URL)
    assert response.ok and len(responses.calls) == 3
    assert pacer.summary.requests == 3 and len(backoff) == 2


@responses.activate
def test_high_usage_on_a_failed_attempt_is_slept_before_the_retry(backoff: list[float]) -> None:
    """The usage headers of a 5xx count: the pacer sleeps on that attempt, not only on the final one."""
    responses.get(URL, json={"error": {"code": 1}}, status=500, headers=_usage(85))
    responses.get(URL, json={"data": []}, status=200, headers=_usage(85))
    pacer, sleeps = _pacer(slow_at=75, stop_at=95, max_sleep_seconds=100)
    assert paced_session(pacer, "tok", max_attempts=3).get(URL).ok
    assert sleeps == [50.0, 50.0] and pacer.summary.sleeps == 2
    assert pacer.summary.peak_utilisation == 85.0


@responses.activate
def test_a_utilisation_stop_on_a_retryable_5xx_ends_the_retries(backoff: list[float]) -> None:
    """A 503 is retryable, but its headers say the app is at the limit: stop there, do not retry into it."""
    for _ in range(4):
        responses.get(URL, json={"error": {"code": 2}}, status=503, headers=_usage(97))
    pacer, _ = _pacer()
    with pytest.raises(PacerStop) as info:
        paced_session(pacer, "tok", max_attempts=4).get(URL)
    assert info.value.reason is StopReason.UTILISATION
    assert len(responses.calls) == 1 and backoff == []


@responses.activate
def test_a_rate_limit_error_on_the_retry_of_a_transient_error_stops_there(backoff: list[float]) -> None:
    responses.get(URL, json={"error": {"code": 1, "message": "unknown"}}, status=500)
    responses.get(URL, json={"error": {"code": 80004, "message": "too many calls"}}, status=400)
    responses.get(URL, json={"data": []}, status=200)
    pacer, _ = _pacer()
    session = paced_session(pacer, "tok", max_attempts=5)
    with pytest.raises(PacerStop) as info:
        session.get(URL)
    assert info.value.reason is StopReason.RATE_LIMITED and "80004" in info.value.detail
    assert len(responses.calls) == 2 and len(backoff) == 1
    with pytest.raises(PacerStop):  # and nothing leaves afterwards
        session.get(URL)
    assert len(responses.calls) == 2


@responses.activate
def test_a_connection_error_is_retried_and_is_not_a_paced_response(backoff: list[float]) -> None:
    responses.get(URL, body=requests.ConnectionError("reset by peer"))
    responses.get(URL, json={"data": []}, status=200)
    pacer, _ = _pacer()
    assert paced_session(pacer, "tok", max_attempts=3).get(URL).ok
    assert len(responses.calls) == 2 and pacer.summary.requests == 1 and pacer.stopped is None


@responses.activate
def test_an_injected_session_is_paced_without_retries(backoff: list[float]) -> None:
    """Fixture mode: the session passed in has no retries; a transient error is surfaced, paced once."""
    responses.get(URL, json={"error": {"code": 2}}, status=503)
    pacer, _ = _pacer()
    session = paced_session(pacer, "tok", session=requests.Session())
    assert session.get(URL).status_code == 503
    assert len(responses.calls) == 1 and pacer.summary.requests == 1 and backoff == []
    assert "access_token=tok" in str(responses.calls[0].request.url)


@pytest.mark.xfail(
    strict=True,
    reason="BUG: transient_error takes a JSON boolean code true for code 1 (bool is an int) and retries",
)
def test_a_boolean_error_code_is_not_a_transient_code() -> None:
    """Round 1 made booleans not count as usage percentages; an error code ``true`` is not code 1 either."""
    response = requests.Response()
    response.status_code = 500
    response._content = json.dumps({"error": {"code": True}}).encode()
    assert not transient_error(response, None)


def test_connect_does_not_double_the_act_prefix_and_uses_the_shared_session() -> None:
    pacer, _ = _pacer()
    shared = paced_session(pacer, "tok", session=requests.Session())
    first = connect("act_100000000000001", "tok", pacer, session=shared)
    second = connect("100000000000002", "tok", pacer, session=shared)
    assert first["id"] == "act_100000000000001" and second["id"] == "act_100000000000002"
    assert first.get_api()._session.requests is shared is second.get_api()._session.requests
