"""Round-2: the pacer where production installs it, around dlt's retrying session and under the Meta SDK.

``paced_session`` (``omw/sources/meta_ads/api.py``) promises "the pacer wrapped around every send", and
DESIGN.md §5 says to read the usage headers "on every response" and to treat a rate-limit error "as a stop,
not a retry storm". dlt retries 429 and 5xx inside ``session.send``; these tests check what the pacer sees
from that stack. No network: ``responses`` answers every call, and the retry backoff sleep is recorded.
"""

from __future__ import annotations

import json
import re
import time
from collections.abc import Iterator

import pytest
import requests
import responses

from omw.pacing import MetaPacer, PacerConfig, PacerStop, StopReason
from omw.pacing.headers import APP_USAGE
from omw.sources.meta_ads.api import connect, paced_session

ACCOUNT = "100000000000001"
URL = f"https://graph.facebook.com/v26.0/act_{ACCOUNT}/insights"
ANY_GRAPH = re.compile(r"https://graph\.facebook\.com/.*")


class Recorder:
    def __init__(self) -> None:
        self.sleeps: list[float] = []

    def __call__(self, seconds: float) -> None:
        self.sleeps.append(seconds)


@pytest.fixture
def backoff(monkeypatch: pytest.MonkeyPatch) -> Recorder:
    """dlt's retry backoff (tenacity sleeps through ``time.sleep``), recorded instead of waited."""
    recorder = Recorder()
    monkeypatch.setattr(time, "sleep", recorder)
    return recorder


@pytest.fixture
def mocked() -> Iterator[responses.RequestsMock]:
    with responses.RequestsMock(assert_all_requests_are_fired=False) as mock:
        yield mock


def _pacer() -> tuple[MetaPacer, Recorder]:
    recorder = Recorder()
    return MetaPacer(PacerConfig(slow_at=75, stop_at=95, max_sleep_seconds=100), sleep=recorder), recorder


def _app(pct: float) -> dict[str, str]:
    return {APP_USAGE: json.dumps({"call_count": pct})}


def _error(code: int, message: str = "limit") -> str:
    return json.dumps({"error": {"code": code, "message": message}})


# ---- behind dlt's retrying session ------------------------------------------------------------------


@pytest.mark.xfail(
    strict=True,
    reason="BUG: paced_session installs the pacer OUTSIDE dlt's retry wrapper; a 429 carrying "
    "rate-limit code 613 is retried max_attempts times with backoff before the pacer sees it "
    "(a retry storm at the limit, against DESIGN.md §5)",
)
def test_a_429_rate_limit_is_a_stop_after_one_call_not_a_retry_storm(
    mocked: responses.RequestsMock, backoff: Recorder
) -> None:
    pacer, sleeps = _pacer()
    mocked.get(URL, body=_error(613, "Calls to this api have exceeded the rate limit."), status=429)
    session = paced_session(pacer, "synthetic-token", max_attempts=3)
    with pytest.raises(PacerStop) as info:
        session.get(URL)
    assert info.value.reason is StopReason.RATE_LIMITED
    assert len(mocked.calls) == 1
    assert backoff.sleeps == [] and sleeps.sleeps == []


@pytest.mark.xfail(
    strict=True,
    reason="BUG: usage headers on a response that dlt retries (a 503 at 97%) never reach the pacer; it "
    "only sees the last attempt, so a stop-level reading is lost and the next call goes out anyway",
)
def test_a_stop_level_reading_on_a_retried_response_still_stops_the_run(
    mocked: responses.RequestsMock, backoff: Recorder
) -> None:
    pacer, _ = _pacer()
    mocked.get(URL, body="<html>upstream</html>", status=503, headers=_app(97))
    mocked.get(URL, json={"data": []}, headers=_app(10))
    session = paced_session(pacer, "synthetic-token", max_attempts=3)
    with pytest.raises(PacerStop) as info:
        session.get(URL)
    assert info.value.reason is StopReason.UTILISATION and info.value.utilisation == 97.0
    assert len(mocked.calls) == 1


def test_a_400_rate_limit_is_not_retried_by_dlt_and_stops_at_once(
    mocked: responses.RequestsMock, backoff: Recorder
) -> None:
    pacer, _ = _pacer()
    mocked.get(URL, body=_error(80004, "too many calls"), status=400, headers=_app(40))
    session = paced_session(pacer, "synthetic-token", max_attempts=3)
    with pytest.raises(PacerStop) as info:
        session.get(URL)
    assert info.value.reason is StopReason.RATE_LIMITED and info.value.utilisation == 40.0
    with pytest.raises(PacerStop):
        session.get(URL)
    assert len(mocked.calls) == 1 and backoff.sleeps == []


def test_a_transient_code_is_retried_and_the_recovered_page_is_paced_once(
    mocked: responses.RequestsMock, backoff: Recorder
) -> None:
    pacer, sleeps = _pacer()
    mocked.get(URL, body=_error(2, "Service temporarily unavailable"), status=500, headers=_app(20))
    mocked.get(URL, json={"data": [{"spend": "1.00"}]}, headers=_app(85))
    session = paced_session(pacer, "synthetic-token", max_attempts=3)
    response = session.get(URL)
    assert response.status_code == 200 and response.json()["data"] == [{"spend": "1.00"}]
    assert len(mocked.calls) == 2 and len(backoff.sleeps) == 1
    assert pacer.summary.requests == 1 and sleeps.sleeps == [50.0]  # 85% on the page that came back


def test_an_exhausted_5xx_retry_hands_the_last_response_to_the_caller(
    mocked: responses.RequestsMock, backoff: Recorder
) -> None:
    pacer, _ = _pacer()
    mocked.get(URL, body="<html>bad gateway</html>", status=502, headers=_app(30))
    session = paced_session(pacer, "synthetic-token", max_attempts=2)
    response = session.get(URL)
    assert response.status_code == 502
    assert len(mocked.calls) == 2 and pacer.stopped is None
    assert pacer.summary.peak_utilisation == 30.0


def test_the_token_is_sent_as_a_query_parameter_on_every_paced_call(
    mocked: responses.RequestsMock, backoff: Recorder
) -> None:
    pacer, _ = _pacer()
    mocked.get(URL, json={"data": []}, headers=_app(5))
    session = paced_session(pacer, "synthetic-token", max_attempts=1)
    session.get(URL, params={"level": "campaign"})
    query = mocked.calls[0].request.url or ""
    assert "access_token=synthetic-token" in query and "level=campaign" in query


# ---- under the Meta SDK -----------------------------------------------------------------------------


def _unpaced() -> requests.Session:
    return requests.Session()


def test_an_sdk_call_through_a_shared_paced_session_is_paced_exactly_once(
    mocked: responses.RequestsMock,
) -> None:
    pacer, sleeps = _pacer()
    mocked.get(ANY_GRAPH, json={"id": f"act_{ACCOUNT}", "name": "Synthetic"}, headers=_app(85))
    shared = paced_session(pacer, "synthetic-token", session=_unpaced())
    first = connect(ACCOUNT, "synthetic-token", pacer, api_version="v26.0", session=shared)
    second = connect("act_100000000000002", "synthetic-token", pacer, api_version="v26.0", session=shared)
    first.api_get(fields=["name"])
    second.api_get(fields=["name"])
    assert len(mocked.calls) == 2
    assert pacer.summary.requests == 2 and sleeps.sleeps == [50.0, 50.0]  # one sleep per call, not two


def test_a_rate_limit_inside_an_sdk_call_surfaces_as_a_pacer_stop_not_an_sdk_error(
    mocked: responses.RequestsMock,
) -> None:
    pacer, _ = _pacer()
    mocked.get(ANY_GRAPH, body=_error(17, "User request limit reached"), status=400)
    account = connect(
        ACCOUNT,
        "synthetic-token",
        pacer,
        api_version="v26.0",
        session=paced_session(pacer, "synthetic-token", session=_unpaced()),
    )
    with pytest.raises(PacerStop) as info:
        account.api_get(fields=["name"])
    assert info.value.reason is StopReason.RATE_LIMITED and "User request limit reached" in info.value.detail
    with pytest.raises(PacerStop):
        account.api_get(fields=["name"])
    assert len(mocked.calls) == 1
