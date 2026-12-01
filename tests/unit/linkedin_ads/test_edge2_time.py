"""Round 2 on days and the token: the version support window day by day (the round-1 warning fix across year
ends and a leap day, and the check row agreeing with the run), the lead window's UTC milliseconds, the
re-pulled window's edges at month, year and leap-day ends, and the token endpoint's retries (the round-1 fix)
at their bounds."""

from __future__ import annotations

import json
import logging
import re
from datetime import date, timedelta
from typing import Any

import pytest
import requests
import responses

from omw.checks.expiry import expiry_checks
from omw.checks.results import Status
from omw.pipelines.linkedin_ads import run_daily
from omw.sources.linkedin_ads import LinkedInAuth, check_version, linkedin_ads, refresh_access_token
from omw.sources.linkedin_ads.auth import TOKEN_URL, token_session
from omw.sources.linkedin_ads.leads import epoch_ms, lead_responses_path
from omw.sources.linkedin_ads.source import API_BASE, RE_PULL_DAYS
from omw.sources.linkedin_ads.version import VersionExpiredError
from omw.sources.windows import Window
from tests.unit.linkedin_ads.conftest import ACCOUNT, VERSION, body, fast_session

JSON = "application/json"
ANALYTICS = re.compile(re.escape(f"{API_BASE}adAnalytics") + r".*")
_RANGE = re.compile(
    r"dateRange=\(start:\(year:(\d+),month:(\d+),day:(\d+)\),end:\(year:(\d+),month:(\d+),day:(\d+)\)\)"
)


# --- the version support window, every day ---


def test_the_version_status_moves_one_way_day_by_day() -> None:
    """For 202610 (sunset 2027-10-01): quiet until 2027-06-30, warning from 2027-07-01 to 2027-09-30, refused
    from 2027-10-01; the months left never go up, and the warning names them."""
    day, previous = date(2026, 10, 1), None
    expiring: list[date] = []
    while day <= date(2027, 11, 30):
        status = check_version("202610", day)
        assert status.expired == (day >= date(2027, 10, 1))
        if status.expiring:
            expiring.append(day)
            assert status.months_left <= 3 and f"({status.months_left} months)" in status.message
        if previous is not None:
            assert status.months_left <= previous
        previous = status.months_left
        day += timedelta(days=1)
    assert expiring == list(Window(date(2027, 7, 1), date(2027, 9, 30)))


@pytest.mark.parametrize(
    ("version", "first_warning"),
    [
        ("202601", date(2026, 10, 1)),
        ("202602", date(2026, 11, 1)),
        ("202603", date(2026, 12, 1)),  # three months back from a March sunset crosses the year end
        ("202612", date(2027, 9, 1)),
    ],
)
def test_the_warning_starts_three_calendar_months_before_sunset_across_year_ends(
    version: str, first_warning: date
) -> None:
    assert check_version(version, first_warning).expiring
    assert not check_version(version, first_warning - timedelta(days=1)).expiring


def test_a_leap_day_is_judged_like_any_other_day() -> None:
    before_march = check_version("202703", date(2028, 2, 29))  # sunset 2028-03-01: the last supported day
    assert before_march.expiring and not before_march.expired and before_march.months_left == 0
    assert check_version("202703", date(2028, 3, 1)).expired
    april = check_version("202704", date(2028, 2, 29))
    assert april.sunset == date(2028, 4, 1) and april.expiring and april.months_left == 1


class _ReachedError(Exception):
    """The run got past the version gate and asked the pipeline for its pending data."""


class _Pipeline:
    @property
    def has_pending_data(self) -> bool:
        raise _ReachedError


@pytest.mark.parametrize(
    "today", [date(2027, 6, 30), date(2027, 7, 1), date(2027, 9, 30), date(2027, 10, 1), date(2028, 2, 29)]
)
def test_the_expiry_check_and_the_run_agree_on_every_boundary_day(
    today: date, caplog: pytest.LogCaptureFixture
) -> None:
    """The hourly expiry check and the daily run read the same pin: a FAIL row is a refused run, a WARN row a
    run that warns and goes on, a PASS row a run that goes on quietly."""
    (row,) = expiry_checks({"linkedin_ads": None}, today, linkedin_version=VERSION)
    pipeline: Any = _Pipeline()
    with caplog.at_level(logging.WARNING, logger="omw.pipelines.linkedin_ads"):
        if row.status is Status.FAIL:
            with pytest.raises(VersionExpiredError):
                run_daily(pipeline, today=today, version=VERSION)
            return
        with pytest.raises(_ReachedError):
            run_daily(pipeline, today=today, version=VERSION)
    assert ("plan the bump" in caplog.text) == (row.status is Status.WARN)
    assert row.observed == (check_version(VERSION, today).sunset - today).days


# --- the lead window in UTC milliseconds ---


def test_each_day_of_the_lead_window_ends_one_millisecond_before_the_next_begins() -> None:
    """Across leap days and every daylight-saving change (UTC has none): no lead falls between two days."""
    day = date(2024, 1, 1)
    while day <= date(2030, 12, 31):
        start, end = epoch_ms(day), epoch_ms(day, end=True)
        assert end - start == 86_400_000 - 1 and end + 1 == epoch_ms(day + timedelta(days=1))
        day += timedelta(days=1)


def test_a_lead_window_over_the_leap_day_spans_its_days_exactly() -> None:
    path = lead_responses_path(ACCOUNT, Window(date(2028, 2, 28), date(2028, 3, 1)))
    found = re.search(r"submittedAtTimeRange=\(start:(\d+),end:(\d+)\)", path)
    assert found and int(found[2]) - int(found[1]) + 1 == 3 * 86_400_000


# --- the re-pulled window's edges ---


def _every_day(first: date, last: date) -> Any:
    """adAnalytics for an account with one campaign row on every day from ``first`` to ``last``, honouring
    the dateRange asked."""

    def answer(request: Any) -> tuple[int, dict[str, str], str]:
        found = _RANGE.search(str(request.url))
        assert found, request.url
        y1, m1, d1, y2, m2, d2 = (int(p) for p in found.groups())
        asked = Window(max(first, date(y1, m1, d1)), min(last, date(y2, m2, d2)))
        elements = [
            {
                "dateRange": {"start": {"year": d.year, "month": d.month, "day": d.day}},
                "pivotValues": ["urn:li:sponsoredCampaign:800001"],
                "impressions": 10,
                "costInLocalCurrency": "1.00",
            }
            for d in asked
        ]
        return 200, {"Content-Type": JSON}, json.dumps({"elements": elements, "paging": {"start": 0}})

    return answer


@pytest.mark.parametrize(
    ("today", "first", "last"),
    [
        (date(2026, 10, 5), date(2026, 9, 28), date(2026, 10, 4)),  # across a month end
        (date(2027, 1, 1), date(2026, 12, 25), date(2026, 12, 31)),  # new year's day re-pulls the last week
        (date(2028, 3, 1), date(2028, 2, 23), date(2028, 2, 29)),  # the leap day is the last day pulled
        (date(2026, 3, 30), date(2026, 3, 23), date(2026, 3, 29)),  # the day after Europe's clocks move
    ],
)
def test_the_daily_window_is_the_last_seven_complete_days(
    auth: LinkedInAuth, today: date, first: date, last: date
) -> None:
    """SEMANTICS: the last 7 days are re-pulled. Today's partial day is never loaded, and the day before the
    window is not asked for, so its rows are not replaced."""
    with responses.RequestsMock() as mock:
        mock.get(f"{API_BASE}adAccounts/{ACCOUNT}", body=json.dumps({"currency": "EUR"}), content_type=JSON)
        mock.add_callback(responses.GET, ANALYTICS, callback=_every_day(today - timedelta(days=10), today))
        source = linkedin_ads(account_ids=[ACCOUNT], auth=auth, session=fast_session(auth), today=today)
        rows = list(source.resources["ad_analytics"])
    assert sorted(row["date"] for row in rows) == list(Window(first, last))
    assert len(rows) == RE_PULL_DAYS


# --- the token endpoint's retries, at their bounds ---


def _fast_tokens(attempts: int = 3) -> requests.Session:
    return token_session(max_attempts=attempts, backoff_factor=0.0)


@responses.activate
def test_a_token_endpoint_that_stays_down_gives_up_at_the_bound() -> None:
    for _ in range(3):
        responses.post(TOKEN_URL, status=503, body="{}", content_type=JSON)
    responses.post(TOKEN_URL, body=body("token"), content_type=JSON)  # never reached
    with pytest.raises(requests.HTTPError, match="503"):
        refresh_access_token("cid", "secret", "r", session=_fast_tokens())
    assert len(responses.calls) == 3


@responses.activate
def test_a_refusal_after_a_transient_error_is_still_an_access_error_asked_no_more() -> None:
    responses.post(TOKEN_URL, status=503, body="{}", content_type=JSON)
    responses.post(TOKEN_URL, status=401, body=body("token_invalid"), content_type=JSON)
    responses.post(TOKEN_URL, body=body("token"), content_type=JSON)  # a retry of the 401 would get this
    with pytest.raises(PermissionError, match="HTTP 401"):
        refresh_access_token("cid", "secret", "r", session=_fast_tokens())
    assert len(responses.calls) == 2


@responses.activate
def test_a_rate_limited_token_request_is_retried() -> None:
    responses.post(TOKEN_URL, status=429, body=body("rate_limited"), content_type=JSON)
    responses.post(TOKEN_URL, body=body("token"), content_type=JSON)
    token, _ = refresh_access_token("cid", "secret", "r", session=_fast_tokens())
    assert token == "AQV-fresh-access-token" and len(responses.calls) == 2


@responses.activate
def test_a_dropped_connection_to_the_token_endpoint_is_retried() -> None:
    responses.post(TOKEN_URL, body=requests.ConnectionError("connection reset"))
    responses.post(TOKEN_URL, body=body("token"), content_type=JSON)
    token, _ = refresh_access_token("cid", "secret", "r", session=_fast_tokens())
    assert token == "AQV-fresh-access-token" and len(responses.calls) == 2


@responses.activate
def test_the_auth_refreshes_through_the_session_it_was_given_with_secrets_in_the_body_only() -> None:
    responses.post(TOKEN_URL, body=body("token"), content_type=JSON)
    used: list[str] = []

    class Recording(requests.Session):
        def request(self, method: Any, url: Any, *args: Any, **kwargs: Any) -> Any:  # type: ignore[override]
            used.append(str(url))
            return super().request(method, url, *args, **kwargs)

    auth = LinkedInAuth(
        VERSION, client_id="cid", client_secret="s3cret", refresh_token="AQW-r", session=Recording()
    )
    assert auth.token() == "AQV-fresh-access-token" and used == [TOKEN_URL]
    sent = responses.calls[0].request
    assert "s3cret" not in str(sent.url) and "AQW-r" not in str(sent.url)  # never in a logged URL
    assert "client_secret=s3cret" in str(sent.body) and "Authorization" not in sent.headers
