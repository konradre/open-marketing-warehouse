"""Edge cases of the analytics slice: the request-side split under the response cap, a restated day replacing
its slice, an idempotent re-run, and a run that pulled nothing not logged as a sync."""

from __future__ import annotations

import json
import logging
import re
from datetime import date
from decimal import Decimal
from pathlib import Path
from typing import Any

import dlt
import pytest
import responses

from omw.pipelines.linkedin_ads import live_tests, run_daily
from omw.sources.linkedin_ads import LinkedInAuth, linkedin_ads
from omw.sources.linkedin_ads.analytics import CAMPAIGN_BATCH, AnalyticsCapError, fetch_analytics
from omw.sources.linkedin_ads.source import API_BASE
from omw.sources.slices import CLEARED, is_cleared
from omw.sources.windows import Window
from tests.unit.linkedin_ads.capped import CappedAnalytics
from tests.unit.linkedin_ads.conftest import ACCOUNT, fast_session, fixture, register_api

WINDOW = Window(date(2026, 10, 1), date(2026, 10, 3))
ANALYTICS = re.compile(re.escape(f"{API_BASE}adAnalytics") + r".*")
JSON = "application/json"


def _keys(pages: Any) -> list[tuple[int, str]]:
    return sorted((i["dateRange"]["start"]["day"], i["pivotValues"][0]) for page in pages for i in page)


# --- the request-side split ---


def test_an_empty_window_is_one_request_and_one_empty_page() -> None:
    account = CappedAnalytics({}, date(2026, 10, 1), days=3, cap=10)
    assert list(fetch_analytics(account, ACCOUNT, WINDOW, "CREATIVE", cap=10)) == [[]]
    assert len(account.requests) == 1


def test_a_response_of_exactly_the_cap_is_not_trusted() -> None:
    """Ten rows against a cap of ten might be ten of more: the window is asked again in halves."""
    account = CappedAnalytics({"800001": 5}, date(2026, 10, 1), days=2, cap=10)
    window = Window(date(2026, 10, 1), date(2026, 10, 2))
    pages = list(fetch_analytics(account, ACCOUNT, window, "CREATIVE", cap=10))
    assert account.served[0] == 10 and len(account.requests) == 3
    assert _keys(pages) == _keys([account.rows("CREATIVE")]) and all(len(p) < 10 for p in pages)


def test_split_halves_are_asked_oldest_first() -> None:
    account = CappedAnalytics({"800001": 4}, date(2026, 10, 1), days=5, cap=8)
    window = Window(date(2026, 10, 1), date(2026, 10, 5))
    pages = list(fetch_analytics(account, ACCOUNT, window, "CREATIVE", cap=8))
    days = [page[0]["dateRange"]["start"]["day"] for page in pages if page]
    assert days == sorted(days) and _keys(pages) == _keys([account.rows("CREATIVE")])


def test_a_day_with_more_campaigns_than_a_batch_is_asked_in_batches() -> None:
    """120 campaigns active on one day, two creatives each: 240 creative rows against a cap of 150. The
    campaign pivot (120 rows) fits; the creative pivot is asked per batch of ``CAMPAIGN_BATCH`` campaigns."""
    account = CappedAnalytics({str(810000 + n): 2 for n in range(120)}, date(2026, 10, 1), days=1, cap=150)
    day = Window(date(2026, 10, 1), date(2026, 10, 1))
    pages = list(fetch_analytics(account, ACCOUNT, day, "CREATIVE", cap=150))
    assert _keys(pages) == _keys([account.rows("CREATIVE")]) and len(_keys(pages)) == 240
    batches = [p.count("sponsoredCampaign") for p in account.requests if "campaigns=" in p]
    assert batches == [CAMPAIGN_BATCH, CAMPAIGN_BATCH, 120 - 2 * CAMPAIGN_BATCH]


def test_a_creative_day_whose_campaign_lookup_is_itself_at_the_cap_fails() -> None:
    account = CappedAnalytics({str(810000 + n): 1 for n in range(12)}, date(2026, 10, 1), days=1, cap=10)
    day = Window(date(2026, 10, 1), date(2026, 10, 1))
    with pytest.raises(AnalyticsCapError, match="campaign pivot cannot be split further"):
        list(fetch_analytics(account, ACCOUNT, day, "CREATIVE", cap=10))


def test_a_capped_creative_day_is_never_dropped_when_no_campaign_is_found() -> None:
    """The creative pivot said the day has at least ``cap`` rows; the campaign pivot of the same day came back
    empty (LinkedIn settles the pivots apart). Loading zero rows for that day is a slice silently short."""
    capped = [
        {
            "dateRange": {"start": {"year": 2026, "month": 10, "day": 1}},
            "pivotValues": [f"urn:li:sponsoredCreative:{900000 + n}"],
        }
        for n in range(10)
    ]

    def fetch(path: str) -> list[dict[str, Any]]:
        return [] if "pivot=CAMPAIGN" in path else capped

    day = Window(date(2026, 10, 1), date(2026, 10, 1))
    loaded: list[Any] = []
    with pytest.raises(AnalyticsCapError):
        loaded.extend(fetch_analytics(fetch, ACCOUNT, day, "CREATIVE", cap=10))
    assert not loaded


# --- restatement: the slice is replaced, never duplicated ---


def _answer_with(elements: list[dict[str, Any]]) -> Any:
    def answer(request: Any) -> tuple[int, dict[str, str], str]:
        return 200, {"Content-Type": JSON}, json.dumps({"elements": elements, "paging": {"start": 0}})

    return answer


def _pull(auth: LinkedInAuth, window: Window, elements: list[dict[str, Any]]) -> tuple[list[Any], list[str]]:
    """One sync of ``ad_analytics`` against ``elements``: its rows and the merge key it declares."""
    with responses.RequestsMock() as mock:
        mock.get(f"{API_BASE}adAccounts/{ACCOUNT}", body=json.dumps({"currency": "EUR"}), content_type=JSON)
        mock.add_callback(responses.GET, ANALYTICS, callback=_answer_with(elements))
        source = linkedin_ads(account_ids=[ACCOUNT], auth=auth, session=fast_session(auth), window=window)
        resource = source.resources["ad_analytics"]
        rows = list(resource)
    hints: dict[str, Any] = dict(resource.compute_table_schema())
    assert hints["write_disposition"] == "merge" and hints["x-merge-strategy"] == "delete-insert"
    assert hints["columns"][CLEARED].get("hard_delete") is True
    return rows, [name for name, column in hints["columns"].items() if column.get("merge_key")]


def _load(table: list[dict[str, Any]], rows: list[dict[str, Any]], merge_key: list[str]) -> list[Any]:
    """dlt's ``delete-insert`` with a ``merge_key``: rows sharing a key value with the new rows are deleted,
    then the new rows inserted, except those the ``hard_delete`` column flags (dlthub.com/docs, merge
    loading; ``tests/unit/test_slices.py`` checks it against the SQL dlt runs on ClickHouse)."""
    fresh = {tuple(r[k] for k in merge_key) for r in rows}
    kept = [r for r in table if tuple(r[k] for k in merge_key) not in fresh]
    return kept + [r for r in rows if not is_cleared(r)]


def _slice(table: list[dict[str, Any]], day: int) -> list[tuple[str, int, Decimal]]:
    return sorted((r["campaign_id"], r["impressions"], r["cost"]) for r in table if r["date"].day == day)


def test_a_restated_day_replaces_its_rows_and_a_rerun_is_idempotent(auth: LinkedInAuth) -> None:
    first, key = _pull(auth, WINDOW, fixture("ad_analytics")["elements"])
    table = _load([], first, key)
    assert len(table) == 6
    again, _ = _pull(auth, WINDOW, fixture("ad_analytics")["elements"])
    assert sorted(map(str, _load(table, again, key))) == sorted(
        map(str, table)
    )  # same window twice: same rows
    restated, _ = _pull(
        auth,
        Window(date(2026, 10, 2), date(2026, 10, 2)),
        fixture("ad_analytics_restated_2026-10-02")["elements"],
    )
    after = _load(table, restated, key)
    assert len(after) == 6  # replaced, not appended
    assert _slice(after, 2) == [
        ("800001", 18900, Decimal("224.10")),
        ("800002", 9250, Decimal("151.50")),
    ]
    assert _slice(after, 1) == _slice(table, 1) and _slice(after, 3) == _slice(table, 3)


def test_a_day_that_comes_back_empty_in_the_re_pulled_window_is_cleared(auth: LinkedInAuth) -> None:
    """DESIGN §4: a sync replaces the (source, report, window) slice. LinkedIn returns no row for a day with
    no activity left (for example after an invalid-click credit), so the re-pull of the same window has days
    1 and 2 only; day 3 must not keep the spend of the earlier pull."""
    elements = fixture("ad_analytics")["elements"]
    first, key = _pull(auth, WINDOW, elements)
    table = _load([], first, key)
    assert _slice(table, 3)
    later = [e for e in elements if e["dateRange"]["start"]["day"] != 3]
    again, _ = _pull(auth, WINDOW, later)
    assert _slice(_load(table, again, key), 3) == []


# --- the pipeline: a run that pulled nothing is not a sync ---


def _pipeline(tmp_path: Path) -> dlt.Pipeline:
    return dlt.pipeline(
        pipeline_name="linkedin_edge",
        destination=dlt.destinations.dummy(completed_prob=1.0),
        dataset_name="linkedin_ads",
        pipelines_dir=str(tmp_path),
    )


@responses.activate
def test_a_window_that_pulls_no_analytics_is_not_logged_as_a_sync(tmp_path: Path, auth: LinkedInAuth) -> None:
    """dlt-custom-source: zero rows for a window that should have data is a failure, not a success. The
    freshness check reads the ``sync_windows`` log (omw.pipelines.sync_log), so that row must not be written:
    the other pipelines pass ``require_rows`` for their core grain."""
    register_api(responses, cap=15_000)  # adAnalytics answers by date range: nothing in late November
    try:
        counts = run_daily(
            _pipeline(tmp_path),
            today=date(2026, 12, 1),
            account_ids=[ACCOUNT],
            auth=auth,
            session=fast_session(auth),
            marts_sql=None,
        )
    except Exception:  # failing the run outright is also correct
        return
    assert counts.get("ad_analytics", 0) == 0 and counts.get("campaigns") == 3  # the pull was empty
    assert counts.get("sync_windows", 0) == 0


def test_an_account_with_no_live_campaign_and_no_analytics_is_still_a_sync(
    tmp_path: Path, auth: LinkedInAuth, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Every campaign of the account is paused: an empty window is the right answer, not a failed pull."""
    from tests.unit.linkedin_ads import conftest

    recorded = conftest.body

    def paused(name: str) -> str:
        text = recorded(name)
        return (
            text.replace('"status": "ACTIVE"', '"status": "PAUSED"')
            if name.startswith("campaigns_")
            else text
        )

    monkeypatch.setattr(conftest, "body", paused)
    with responses.RequestsMock(assert_all_requests_are_fired=False) as mock:
        register_api(mock, cap=15_000)  # adAnalytics answers by date range: nothing in late November
        counts = run_daily(
            _pipeline(tmp_path),
            today=date(2026, 12, 1),
            account_ids=[ACCOUNT],
            auth=auth,
            session=fast_session(auth),
            marts_sql=None,
            campaign_keys=False,
        )
    assert counts.get("ad_analytics", 0) == 0 and counts.get("campaigns") == 3
    assert counts["sync_windows"] == 1


def test_an_account_whose_campaign_groups_are_all_paused_is_still_a_sync(
    tmp_path: Path, auth: LinkedInAuth, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A campaign keeps reading ``ACTIVE`` inside a paused campaign group, yet it cannot deliver: with every
    group of the account paused, an empty window is the right answer, not a failed pull."""
    from tests.unit.linkedin_ads import conftest

    recorded = conftest.body

    def paused_groups(name: str) -> str:
        text = recorded(name)
        return text.replace('"status": "ACTIVE"', '"status": "PAUSED"') if name == "campaign_groups" else text

    monkeypatch.setattr(conftest, "body", paused_groups)
    with responses.RequestsMock(assert_all_requests_are_fired=False) as mock:
        register_api(mock, cap=15_000)  # adAnalytics answers by date range: nothing in late November
        counts = run_daily(
            _pipeline(tmp_path),
            today=date(2026, 12, 1),
            account_ids=[ACCOUNT],
            auth=auth,
            session=fast_session(auth),
            marts_sql=None,
            campaign_keys=False,
        )
    assert counts.get("ad_analytics", 0) == 0 and counts.get("campaign_groups") == 2
    assert counts["sync_windows"] == 1


def test_an_account_whose_creatives_are_all_paused_is_still_a_sync(
    tmp_path: Path, auth: LinkedInAuth, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Every campaign and campaign group reads ``ACTIVE``, but every creative of the account is paused: no
    creative can serve, so an empty window is the right answer, not a failed pull."""
    from tests.unit.linkedin_ads import conftest

    recorded = conftest.body

    def paused_creatives(name: str) -> str:
        text = recorded(name)
        return (
            text.replace('"intendedStatus": "ACTIVE"', '"intendedStatus": "PAUSED"')
            if name == "creatives"
            else text
        )

    monkeypatch.setattr(conftest, "body", paused_creatives)
    with responses.RequestsMock(assert_all_requests_are_fired=False) as mock:
        register_api(mock, cap=15_000)  # adAnalytics answers by date range: nothing in late November
        counts = run_daily(
            _pipeline(tmp_path),
            today=date(2026, 12, 1),
            account_ids=[ACCOUNT],
            auth=auth,
            session=fast_session(auth),
            marts_sql=None,
            campaign_keys=False,
        )
    assert counts.get("ad_analytics", 0) == 0 and counts.get("creatives") == 2
    assert counts["sync_windows"] == 1


def test_the_creatives_gate_only_a_run_that_pulls_the_campaigns_too() -> None:
    """The creatives join the gate when the same run pulls them beside the campaigns; a run without the
    campaigns gates nothing, so a creatives entry alone could not make an account idle."""
    assert set(live_tests({"campaigns", "campaign_groups", "creatives"})) == {
        "campaigns",
        "campaign_groups",
        "creatives",
    }
    assert set(live_tests({"campaigns"})) == {"campaigns"}
    assert set(live_tests({"creatives", "campaign_groups"})) == {"campaigns"}
    assert live_tests({"campaigns", "creatives"})["creatives"]({"intended_status": "ACTIVE"})
    assert not live_tests({"campaigns", "creatives"})["creatives"]({"intended_status": "PAUSED"})


@responses.activate
def test_a_version_near_sunset_warns_and_still_loads(
    tmp_path: Path, auth: LinkedInAuth, caplog: pytest.LogCaptureFixture
) -> None:
    register_api(responses)
    with caplog.at_level(logging.WARNING, logger="omw.pipelines.linkedin_ads"):
        counts = run_daily(
            _pipeline(tmp_path),
            today=date(2027, 8, 1),
            account_ids=[ACCOUNT],
            auth=auth,
            session=fast_session(auth),
            marts_sql=None,
        )
    assert "plan the bump" in caplog.text and counts["ad_analytics"] == 6
