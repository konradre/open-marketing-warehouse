"""Round 2 on the pipeline: a run that fails mid-extract or mid-load and the run after it, a second identical
run, an expired version with a package still pending, the marts and campaign-key steps after a load, and the
entry point exactly as the scheduler calls it."""

from __future__ import annotations

import json
import logging
import re
from datetime import date
from pathlib import Path
from typing import Any

import dlt
import pytest
import responses

from omw.pipelines import linkedin_ads as pipeline_module
from omw.pipelines.linkedin_ads import LEADS_SQL, MARTS_SQL, PIPELINE_NAME, build_pipeline, main, run_daily
from omw.scheduler.jobs import JOBS
from omw.sources.linkedin_ads import RE_PULL_DAYS, LinkedInAuth, linkedin_ads
from omw.sources.linkedin_ads.analytics import AnalyticsCapError
from omw.sources.linkedin_ads.source import API_BASE
from omw.sources.linkedin_ads.version import VersionExpiredError
from tests.unit.linkedin_ads.conftest import ACCOUNT, fast_session, fixture, register_api

TODAY = date(2026, 10, 5)
OTHER = "598765432"
ANALYTICS = re.compile(re.escape(f"{API_BASE}adAnalytics") + r".*")
LEADS = re.compile(re.escape(f"{API_BASE}leadFormResponses") + r".*")
JSON = "application/json"


def _pipeline(tmp_path: Path, **dummy: Any) -> dlt.Pipeline:
    return dlt.pipeline(
        pipeline_name="linkedin_edge2",
        destination=dlt.destinations.dummy(**(dummy or {"completed_prob": 1.0})),
        dataset_name="linkedin_ads",
        pipelines_dir=str(tmp_path),
    )


def _run(pipeline: dlt.Pipeline, auth: LinkedInAuth, **kwargs: Any) -> dict[str, int]:
    options: dict[str, Any] = {"marts_sql": None, "campaign_keys": False, "account_ids": [ACCOUNT]}
    options.update(kwargs)
    return run_daily(pipeline, today=TODAY, auth=auth, session=fast_session(auth), **options)


def _page(elements: list[dict[str, Any]]) -> str:
    return json.dumps({"elements": elements, "paging": {"start": 0, "count": len(elements)}})


def _two_accounts(mock: Any, other_fails: bool) -> None:
    """The fixture account, and a second one whose analytics answer 500 while ``other_fails``."""
    mock.get(f"{API_BASE}adAccounts/{ACCOUNT}", body=json.dumps({"currency": "EUR"}), content_type=JSON)
    mock.get(f"{API_BASE}adAccounts/{OTHER}", body=json.dumps({"currency": "USD"}), content_type=JSON)
    mock.get(f"{API_BASE}adAccounts", body=json.dumps(fixture("ad_accounts")), content_type=JSON)
    for path in ("adCampaignGroups", "adCampaigns", "creatives"):
        mock.get(f"{API_BASE}adAccounts/{ACCOUNT}/{path}", body=_page([]), content_type=JSON)

    def answer(request: Any) -> tuple[int, dict[str, str], str]:
        url = str(request.url)
        creative = "pivot=CREATIVE" in url
        if f"sponsoredAccount%3A{OTHER})" in url:
            if other_fails:
                return 500, {"Content-Type": JSON}, "{}"
            template = fixture("ad_analytics_creatives" if creative else "ad_analytics")["elements"][0]
            kind = "sponsoredCreative" if creative else "sponsoredCampaign"
            return (
                200,
                {"Content-Type": JSON},
                _page([{**template, "pivotValues": [f"urn:li:{kind}:{OTHER}1"]}]),
            )
        name = "ad_analytics_creatives" if creative else "ad_analytics"
        return 200, {"Content-Type": JSON}, _page(fixture(name)["elements"])

    mock.add_callback(responses.GET, ANALYTICS, callback=answer)


def _serve_again() -> None:
    """A fresh copy of the fixture API: `responses` hands out the paged campaign answers once each."""
    responses.reset()
    register_api(responses)


def _leave_pending(tmp_path: Path, auth: LinkedInAuth) -> None:
    """A run that stopped between normalize and load (the process was killed, the warehouse was down)."""
    pipeline = _pipeline(tmp_path)
    source = linkedin_ads(account_ids=[ACCOUNT], auth=auth, session=fast_session(auth), today=TODAY)
    pipeline.extract(source)
    pipeline.normalize()
    assert pipeline.has_pending_data


# --- partial failure and the run after it ---


def test_an_account_that_fails_mid_extract_loads_nothing_and_the_rerun_loads_every_account_once(
    tmp_path: Path, auth: LinkedInAuth
) -> None:
    """Each account is its own run (slices ruling Q3). When the second account's analytics fail, the run
    fails and nothing of that account loads (no half window, no sync row); the first account loaded whole
    with its own sync row; nothing is left pending, and the next run loads each account once more."""
    with responses.RequestsMock(assert_all_requests_are_fired=False) as mock:
        _two_accounts(mock, other_fails=True)
        with pytest.raises(Exception, match="500"):
            _run(_pipeline(tmp_path), auth, account_ids=[ACCOUNT, OTHER])
    pipeline = _pipeline(tmp_path)
    assert not pipeline.has_pending_data
    (first,) = pipeline.list_completed_load_packages()
    with responses.RequestsMock(assert_all_requests_are_fired=False) as mock:
        _two_accounts(mock, other_fails=False)
        counts = _run(pipeline, auth, account_ids=[ACCOUNT, OTHER])
    assert counts["ad_analytics"] == 7 and counts["ad_analytics_creatives"] == 7
    assert counts["sync_windows"] == 2  # one per account, from this run only
    assert len(pipeline.list_completed_load_packages()) == 3  # the first account's, then one per account
    assert first in pipeline.list_completed_load_packages()


@responses.activate
def test_a_capped_day_that_cannot_be_split_fails_the_run_with_nothing_loaded(
    tmp_path: Path, auth: LinkedInAuth
) -> None:
    register_api(responses, cap=1)  # every response with a row is at the cap
    pipeline = _pipeline(tmp_path)
    with pytest.raises(Exception) as failed:
        _run(pipeline, auth, analytics_cap=1)
    chain: list[BaseException] = []
    error: BaseException | None = failed.value
    while error is not None:
        chain.append(error)
        error = error.__cause__ or error.__context__
    assert any(isinstance(e, AnalyticsCapError) for e in chain)
    assert not pipeline.has_pending_data and pipeline.list_completed_load_packages() == []


@responses.activate
def test_a_package_left_unloaded_is_loaded_first_by_the_next_run(
    tmp_path: Path, auth: LinkedInAuth, caplog: pytest.LogCaptureFixture
) -> None:
    register_api(responses)
    _leave_pending(tmp_path, auth)
    pending = _pipeline(tmp_path).list_normalized_load_packages()
    assert len(pending) == 1
    _serve_again()
    pipeline = _pipeline(tmp_path)
    with caplog.at_level(logging.WARNING, logger="omw.pipelines.linkedin_ads"):
        counts = _run(pipeline, auth)
    assert "loading a pending package" in caplog.text
    completed = pipeline.list_completed_load_packages()
    assert not pipeline.has_pending_data and len(completed) == 2 and min(completed) == pending[0]
    assert counts["ad_analytics"] == 6 and counts["sync_windows"] == 1  # this run's own package


@responses.activate
def test_an_expired_version_refuses_and_keeps_the_pending_package(tmp_path: Path, auth: LinkedInAuth) -> None:
    register_api(responses)
    _leave_pending(tmp_path, auth)
    pending = _pipeline(tmp_path).list_normalized_load_packages()
    calls = len(responses.calls)
    with pytest.raises(VersionExpiredError):
        run_daily(
            _pipeline(tmp_path), today=date(2028, 1, 1), auth=auth, account_ids=[ACCOUNT], marts_sql=None
        )
    pipeline = _pipeline(tmp_path)
    assert (
        pipeline.list_normalized_load_packages() == pending and pipeline.list_completed_load_packages() == []
    )
    assert len(responses.calls) == calls  # no request was made


@responses.activate
def test_a_second_identical_run_loads_the_same_rows_and_keeps_the_schema(
    tmp_path: Path, auth: LinkedInAuth
) -> None:
    register_api(responses)
    pipeline = _pipeline(tmp_path)
    first = _run(pipeline, auth, leads=True)
    schema = pipeline.default_schema.version_hash
    tables = set(pipeline.default_schema.data_table_names())
    _serve_again()
    second = _run(pipeline, auth, leads=True)
    data = {name: count for name, count in first.items() if not name.startswith("_dlt")}
    assert data == {name: count for name, count in second.items() if not name.startswith("_dlt")}
    assert data["lead_form_responses"] == 3 and data["ad_analytics"] == 6 and data["sync_windows"] == 1
    assert pipeline.default_schema.version_hash == schema
    assert set(pipeline.default_schema.data_table_names()) == tables
    assert len(pipeline.list_completed_load_packages()) == 2 and not pipeline.has_pending_data


# --- after the load: the marts views and the campaign keys ---


@pytest.mark.parametrize(
    ("leads", "lead_rows", "table_exists", "applied"),
    [
        (False, True, True, [MARTS_SQL]),
        (True, True, False, [MARTS_SQL, LEADS_SQL]),
        (True, False, True, [MARTS_SQL, LEADS_SQL]),  # a quiet week: the view over earlier leads stays
        (True, False, False, [MARTS_SQL]),  # no lead was ever loaded: no table to put a view over
    ],
)
@responses.activate
def test_the_leads_view_is_applied_only_when_there_is_a_leads_table(
    tmp_path: Path,
    auth: LinkedInAuth,
    monkeypatch: pytest.MonkeyPatch,
    leads: bool,
    lead_rows: bool,
    table_exists: bool,
    applied: list[Path],
) -> None:
    register_api(responses)
    if not lead_rows:
        responses.replace(responses.GET, LEADS, body=_page([]), content_type=JSON)
    events: list[Any] = []
    monkeypatch.setattr(pipeline_module, "apply_marts", lambda _p, sql: events.append(sql))
    monkeypatch.setattr(pipeline_module, "raw_table_exists", lambda _p, table: table_exists)
    monkeypatch.setattr(
        pipeline_module, "sync_after_load", lambda _p, source: events.append(("keys", source))
    )
    _run(_pipeline(tmp_path), auth, leads=leads, marts_sql=MARTS_SQL, campaign_keys=True)
    assert events == [*applied, ("keys", "linkedin_ads")]  # the campaign keys come last, once


@responses.activate
def test_without_campaign_keys_the_keys_are_not_synced(
    tmp_path: Path, auth: LinkedInAuth, monkeypatch: pytest.MonkeyPatch
) -> None:
    register_api(responses)
    called: list[str] = []
    monkeypatch.setattr(pipeline_module, "sync_after_load", lambda _p, source: called.append(source))
    _run(_pipeline(tmp_path), auth, campaign_keys=False)
    assert called == []


# --- the entry point as the scheduler runs it ---


def _capture(monkeypatch: pytest.MonkeyPatch) -> list[dict[str, Any]]:
    calls: list[dict[str, Any]] = []
    monkeypatch.setattr(pipeline_module, "build_pipeline", lambda: "pipeline")
    monkeypatch.setattr(pipeline_module, "run_daily", lambda pipeline, **kw: calls.append(kw) or {"x": 1})
    monkeypatch.delenv("SOURCES__LINKEDIN_ADS__LEADS", raising=False)
    return calls


def test_the_scheduled_job_runs_the_daily_re_pull_through_main(monkeypatch: pytest.MonkeyPatch) -> None:
    calls = _capture(monkeypatch)
    (job,) = [job for job in JOBS if job.source == "linkedin_ads"]
    assert job.module == pipeline_module.__name__ and job.kind == "sync"
    assert main(list(job.argv)) == 0
    assert calls == [{"days": RE_PULL_DAYS, "leads": False}]


def test_leads_come_from_the_flag_or_the_configuration(monkeypatch: pytest.MonkeyPatch) -> None:
    calls = _capture(monkeypatch)
    assert main(["daily", "--leads", "--days", "3"]) == 0
    monkeypatch.setenv("SOURCES__LINKEDIN_ADS__LEADS", "true")
    assert main(["daily"]) == 0
    assert calls == [{"days": 3, "leads": True}, {"days": RE_PULL_DAYS, "leads": True}]


def test_the_pipeline_the_scheduler_attaches_to_is_the_one_main_builds(tmp_path: Path) -> None:
    """LiveMode reads the row counts back with ``dlt.attach(module.PIPELINE_NAME)``."""
    pipeline = build_pipeline(pipelines_dir=str(tmp_path), destination=dlt.destinations.dummy())
    assert pipeline.pipeline_name == PIPELINE_NAME and pipeline.dataset_name == "linkedin_ads"
    assert Path(pipeline.pipelines_dir) == tmp_path
