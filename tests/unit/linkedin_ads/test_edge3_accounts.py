"""Round 3 on the per-account runs (slices ruling Q3), with the real source: how ``run_daily`` turns the
configured account ids (arguments or config, ints or strings, repeated, blank, none) into one run per
account, that every account of one run pulls the same window its live gate judges, and that a split account
leaves nothing behind in the load packages while the next run loads it whole."""

from __future__ import annotations

import gzip
import json
from datetime import date
from pathlib import Path
from typing import Any

import dlt
import pytest
import responses

from omw.pipelines import linkedin_ads as pipeline_module
from omw.pipelines.linkedin_ads import run_daily
from omw.pipelines.sync_log import SyncResult
from omw.sources.linkedin_ads import LinkedInAuth
from omw.sources.linkedin_ads import analytics as analytics_module
from omw.sources.linkedin_ads import source as source_module
from omw.sources.linkedin_ads.analytics import SplitDayError
from omw.sources.linkedin_ads.source import API_BASE
from omw.sources.windows import Window
from tests.unit.linkedin_ads.conftest import ACCOUNT, fast_session, fixture
from tests.unit.linkedin_ads.test_edge2_runs import OTHER, _page, _two_accounts

TODAY = date(2026, 10, 5)
RUN_WINDOW = Window(date(2026, 9, 28), date(2026, 10, 4))
ENV = "SOURCES__LINKEDIN_ADS__ACCOUNT_IDS"


class _Recorder:
    """``run_then_log`` faked: records the account ids and window each per-account source would log."""

    def __init__(self) -> None:
        self.runs: list[list[dict[str, Any]]] = []

    def __call__(self, pipeline: Any, source: Any, **kwargs: Any) -> SyncResult:
        rows = list(source.resources["sync_windows"])  # built from the configuration: fetches nothing
        self.runs.append(rows)
        return SyncResult(counts={"ad_analytics": 1, "sync_windows": len(rows)}, logged=True)

    @property
    def accounts(self) -> list[list[str]]:
        return [[row["account_id"] for row in rows] for rows in self.runs]


def _fake_pipeline() -> Any:
    return type("P", (), {"has_pending_data": False, "pipeline_name": "linkedin_ads"})()


def _record(monkeypatch: pytest.MonkeyPatch) -> _Recorder:
    recorder = _Recorder()
    monkeypatch.setattr(pipeline_module, "run_then_log", recorder)
    monkeypatch.delenv(ENV, raising=False)
    return recorder


def _run_recorded(auth: LinkedInAuth, **kwargs: Any) -> dict[str, int]:
    options: dict[str, Any] = {"today": TODAY, "auth": auth, "marts_sql": None, "campaign_keys": False}
    options.update(kwargs)
    return run_daily(_fake_pipeline(), **options)


def _chain(error: BaseException) -> list[BaseException]:
    seen: list[BaseException] = []
    current: BaseException | None = error
    while current is not None and current not in seen:
        seen.append(current)
        current = getattr(current, "exception", None) or current.__cause__ or current.__context__
    return seen


# --- the account ids ---


@pytest.mark.parametrize(
    ("configured", "expected"),
    [
        pytest.param([500000201, 500000202], ["500000201", "500000202"], id="ints"),
        pytest.param(["500000201", 500000202], ["500000201", "500000202"], id="mixed"),
        pytest.param(500000201, ["500000201"], id="one-bare-int"),
        pytest.param("500000201", ["500000201"], id="one-bare-string-never-its-characters"),
        pytest.param(
            ["500000201", " 500000201 ", 500000201, "500000202", "500000201"],
            ["500000201", "500000202"],
            id="repeated-in-every-spelling",
        ),
        pytest.param(("500000203", "500000201"), ["500000203", "500000201"], id="tuple-keeps-the-order"),
    ],
)
def test_each_distinct_account_is_one_run_with_its_id_as_text(
    monkeypatch: pytest.MonkeyPatch, auth: LinkedInAuth, configured: Any, expected: list[str]
) -> None:
    recorder = _record(monkeypatch)
    counts = _run_recorded(auth, account_ids=configured)
    assert recorder.accounts == [[account] for account in expected]
    assert counts["sync_windows"] == len(expected)


def test_no_account_fails_before_anything_runs(monkeypatch: pytest.MonkeyPatch, auth: LinkedInAuth) -> None:
    recorder = _record(monkeypatch)
    marts: list[Any] = []
    monkeypatch.setattr(pipeline_module, "apply_marts", lambda *a: marts.append(a))
    monkeypatch.setattr(pipeline_module, "sync_after_load", lambda *a: marts.append(a))
    with pytest.raises(Exception) as raised:
        _run_recorded(auth, account_ids=[], marts_sql=pipeline_module.MARTS_SQL, campaign_keys=True)
    assert any(
        isinstance(e, ValueError) and "at least one account id" in str(e) for e in _chain(raised.value)
    )
    assert recorder.runs == [] and marts == []


def test_a_blank_id_fails_before_any_account_runs(
    monkeypatch: pytest.MonkeyPatch, auth: LinkedInAuth
) -> None:
    """A trailing comma must not drop silently, and must not let the accounts before it load first."""
    recorder = _record(monkeypatch)
    with pytest.raises(Exception) as raised:
        _run_recorded(auth, account_ids=["500000201", " "])
    assert any(isinstance(e, ValueError) and "blank id" in str(e) for e in _chain(raised.value))
    assert recorder.runs == []


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        pytest.param('["500000201", "500000202"]', ["500000201", "500000202"], id="json-list"),
        pytest.param(
            "[500000201, 500000202, 500000201]", ["500000201", "500000202"], id="json-ints-repeated"
        ),
    ],
)
def test_ids_from_the_configuration_alone_each_get_a_run(
    monkeypatch: pytest.MonkeyPatch, auth: LinkedInAuth, value: str, expected: list[str]
) -> None:
    """The scheduler passes no ids: the probe resolves them from config, and every per-account source is then
    handed its own id explicitly (never the whole configured list again)."""
    recorder = _record(monkeypatch)
    monkeypatch.setenv(ENV, value)
    counts = _run_recorded(auth)
    assert recorder.accounts == [[account] for account in expected]
    assert counts["sync_windows"] == len(expected)


def test_explicit_ids_win_over_the_configuration(monkeypatch: pytest.MonkeyPatch, auth: LinkedInAuth) -> None:
    recorder = _record(monkeypatch)
    monkeypatch.setenv(ENV, '["500000299"]')
    _run_recorded(auth, account_ids=["500000201"])
    assert recorder.accounts == [["500000201"]]


# --- one window for the whole run ---


def test_every_account_logs_the_window_of_the_run(
    monkeypatch: pytest.MonkeyPatch, auth: LinkedInAuth
) -> None:
    recorder = _record(monkeypatch)
    _run_recorded(auth, account_ids=["500000201", "500000202", "500000203"])
    windows = {(row["window_start"], row["window_end"]) for rows in recorder.runs for row in rows}
    assert windows == {(RUN_WINDOW.start, RUN_WINDOW.end)}


@pytest.mark.xfail(
    strict=True,
    reason="BUG T28-1: run_daily computes one window for the live gate but each per-account source "
    "recomputes its own from utc_today(); a run that crosses UTC midnight pulls and logs a later window for "
    "the accounts after it than the one their live gate judges",
)
def test_a_run_that_crosses_utc_midnight_pulls_one_window_for_every_account(
    monkeypatch: pytest.MonkeyPatch, auth: LinkedInAuth
) -> None:
    clock = [TODAY]
    gate_windows: list[Window | None] = []
    real_gate = pipeline_module.live_gate
    recorder = _Recorder()

    def gate(window: Window | None = None) -> Any:
        gate_windows.append(window)
        return real_gate(window)

    def run_then_log(pipeline: Any, source: Any, **kwargs: Any) -> SyncResult:
        result = recorder(pipeline, source, **kwargs)
        clock[0] = date(2026, 10, 6)  # the first account's load ran past midnight UTC
        return result

    monkeypatch.delenv(ENV, raising=False)
    monkeypatch.setattr(pipeline_module, "run_then_log", run_then_log)
    monkeypatch.setattr(pipeline_module, "live_gate", gate)
    monkeypatch.setattr(pipeline_module, "utc_today", lambda now=None: clock[0])
    monkeypatch.setattr(source_module, "utc_today", lambda now=None: clock[0])
    monkeypatch.setattr(
        pipeline_module, "check_version", lambda *a: type("S", (), {"expired": False, "expiring": False})()
    )
    run_daily(
        _fake_pipeline(),
        account_ids=["500000201", "500000202"],
        auth=auth,
        marts_sql=None,
        campaign_keys=False,
    )
    assert set(gate_windows) == {RUN_WINDOW}
    pulled = [(row["window_start"], row["window_end"]) for rows in recorder.runs for row in rows]
    assert pulled == [(RUN_WINDOW.start, RUN_WINDOW.end)] * 2


# --- a split account in a real load ---


def _pipeline(tmp_path: Path) -> dlt.Pipeline:
    return dlt.pipeline(
        pipeline_name="linkedin_edge3",
        destination=dlt.destinations.dummy(completed_prob=1.0),
        dataset_name="linkedin_ads",
        pipelines_dir=str(tmp_path),
    )


def _package_text(pipeline: dlt.Pipeline, load_id: str, table: str | None = None) -> str:
    """Every job file of a completed package (or only ``table``'s), decompressed, as one text."""
    info = pipeline.get_load_package_info(load_id)
    texts = []
    for job in info.jobs["completed_jobs"]:
        if table is not None and job.job_file_info.table_name != table:
            continue
        data = Path(job.file_path).read_bytes()
        texts.append((gzip.decompress(data) if data[:2] == b"\x1f\x8b" else data).decode())
    return "\n".join(texts)


def _split_for(monkeypatch: pytest.MonkeyPatch, bad: str) -> None:
    """``bad``'s creative analytics hold a split day that does not add up."""
    real = analytics_module.fetch_answers

    def fetch_answers(fetch: Any, account_id: str, *args: Any, **kwargs: Any) -> Any:
        if account_id == bad and args[1:2] == ("CREATIVE",):
            raise SplitDayError(f"batches 10 impressions, account 11 (account {account_id})")
        return real(fetch, account_id, *args, **kwargs)

    monkeypatch.setattr(analytics_module, "fetch_answers", fetch_answers)


def _run_real(pipeline: dlt.Pipeline, auth: LinkedInAuth, accounts: list[str]) -> dict[str, int]:
    return run_daily(
        pipeline,
        today=TODAY,
        account_ids=accounts,
        auth=auth,
        session=fast_session(auth),
        marts_sql=None,
        campaign_keys=False,
    )


@pytest.mark.parametrize("order", [pytest.param("bad-first"), pytest.param("bad-last")])
def test_a_split_account_leaves_no_rows_and_no_sync_row_in_any_package(
    tmp_path: Path, auth: LinkedInAuth, monkeypatch: pytest.MonkeyPatch, order: str
) -> None:
    _split_for(monkeypatch, OTHER)
    accounts = [OTHER, ACCOUNT] if order == "bad-first" else [ACCOUNT, OTHER]
    pipeline = _pipeline(tmp_path)
    with responses.RequestsMock(assert_all_requests_are_fired=False) as mock:
        _two_accounts(mock, other_fails=False)
        with pytest.raises(SplitDayError, match=OTHER):
            _run_real(pipeline, auth, accounts)
    pipeline = _pipeline(tmp_path)
    assert not pipeline.has_pending_data
    (loaded,) = pipeline.list_completed_load_packages()  # the healthy account's run only
    assert OTHER not in _package_text(pipeline, loaded)
    sync_rows = [
        json.loads(line) for line in _package_text(pipeline, loaded, "sync_windows").splitlines() if line
    ]
    assert [row["account_id"] for row in sync_rows] == [ACCOUNT]


def test_the_run_after_a_split_account_loads_it_whole_with_its_sync_row(
    tmp_path: Path, auth: LinkedInAuth, monkeypatch: pytest.MonkeyPatch
) -> None:
    pipeline = _pipeline(tmp_path)
    with monkeypatch.context() as patched:
        _split_for(patched, OTHER)
        with responses.RequestsMock(assert_all_requests_are_fired=False) as mock:
            _two_accounts(mock, other_fails=False)
            with pytest.raises(SplitDayError):
                _run_real(pipeline, auth, [ACCOUNT, OTHER])
    with responses.RequestsMock(assert_all_requests_are_fired=False) as mock:
        _two_accounts(mock, other_fails=False)
        counts = _run_real(_pipeline(tmp_path), auth, [ACCOUNT, OTHER])
    assert counts["sync_windows"] == 2
    pipeline = _pipeline(tmp_path)
    assert len(pipeline.list_completed_load_packages()) == 3
    assert not pipeline.has_pending_data


def _accounts_by_id(mock: Any) -> None:
    """``_two_accounts``, with the account search answering the account it was asked for (the shared helper
    answers the recorded account to every search) and empty entity pages for the second account."""
    _two_accounts(mock, other_fails=False)
    mock.remove(responses.GET, f"{API_BASE}adAccounts")

    def search(request: Any) -> tuple[int, dict[str, str], str]:
        asked = OTHER if OTHER in str(request.url) else ACCOUNT
        element = {**fixture("ad_accounts")["elements"][0], "id": int(asked)}
        return 200, {"Content-Type": "application/json"}, _page([element])

    mock.add_callback(responses.GET, f"{API_BASE}adAccounts", callback=search)
    for path in ("adCampaignGroups", "adCampaigns", "creatives"):
        mock.get(f"{API_BASE}adAccounts/{OTHER}/{path}", body=_page([]), content_type="application/json")


def test_the_probe_and_each_account_ask_the_api_only_for_their_own_account(
    tmp_path: Path, auth: LinkedInAuth
) -> None:
    """The probe that lists the accounts fetches nothing; each account's run asks only for its own account,
    so a second account adds no request for the first."""

    def asked(accounts: list[str], name: str) -> dict[str, int]:
        with responses.RequestsMock(assert_all_requests_are_fired=False) as mock:
            _accounts_by_id(mock)
            _run_real(_pipeline(tmp_path / name), auth, accounts)
            urls = [str(call.request.url) for call in mock.calls]
        return {
            account: sum(1 for url in urls if f"adAccounts/{account}" in url or f"{account})" in url)
            for account in (ACCOUNT, OTHER)
        }

    alone = asked([ACCOUNT], "alone")
    together = asked([ACCOUNT, OTHER], "together")
    assert alone[OTHER] == 0 and alone[ACCOUNT] > 0
    assert together[ACCOUNT] == alone[ACCOUNT]
    assert together[OTHER] > 0
