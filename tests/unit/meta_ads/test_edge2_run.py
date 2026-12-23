"""Round 2: a Meta sync run end to end on dlt's dummy destination. A second identical run, a run that fails
part-way and the one after it, a slowed run, the sync-log row, and what ``main`` hands ``run`` for each
cadence (the hourly run keeps to ``today_levels`` and leaves breakdowns and leads to the daily one)."""

from __future__ import annotations

from datetime import date
from pathlib import Path
from typing import Any

import dlt
import pytest
from dlt.pipeline.exceptions import PipelineStepFailed

import omw.pipelines.meta_ads as pipeline_module
from omw.pacing import Decision, MetaPacer
from omw.pipelines.meta_ads import RunResult, main, run
from omw.sources.meta_ads import meta_ads
from omw.sources.windows import Window
from tests.unit.meta_ads.conftest import ACCOUNT, FakeAccount, FakeJob

TODAY = date(2026, 10, 4)  # the daily window 09-27..10-03 holds the fixture days 10-01..03


def _pipeline(tmp_path: Path, name: str = "meta_ads_edge2") -> dlt.Pipeline:
    return dlt.pipeline(
        pipeline_name=name,
        destination=dlt.destinations.dummy(completed_prob=1.0),
        dataset_name="meta_ads",
        pipelines_dir=str(tmp_path),
    )


def _run(pipeline: dlt.Pipeline, pacer: MetaPacer, account: FakeAccount, **kwargs: Any) -> RunResult:
    return run(
        pipeline,
        kwargs.pop("mode", "daily"),
        [ACCOUNT],
        today=kwargs.pop("today", TODAY),
        pacer=pacer,
        apply_sql=False,
        record_ops=False,
        accounts={ACCOUNT: account},
        **kwargs,
    )


def test_a_second_identical_run_loads_the_same_rows_and_logs_one_more_sync(tmp_path: Path) -> None:
    pipeline = _pipeline(tmp_path)
    first_pacer, second_pacer = MetaPacer(sleep=lambda _: None), MetaPacer(sleep=lambda _: None)
    kwargs: dict[str, Any] = {"levels": ["campaign", "ad"], "breakdowns": ["age_gender"]}
    first = _run(pipeline, first_pacer, FakeAccount(pacer=first_pacer), **kwargs)
    assert not pipeline.has_pending_data
    second = _run(pipeline, second_pacer, FakeAccount(pacer=second_pacer), **kwargs)

    def data(counts: dict[str, int]) -> dict[str, int]:  # dlt's own state row loads only when it changed
        return {table: n for table, n in counts.items() if not table.startswith("_dlt")}

    assert data(first.counts) == data(second.counts)
    assert second.counts["sync_windows"] == 1 and second.counts["insights_ads"] > 0
    assert first.events == second.events == []


class FailsOn(FakeAccount):
    """A report job that Meta fails for one day: not a pacing stop, an error."""

    def __init__(self, day: str, **kwargs: Any) -> None:
        super().__init__(**kwargs)
        self.day = day

    def get_insights(self, params: dict[str, Any], is_async: bool = False) -> FakeJob:
        job = super().get_insights(params, is_async)
        if params["time_range"]["since"] == self.day:
            return FakeJob([], [{"id": "7", "async_status": "Job Failed", "async_percent_completion": 0}])
        return job


def test_a_run_that_fails_part_way_loads_nothing_and_the_next_run_loads_the_whole_window(
    tmp_path: Path,
) -> None:
    """An error is not a stop: the run fails, writes no sync row and leaves no half package for the next run
    to load first; the next run re-pulls the whole window."""
    pipeline = _pipeline(tmp_path)
    failing = MetaPacer(sleep=lambda _: None)
    with pytest.raises(PipelineStepFailed, match="Job Failed"):
        _run(pipeline, failing, FailsOn("2026-10-02", pacer=failing))
    assert failing.stopped is None and not pipeline.has_pending_data

    pacer = MetaPacer(sleep=lambda _: None)
    account = FakeAccount(pacer=pacer)
    result = _run(pipeline, pacer, account)
    assert result.counts["insights_campaigns"] == 6 and result.counts["sync_windows"] == 1
    assert [p["time_range"]["since"] for p in account.insight_params][0] == "2026-09-27"


def test_a_slowed_run_is_still_a_sync_and_leaves_one_slowed_event(tmp_path: Path) -> None:
    pacer = MetaPacer(sleep=lambda _: None)

    class Busy(FakeAccount):
        def get_insights(self, params: dict[str, Any], is_async: bool = False) -> FakeJob:
            pacer.apply(Decision(85.0, "x-ad-account-usage:acc_id_util_pct", 30.0, tier="standard_access"))
            return super().get_insights(params, is_async)

    result = _run(_pipeline(tmp_path), pacer, Busy(pacer=pacer))
    assert result.stopped is None and result.counts["sync_windows"] == 1
    (event,) = result.events
    assert (event.event, event.utilisation, event.sleep_seconds) == ("slowed", 85.0, 7 * 30.0)
    assert event.detail == "7 sleeps over 7 requests; tier standard_access"


def test_the_sync_row_names_every_account_table_and_the_window(pacer: MetaPacer) -> None:
    other = "100000000000002"
    accounts = {ACCOUNT: FakeAccount(pacer=pacer), other: FakeAccount(other, pacer=pacer)}
    source = meta_ads(
        account_ids=list(accounts),
        accounts=accounts,
        pacer=pacer,
        mode="weekly",
        today=date(2028, 3, 1),
        levels=["campaign", "ad"],
        breakdowns=["countries"],
        leads=True,
        lead_fetcher=lambda *_: iter(()),
    )
    rows = list(source.resources["sync_windows"])
    assert [r["account_id"] for r in rows] == [ACCOUNT, other]
    assert {(r["mode"], r["levels"], r["window_start"], r["window_end"]) for r in rows} == {
        ("weekly", "campaign,ad,countries,leads", date(2028, 2, 2), date(2028, 2, 29))
    }
    assert rows[0]["loaded_at"] == rows[1]["loaded_at"]


def test_an_explicit_window_overrides_the_cadence_in_the_sync_row(pacer: MetaPacer) -> None:
    window = Window(date(2026, 1, 1), date(2026, 3, 31))
    source = meta_ads(
        account_ids=[ACCOUNT],
        accounts={ACCOUNT: FakeAccount(pacer=pacer)},
        pacer=pacer,
        window=window,
        today=TODAY,
    )
    (row,) = list(source.resources["sync_windows"])
    assert (row["window_start"], row["window_end"]) == (window.start, window.end)


# ---- main: what each cadence asks for ---------------------------------------------------------------------


@pytest.fixture
def called(monkeypatch: pytest.MonkeyPatch) -> list[dict[str, Any]]:
    """``main`` with the configured options; ``run`` records its arguments instead of syncing."""
    monkeypatch.setenv("SOURCES__META_ADS__ACCOUNT_IDS", '["100000000000001", 100000000000002]')
    monkeypatch.setenv("SOURCES__META_ADS__LEVELS", '["campaign", "ad"]')
    monkeypatch.setenv("SOURCES__META_ADS__BREAKDOWNS", '["countries"]')
    monkeypatch.setenv("SOURCES__META_ADS__LEADS", "true")
    monkeypatch.setenv("SOURCES__META_ADS__TOKEN_EXPIRES_AT", "2027-01-01")
    calls: list[dict[str, Any]] = []

    def fake_run(pipeline: Any, mode: Any, account_ids: Any, levels: Any, **kwargs: Any) -> RunResult:
        calls.append({"mode": mode, "account_ids": account_ids, "levels": levels, **kwargs})
        return RunResult(mode)

    monkeypatch.setattr(pipeline_module, "run", fake_run)
    monkeypatch.setattr(pipeline_module, "build_pipeline", lambda: object())
    monkeypatch.setattr(pipeline_module, "cadence_today", lambda _mode: date(2028, 2, 29))
    return calls


def test_the_daily_run_takes_the_configured_levels_breakdowns_and_leads(called: list[dict[str, Any]]) -> None:
    assert main(["daily"]) == 0
    (call,) = called
    assert call["account_ids"] == ["100000000000001", "100000000000002"]
    assert (call["levels"], call["breakdowns"], call["leads"]) == (["campaign", "ad"], ["countries"], True)
    assert call["today"] is None and call["token_expires_at"] == "2027-01-01"


def test_the_hourly_run_keeps_to_today_levels_without_breakdowns_or_leads(
    called: list[dict[str, Any]],
) -> None:
    assert main(["today"]) == 0
    (call,) = called
    assert (call["levels"], call["breakdowns"], call["leads"]) == (["campaign"], [], False)
    assert call["today"] == date(2028, 2, 29)  # the intraday day, not the host's date


def test_the_command_line_overrides_the_hourly_defaults(called: list[dict[str, Any]]) -> None:
    assert main(["today", "--level", "ad", "--breakdown", "placements", "--leads"]) == 0
    (call,) = called
    assert (call["levels"], call["breakdowns"], call["leads"]) == (["ad"], ["placements"], True)


def test_a_stopped_run_still_exits_zero(
    monkeypatch: pytest.MonkeyPatch, called: list[dict[str, Any]]
) -> None:
    from omw.pacing import PacerStop, StopReason

    def stopped_run(*args: Any, **kwargs: Any) -> RunResult:
        return RunResult("weekly", stopped=PacerStop(StopReason.RATE_LIMITED, 100.0, "Graph API error 4"))

    monkeypatch.setattr(pipeline_module, "run", stopped_run)
    assert main(["weekly"]) == 0
