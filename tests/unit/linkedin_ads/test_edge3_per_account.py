"""Round 3 on the per-account runs (slices ruling Q3), with the loading faked: which accounts load, in what
order, which failure is confined to its account and which stops the run, and what happens after the loop
(the marts, the campaign keys, the error the run ends with).

The ruling: a split day that does not add up fails only its own account (nothing of it loads, no sync log
row); the other accounts load and log as usual; the run still exits non-zero after loading the others. Any
other failure still stops the run at that account."""

from __future__ import annotations

import logging
from dataclasses import dataclass, field
from typing import Any

import pytest
import requests
from dlt.pipeline.exceptions import PipelineStepFailed

from omw.pipelines import linkedin_ads as pipeline_module
from omw.pipelines.linkedin_ads import EmptyWindowError
from omw.pipelines.sync_log import LiveGate, SyncResult
from omw.sources.linkedin_ads.analytics import AnalyticsCapError, SplitDayError, SplitDayTotalsError

A, B, C = "500000101", "500000102", "500000103"


class _Source:
    def __init__(self, account_ids: list[str]) -> None:
        self.account_ids = account_ids
        self.resources = {"sync_windows": [{"account_id": account} for account in account_ids]}


@dataclass
class _Harness:
    """``run_daily`` with ``linkedin_ads``, ``run_then_log``, the marts and the campaign keys faked."""

    failures: dict[str, BaseException] = field(default_factory=dict)
    empty: set[str] = field(default_factory=set)
    step: str = "extract"
    events: list[Any] = field(default_factory=list)
    calls: list[dict[str, Any]] = field(default_factory=list)

    def install(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setattr(
            pipeline_module,
            "check_version",
            lambda *a, **k: type("S", (), {"expired": False, "expiring": False})(),
        )
        monkeypatch.setattr(
            pipeline_module, "linkedin_ads", lambda account_ids, **k: _Source([str(a) for a in account_ids])
        )
        monkeypatch.setattr(pipeline_module, "run_then_log", self.run_then_log)
        monkeypatch.setattr(pipeline_module, "apply_marts", lambda _p, sql: self.events.append("marts"))
        monkeypatch.setattr(pipeline_module, "raw_table_exists", lambda _p, table: False)
        monkeypatch.setattr(pipeline_module, "sync_after_load", lambda _p, source: self.events.append("keys"))

    def run_then_log(self, pipeline: Any, source: _Source, **kwargs: Any) -> SyncResult:
        (account,) = source.account_ids
        self.calls.append({"account": account, **kwargs})
        if account in self.failures:
            failure = self.failures[account]
            raise PipelineStepFailed(pipeline, self.step, "1", failure) from failure
        self.events.append(("load", account))
        if account in self.empty:  # as run_then_log: empty is reported only when rows are required
            required = kwargs.get("require_rows") is not None
            return SyncResult(
                counts={"campaigns": 1}, empty=[account] if required else [], logged=not required
            )
        return SyncResult(counts={"ad_analytics": 2, "campaigns": 1, "sync_windows": 1}, logged=True)

    def run(self, accounts: list[str], **kwargs: Any) -> dict[str, int]:
        pipeline = type("P", (), {"has_pending_data": False, "pipeline_name": "linkedin_ads"})()
        options: dict[str, Any] = {"account_ids": accounts, "marts_sql": pipeline_module.MARTS_SQL}
        options.update(kwargs)
        return pipeline_module.run_daily(pipeline, **options)


def _split(reason: str = "batches 10 impressions, account 11") -> SplitDayError:
    return SplitDayError(reason)


def _harness(monkeypatch: pytest.MonkeyPatch, **kwargs: Any) -> _Harness:
    harness = _Harness(**kwargs)
    harness.install(monkeypatch)
    return harness


# --- where the split account sits ---


@pytest.mark.parametrize(
    ("bad", "loaded"),
    [
        pytest.param(A, [B, C], id="first"),
        pytest.param(B, [A, C], id="middle"),
        pytest.param(C, [A, B], id="last"),
    ],
)
def test_a_split_account_anywhere_in_the_list_skips_only_itself(
    monkeypatch: pytest.MonkeyPatch, bad: str, loaded: list[str]
) -> None:
    harness = _harness(monkeypatch, failures={bad: _split()})
    with pytest.raises(SplitDayError, match=bad) as raised:
        harness.run([A, B, C])
    assert harness.events == [*(("load", account) for account in loaded), "marts", "keys"]
    for other in loaded:
        assert other not in str(raised.value)


def test_every_account_failing_its_split_day_still_ends_the_run_with_every_account_named(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    harness = _harness(monkeypatch, failures={a: _split(f"reason of {a}") for a in (A, B, C)})
    with pytest.raises(SplitDayError) as raised:
        harness.run([A, B, C])
    assert [call["account"] for call in harness.calls] == [A, B, C]  # each was tried
    assert not any(isinstance(event, tuple) for event in harness.events)  # none loaded
    message = str(raised.value)
    assert message.index(A) < message.index(B) < message.index(C)
    for account in (A, B, C):
        assert f"{account}: reason of {account}" in message


def test_the_final_error_carries_each_accounts_own_reason(monkeypatch: pytest.MonkeyPatch) -> None:
    harness = _harness(
        monkeypatch,
        failures={
            A: _split("creative 8100010001 left out"),
            C: SplitDayTotalsError("account total 12, batches 11"),
        },
    )
    with pytest.raises(SplitDayError) as raised:
        harness.run([A, B, C])
    message = str(raised.value)
    assert f"{A}: creative 8100010001 left out" in message
    assert f"{C}: account total 12, batches 11" in message
    assert B not in message


def test_the_marts_and_campaign_keys_run_once_before_the_split_error(monkeypatch: pytest.MonkeyPatch) -> None:
    harness = _harness(monkeypatch, failures={A: _split(), B: _split()})
    with pytest.raises(SplitDayError):
        harness.run([A, B, C])
    assert harness.events.count("marts") == 1 and harness.events.count("keys") == 1
    assert harness.events[-2:] == ["marts", "keys"]


def test_a_split_failure_at_the_load_step_is_confined_too(monkeypatch: pytest.MonkeyPatch) -> None:
    """The step that failed does not matter, only what it carries."""
    harness = _harness(monkeypatch, failures={B: _split()}, step="load")
    with pytest.raises(SplitDayError, match=B):
        harness.run([A, B, C])
    assert harness.events == [("load", A), ("load", C), "marts", "keys"]


def test_the_counts_of_a_split_account_are_never_added(monkeypatch: pytest.MonkeyPatch) -> None:
    """With no split account the run returns the loaded accounts' rows summed."""
    harness = _harness(monkeypatch)
    assert harness.run([A, B, C]) == {"ad_analytics": 6, "campaigns": 3, "sync_windows": 3}


def test_the_split_account_is_logged_as_an_error_naming_it_and_its_reason(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    harness = _harness(monkeypatch, failures={B: _split("short batch on 2026-10-01")})
    with caplog.at_level(logging.ERROR, logger="omw.pipelines.linkedin_ads"), pytest.raises(SplitDayError):
        harness.run([A, B, C])
    (record,) = [r for r in caplog.records if r.levelno == logging.ERROR]
    assert B in record.getMessage() and "short batch on 2026-10-01" in record.getMessage()


# --- any other failure stops the run at that account ---


@pytest.mark.parametrize(
    "failure",
    [
        pytest.param(requests.HTTPError("401 Unauthorized"), id="http"),
        pytest.param(AnalyticsCapError("a single day is still at the cap"), id="cap-parent"),
        pytest.param(RuntimeError("disk full"), id="runtime"),
    ],
)
def test_another_failure_on_the_first_account_stops_before_the_rest(
    monkeypatch: pytest.MonkeyPatch, failure: BaseException
) -> None:
    harness = _harness(monkeypatch, failures={A: failure})
    with pytest.raises(PipelineStepFailed) as raised:
        harness.run([A, B, C])
    assert raised.value.exception is failure
    assert [call["account"] for call in harness.calls] == [A]
    assert harness.events == []  # no marts, no campaign keys over a run that stopped


def test_another_failure_after_a_split_account_stops_the_run_with_that_failure(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The split account before it was confined; the run then stops at the other failure, which is what it
    raises, and the account after it waits for the next run."""
    http = requests.HTTPError("500 Server Error")
    harness = _harness(monkeypatch, failures={A: _split(), B: http})
    with pytest.raises(PipelineStepFailed) as raised:
        harness.run([A, B, C])
    assert raised.value.exception is http
    assert [call["account"] for call in harness.calls] == [A, B]
    assert harness.events == []


def test_a_split_day_wrapped_in_a_non_split_error_is_still_confined(monkeypatch: pytest.MonkeyPatch) -> None:
    """dlt wraps the generator's error in its own extraction error ``from`` it."""
    try:
        raise RuntimeError("extraction of resource ad_analytics_creatives failed") from _split("deep")
    except RuntimeError as wrapped:
        failure = wrapped
    harness = _harness(monkeypatch, failures={B: failure})
    with pytest.raises(SplitDayError, match=f"{B}: deep"):
        harness.run([A, B, C])
    assert harness.events == [("load", A), ("load", C), "marts", "keys"]


def test_a_cap_error_whose_cause_is_no_split_day_stops_the_run(monkeypatch: pytest.MonkeyPatch) -> None:
    failure = AnalyticsCapError("still at the cap")
    failure.__cause__ = requests.HTTPError("429")
    harness = _harness(monkeypatch, failures={B: failure})
    with pytest.raises(PipelineStepFailed):
        harness.run([A, B, C])
    assert [call["account"] for call in harness.calls] == [A, B]


def test_a_cyclic_failure_chain_without_a_split_day_stops_the_run_instead_of_hanging(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    first, second = RuntimeError("first"), RuntimeError("second")
    first.__cause__, second.__cause__ = second, first
    harness = _harness(monkeypatch, failures={A: first})
    with pytest.raises(PipelineStepFailed):
        harness.run([A, B])
    assert [call["account"] for call in harness.calls] == [A]


# --- a split account beside an empty one ---


def test_an_empty_account_does_not_stop_the_accounts_after_it(monkeypatch: pytest.MonkeyPatch) -> None:
    harness = _harness(monkeypatch, empty={A})
    with pytest.raises(EmptyWindowError, match=A) as raised:
        harness.run([A, B, C])
    assert [event for event in harness.events if isinstance(event, tuple)] == [("load", a) for a in (A, B, C)]
    assert B not in str(raised.value) and C not in str(raised.value)


def test_a_split_account_beside_an_empty_one_still_fails_the_run_and_is_logged(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    harness = _harness(monkeypatch, failures={C: _split("short batch")}, empty={A})
    with (
        caplog.at_level(logging.ERROR, logger="omw.pipelines.linkedin_ads"),
        pytest.raises((EmptyWindowError, SplitDayError)),
    ):
        harness.run([A, B, C])
    assert [call["account"] for call in harness.calls] == [A, B, C]
    assert any(C in r.getMessage() for r in caplog.records if r.levelno == logging.ERROR)


# --- what each account's run is asked to check ---


def test_each_account_run_requires_its_own_analytics_per_account_behind_the_live_gate(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    harness = _harness(monkeypatch)
    harness.run([A, B])
    for call in harness.calls:
        assert call["require_rows"] == "ad_analytics" and call["per"] == "account_id"
        assert isinstance(call["live"], LiveGate) and call["live"].needs == "campaigns"


def test_without_fail_on_empty_no_account_requires_rows(monkeypatch: pytest.MonkeyPatch) -> None:
    harness = _harness(monkeypatch, empty={A})
    counts = harness.run([A, B], fail_on_empty=False)
    assert [call["require_rows"] for call in harness.calls] == [None, None]
    assert counts["sync_windows"] == 1 and counts["campaigns"] == 2
