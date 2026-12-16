"""Fixture mode fails a Meta job on the same result that makes live mode's ``meta_ads.main`` exit 1."""

from __future__ import annotations

from datetime import date
from types import SimpleNamespace
from typing import Any

import pytest

from omw.demo import load
from omw.pipelines.meta_ads import RunResult


def _run() -> Any:
    return SimpleNamespace(
        first=False,
        meta_mode=None,
        today=date(2026, 10, 4),
        pipeline=lambda module: None,
        accounts=lambda source: {"account_ids": ["100000000000001"]},
        replay=SimpleNamespace(new_session=lambda: None),
    )


def test_a_meta_window_that_loaded_no_insights_fails_the_fixture_job(monkeypatch: pytest.MonkeyPatch) -> None:
    def empty_window(*_args: Any, **_kwargs: Any) -> RunResult:
        return RunResult("daily", counts={"campaigns": 2}, empty=["100000000000001"])

    monkeypatch.setattr(load.meta_ads, "run", empty_window)
    with pytest.raises(RuntimeError, match="100000000000001"):
        load.load_meta_ads(_run())


def test_a_meta_window_that_loaded_returns_its_counts(monkeypatch: pytest.MonkeyPatch) -> None:
    def loaded(*_args: Any, **_kwargs: Any) -> RunResult:
        return RunResult("daily", counts={"insights_campaigns": 6})

    monkeypatch.setattr(load.meta_ads, "run", loaded)
    assert load.load_meta_ads(_run()) == {"insights_campaigns": 6}
