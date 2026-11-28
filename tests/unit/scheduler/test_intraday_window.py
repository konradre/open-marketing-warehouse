"""The hourly jobs' window: yesterday and today, with today in the ad accounts' timezone."""

from __future__ import annotations

from datetime import UTC, date, datetime

import pytest

from omw.sources.windows import Window, intraday_today, intraday_window


def test_yesterday_and_today() -> None:
    assert intraday_window(date(2026, 11, 28)) == Window(date(2026, 11, 27), date(2026, 11, 28))


def test_today_follows_the_configured_timezone(monkeypatch: pytest.MonkeyPatch) -> None:
    evening_utc = datetime(2026, 11, 28, 18, 0, tzinfo=UTC)  # 03:00 on the 29th in Tokyo
    assert intraday_today(evening_utc) == date(2026, 11, 28)
    monkeypatch.setenv("INTRADAY__TIMEZONE", "Asia/Tokyo")
    assert intraday_today(evening_utc) == date(2026, 11, 29)


@pytest.mark.parametrize("module", ["omw.pipelines.google_ads", "omw.pipelines.ga4"])
def test_the_today_mode_loads_yesterday_and_today_and_accepts_quiet_days(
    module: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    import importlib

    pipeline = importlib.import_module(module)
    seen: dict[str, object] = {}
    monkeypatch.setattr(pipeline, "build_pipeline", lambda: None)
    monkeypatch.setattr(pipeline, "run_daily", lambda _p, **kwargs: seen.update(kwargs) or {})
    monkeypatch.setattr(pipeline, "intraday_today", lambda: date(2026, 11, 28))
    assert pipeline.main(["today"]) == 0
    assert seen["window"] == Window(date(2026, 11, 27), date(2026, 11, 28))
    assert (seen["mode"], seen["fail_on_empty"]) == ("today", False)
