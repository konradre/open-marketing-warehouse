"""Round 3: the 31-day re-pull window (slices ruling #10) at both ends, through the source and the pipeline.

The window is the 30-day conversion lag plus the click day, ending yesterday in the account's zone. These
tests pin the exact set of daily runs that re-pull a day (the 31 days after it, no more, no fewer) across
month, year, leap and century boundaries, the live-campaign gate at the window's two ends, a first run, and
the window the pipeline checks against the one it queried. Synthetic clients and frozen clocks only.
"""

from __future__ import annotations

from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Any

import dlt
import pytest

import omw.pipelines.google_ads as pipeline_module
import omw.sources.windows as windows_module
from omw.pipelines.google_ads import EmptyWindowError, run_daily
from omw.sources.google_ads import CONVERSION_LAG_DAYS, RE_PULL_DAYS, google_ads
from omw.sources.windows import Window, trailing_window
from tests.unit.google_ads.conftest import CUSTOMER, FakeGoogleAdsClient
from tests.unit.google_ads.test_review_t25 import ScheduledClient
from tests.unit.google_ads.test_slices import OTHER

FIXTURE_TODAY = date(2026, 10, 4)
"""Its window, 2026-09-03..2026-10-03, holds every fixture day (2026-10-01..03)."""


def _queried(client: FakeGoogleAdsClient) -> Window:
    """The window of the performance query the client received last."""
    query = [q for _, q in client.queries if "segments.date" in q][-1]
    marker = "segments.date BETWEEN '"
    start = query.index(marker) + len(marker)
    return Window(
        date.fromisoformat(query[start : start + 10]), date.fromisoformat(query[start + 17 : start + 27])
    )


def _queried_window(today: date) -> Window:
    client = FakeGoogleAdsClient()
    source = google_ads(
        customer_ids=[CUSTOMER], client=client, today=today, entities=False, reports=["campaigns"]
    )
    list(source.resources["performance_campaigns"])
    return _queried(client)


def _pipeline(tmp_path: Path, name: str = "google_ads_edge3") -> dlt.Pipeline:
    return dlt.pipeline(
        pipeline_name=name,
        destination=dlt.destinations.dummy(completed_prob=1.0),
        dataset_name="google_ads",
        pipelines_dir=str(tmp_path),
    )


# --- the constants ---------------------------------------------------------------------------------------


def test_the_re_pull_is_the_lag_plus_the_click_day() -> None:
    assert CONVERSION_LAG_DAYS == 30
    assert RE_PULL_DAYS == CONVERSION_LAG_DAYS + 1 == 31


def test_the_pipeline_and_the_source_share_one_re_pull_length() -> None:
    """The pipeline recomputes the window for its live gate: it must use the source's length, not its own."""
    assert vars(pipeline_module)["RE_PULL_DAYS"] == RE_PULL_DAYS


# --- exactly which runs re-pull a day --------------------------------------------------------------------


@pytest.mark.parametrize(
    "day",
    [
        date(2028, 2, 29),  # a leap day
        date(2100, 2, 28),  # the last February day of a century year that is not a leap year
        date(2000, 2, 29),  # the leap day of a century year that is one
        date(2026, 12, 31),  # new year's eve: its runs are all in the next year
        date(2027, 1, 31),  # a 31-day month's end, re-pulled through February
    ],
)
def test_a_day_is_re_pulled_by_exactly_the_thirty_one_daily_runs_after_it(day: date) -> None:
    """A day is complete once it is over, so the first run that loads it is the next day's. Its last
    conversion lands on day + 30 and is first whole on the run of day + 31: that run must still re-pull it,
    and the run of day + 32 need not. Exactly 31 runs, wherever the calendar breaks."""
    pulling = [
        run
        for run in (day + timedelta(days=offset) for offset in range(0, RE_PULL_DAYS + 3))
        if day in trailing_window(run, RE_PULL_DAYS)
    ]
    assert pulling == [day + timedelta(days=offset) for offset in range(1, RE_PULL_DAYS + 1)]
    first, last = _queried_window(pulling[0]), _queried_window(pulling[-1])
    assert first.end == day and last.start == day
    assert day not in _queried_window(day) and day not in _queried_window(day + timedelta(days=32))


@pytest.mark.parametrize(
    ("today", "start"),
    [
        (date(2028, 1, 1), date(2027, 12, 1)),  # new year's day of a leap year
        (date(2028, 3, 31), date(2028, 2, 29)),  # starts on the leap day
        (date(2028, 3, 30), date(2028, 2, 28)),  # holds the leap day, starts the day before it
        (date(2027, 3, 31), date(2027, 2, 28)),  # no leap day: the same run date starts a day later
        (date(2100, 3, 1), date(2100, 1, 29)),  # century year, not a leap year
        (date(2000, 3, 1), date(2000, 1, 30)),  # century year that is a leap year
        (date(2026, 8, 1), date(2026, 7, 1)),  # a 31-day month, whole
        (date(2026, 5, 1), date(2026, 3, 31)),  # a 30-day month plus the last day of the one before
    ],
)
def test_the_queried_window_starts_thirty_one_days_before_the_run(today: date, start: date) -> None:
    window = _queried_window(today)
    assert window == Window(start, today - timedelta(days=1))
    assert window.days == RE_PULL_DAYS
    assert window.start == today - timedelta(days=RE_PULL_DAYS)


def test_the_window_never_reaches_the_run_day_itself() -> None:
    """The run day is still running in the account's zone: it belongs to the hourly job, never the daily."""
    for offset in range(0, 366, 29):
        today = date(2028, 1, 1) + timedelta(days=offset)
        assert today not in _queried_window(today), today


# --- first run, history shorter than the window ----------------------------------------------------------


def test_a_first_run_on_a_fresh_pipeline_queries_the_whole_trailing_window(tmp_path: Path) -> None:
    """Google Ads keeps no cursor: a first run asks the same 31 days as any later run of that day."""
    first = FakeGoogleAdsClient()
    run_daily(
        _pipeline(tmp_path, "fresh"),
        today=FIXTURE_TODAY,
        customer_ids=[CUSTOMER],
        client=first,
        marts_sql=None,
        campaign_keys=False,
    )
    used = _pipeline(tmp_path, "used")
    for today in (FIXTURE_TODAY - timedelta(days=1), FIXTURE_TODAY):
        later = FakeGoogleAdsClient()
        run_daily(
            used, today=today, customer_ids=[CUSTOMER], client=later, marts_sql=None, campaign_keys=False
        )
    assert _queried(first) == _queried(later) == trailing_window(FIXTURE_TODAY, RE_PULL_DAYS)


def test_a_window_longer_than_the_history_is_asked_whole_and_loads_what_exists() -> None:
    """The fixtures hold three days; the window asks all 31 and is not clipped to the first day with data."""
    client = FakeGoogleAdsClient()
    source = google_ads(customer_ids=[CUSTOMER], client=client, today=FIXTURE_TODAY, entities=False)
    rows = list(source.resources["performance_campaigns"])
    assert _queried(client) == Window(date(2026, 9, 3), date(2026, 10, 3))
    data = [row for row in rows if not row.get("_omw_cleared")]
    assert {row["date"] for row in data} == {date(2026, 10, 1), date(2026, 10, 2), date(2026, 10, 3)}


# --- the live-campaign gate at the window's two ends -----------------------------------------------------


def _run_with_other_empty(tmp_path: Path, **campaign: str) -> dict[str, int]:
    client = ScheduledClient(**campaign)
    client.empty_customers = {OTHER}
    return run_daily(
        _pipeline(tmp_path),
        today=FIXTURE_TODAY,
        customer_ids=[CUSTOMER, OTHER],
        client=client,
        marts_sql=None,
        campaign_keys=False,
    )


@pytest.mark.parametrize(
    "campaign",
    [
        pytest.param({"endDate": "2026-09-03"}, id="ends-on-the-window-start-day-31"),
        pytest.param({"startDate": "2026-10-03"}, id="starts-on-the-window-end-yesterday"),
    ],
)
def test_a_campaign_reaching_one_edge_day_of_the_window_makes_an_empty_customer_fail(
    tmp_path: Path, campaign: dict[str, str]
) -> None:
    """A campaign that could deliver on the window's first (today - 31) or last (yesterday) day is live: a
    customer whose window then comes back empty is a failed pull."""
    with pytest.raises(EmptyWindowError, match=OTHER):
        _run_with_other_empty(tmp_path, **campaign)


@pytest.mark.parametrize(
    "campaign",
    [
        pytest.param({"endDate": "2026-09-02"}, id="ended-on-day-32"),
        pytest.param({"startDate": "2026-10-04"}, id="starts-on-the-run-day"),
    ],
)
def test_a_campaign_one_day_outside_the_window_leaves_an_empty_customer_a_sync(
    tmp_path: Path, campaign: dict[str, str]
) -> None:
    counts = _run_with_other_empty(tmp_path, **campaign)
    assert counts["sync_windows"] == 2


# --- the window the pipeline checks is the window it queried ---------------------------------------------


@pytest.mark.xfail(
    strict=True,
    reason="BUG GADS-W1: run_daily recomputes the window from a second clock read instead of using the "
    "source's queried window; across the account midnight the live gate judges a different window",
)
def test_the_live_gate_judges_the_window_that_was_queried_across_the_account_midnight(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """``run_daily`` without ``today`` lets the source read the clock for its window, then reads the clock
    again for the window its live gate judges campaigns against. A daily run that starts a moment before the
    account's midnight queries one window and judges another: a campaign that ended on the queried window's
    first day is then not live, and a customer that should fail its empty window passes as a sync."""
    monkeypatch.delenv("DAILY__TIMEZONE", raising=False)
    monkeypatch.delenv("INTRADAY__TIMEZONE", raising=False)
    ticks = iter([datetime(2026, 10, 3, 23, 59, 59, 900000, tzinfo=UTC)])
    after = datetime(2026, 10, 4, 0, 0, 0, 100000, tzinfo=UTC)

    class TickingDateTime(datetime):
        @classmethod
        def now(cls, tz: Any = None) -> datetime:  # type: ignore[override]
            moment = next(ticks, after)
            return moment if tz is None else moment.astimezone(tz)

    monkeypatch.setattr(windows_module, "datetime", TickingDateTime)
    judged: list[Window] = []
    original = pipeline_module.live_tests

    def recording(pulled: Any, window: Window) -> Any:
        judged.append(window)
        return original(pulled, window)

    monkeypatch.setattr(pipeline_module, "live_tests", recording)
    client = FakeGoogleAdsClient()
    run_daily(
        _pipeline(tmp_path), customer_ids=[CUSTOMER], client=client, marts_sql=None, campaign_keys=False
    )
    assert judged == [_queried(client)]


# --- the operator-facing description ---------------------------------------------------------------------


@pytest.mark.xfail(
    strict=True,
    reason="BUG GADS-W3: the daily mode's --help still says 'the last 30 days'; ruling #10 made it 31",
)
def test_the_daily_mode_help_names_the_thirty_one_day_re_pull(capsys: pytest.CaptureFixture[str]) -> None:
    """The module docstring says the daily run re-fetches the last 31 days; the CLI help an operator reads
    must say the same, not the pre-ruling 30."""
    with pytest.raises(SystemExit):
        pipeline_module.main(["--help"])
    text = " ".join(capsys.readouterr().out.split())
    assert "last 30 days" not in text
    assert f"last {RE_PULL_DAYS} days" in text
