"""Unit tests for the decision-data check and the command line of the decision mode. No warehouse."""

from __future__ import annotations

from datetime import UTC, date, datetime, timedelta
from types import SimpleNamespace
from typing import Any

import pytest

from omw.checks.decision import _check, _history
from omw.checks.results import Status
from omw.pipelines import meta_ads
from omw.pipelines.meta_decision import DecisionResult

EVENT = "offsite_conversion.custom.700000000000001"
MADE = date(2020, 1, 1)


def _days(
    first: date, last: date, read: datetime = datetime(2026, 10, 4, 11, tzinfo=UTC)
) -> list[tuple[Any, ...]]:
    """Rows of the day view: whole days, read at ``read``."""
    row = lambda day: (day, 1, "", EVENT, 5, 1, read, "America/New_York", MADE)  # noqa: E731
    return [row(first + timedelta(days=n)) for n in range((last - first).days + 1)]


class Warehouse:
    def __init__(self, rows: list[tuple[Any, ...]]) -> None:
        self.rows = rows

    def query(self, _: str) -> Any:
        return SimpleNamespace(result_rows=self.rows)


@pytest.mark.parametrize(
    ("now", "first"),
    [
        (
            datetime(2026, 10, 4, 12, tzinfo=UTC),
            date(2023, 9, 4),
        ),  # the loader's day, not the day that is due
        (datetime(2026, 10, 31, 12, tzinfo=UTC), date(2023, 9, 30)),  # 37 months before the 31st: no such day
        (datetime(2026, 11, 1, 3, tzinfo=UTC), date(2023, 9, 30)),  # still the 31st in New York
    ],
)
def test_the_check_counts_metas_reach_from_the_accounts_day_now(now: datetime, first: date) -> None:
    """With the default budget of 30 hours the day that is due is two days back; Meta's 37 months are not."""
    last = date(2026, 10, 3) if now.month == 10 and now.day == 4 else date(2026, 10, 30)
    rows = _days(last - timedelta(days=5), last, now - timedelta(hours=1))
    found = _check(Warehouse(rows), now, "1", EVENT, 30.0, 28)  # type: ignore[arg-type]
    assert found.status is Status.WARN and f"`decision --since {first}`" in found.detail


def test_history_that_meta_no_longer_has_is_named_though_every_day_it_has_is_good() -> None:
    within, start = date(2023, 9, 4), date(2026, 9, 6)
    good = {day: row for row in _days(within, start) for day in [row[0]]}
    (lost,) = _history(within, MADE, within, start, good, {})
    assert f"{(within - MADE).days} day(s) of its history are older than Meta's reports" in lost
    kept = {**good, **{row[0]: row for row in _days(MADE, date(2020, 1, 10))}}  # ten that were pulled in time
    (fewer,) = _history(MADE, MADE, within, start, kept, {})
    assert f"{(within - MADE).days - 10} day(s) of its history" in fewer
    assert _history(within, within, within, start, good, {}) == []


def test_a_day_meta_no_longer_has_is_not_among_what_a_backfill_is_named_for() -> None:
    """Pulled badly and older than Meta's reports: it counts as history that cannot be had, and no command
    is named for it. One that Meta still has is what the command starts at."""
    within, start = date(2023, 9, 4), date(2026, 9, 6)
    good = {day: row for row in _days(within, start) for day in [row[0]]}
    lost = date(2022, 5, 1)
    (only,) = _history(MADE, MADE, within, start, good, {lost: "the pull failed"})
    assert "older than Meta's reports" in only and "decision --since" not in only
    near = within + timedelta(days=3)
    rest = {day: row for day, row in good.items() if day != near}
    repair, gone = _history(
        MADE, MADE, within, start, rest, {lost: "the pull failed", near: "the pull failed"}
    )
    assert f"`decision --since {near}`" in repair and repair.startswith(
        "1 older day(s) not usable, 0 of them"
    )
    assert f"{(within - MADE).days} day(s) of its history" in gone


def test_the_command_line_hands_every_named_day_to_the_backfill(monkeypatch: pytest.MonkeyPatch) -> None:
    given: dict[str, Any] = {}

    def backfill(pipeline: Any, events: Any, since: date, **more: Any) -> DecisionResult:
        given.update(more, since=since, events=events)
        return DecisionResult()

    monkeypatch.setenv("SOURCES__META_ADS__ACCOUNT_IDS", '["1"]')
    monkeypatch.setattr(meta_ads, "configured_events", lambda: {"1": EVENT})
    monkeypatch.setattr(meta_ads, "build_pipeline", lambda: object())
    monkeypatch.setattr(meta_ads, "backfill_decision", backfill)
    monkeypatch.setattr(meta_ads, "log_decision", lambda _: None)
    asked = ["--accept-empty", "1:2026-10-03", "--accept-empty", "act_2:2026-10-02"]
    assert meta_ads.main(["decision", "--since", "2026-10-03", *asked]) == 0
    assert given["accept_empty"] == [("1", date(2026, 10, 3)), ("2", date(2026, 10, 2))]
    assert set(given) == {"accept_empty", "since", "events", "token_expires_at"}
    assert given["since"] == date(2026, 10, 3)
    given.clear()
    assert meta_ads.main(["decision", "--since", "2026-10-03"]) == 0
    assert given["accept_empty"] == []
    with pytest.raises(SystemExit):
        meta_ads.main(["daily", "--accept-empty", "1:2026-10-01"])
    for gone in (["--inexact"], ["--again", "1:2026-10-01"]):
        with pytest.raises(SystemExit):
            meta_ads.main(["decision", "--since", "2026-10-03", *gone])
