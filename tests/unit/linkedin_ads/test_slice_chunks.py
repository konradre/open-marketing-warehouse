"""The analytics slice when one window takes many requests (``omw.sources.linkedin_ads.analytics``).

Under the response cap a window is read in many requests: halves of the window, then batches of campaigns
for one day. Each request answers only its own days, so each one claims only those days for its slice
(``omw.sources.slices``): a day no request answered is never cleared, and the rows of every request survive
the one load that replaces the slice.

``_delete_insert`` models dlt's ``delete-insert`` from the hints the resource declares, as the other slice
tests do; ``tests/unit/test_slices.py`` checks the same against the SQL dlt runs on ClickHouse.
"""

from __future__ import annotations

import re
from collections.abc import Callable, Iterator
from datetime import date, timedelta
from types import SimpleNamespace
from typing import Any

import pytest

from omw.sources.linkedin_ads import analytics
from omw.sources.linkedin_ads.analytics import AnalyticsCapError, Answer, analytics_resource, fetch_answers
from omw.sources.slices import is_cleared
from omw.sources.windows import Window
from tests.unit.linkedin_ads.capped import CappedAnalytics
from tests.unit.linkedin_ads.conftest import ACCOUNT

START = date(2026, 10, 1)
_DAY = r"\(year:(\d+),month:(\d+),day:(\d+)\)"
_RANGE = re.compile(rf"dateRange=\(start:{_DAY},end:{_DAY}\)")


class FakeClient:
    """The two calls ``analytics_resource`` makes: the account (for its currency) and ``adAnalytics``."""

    def __init__(self, fetch: Callable[[str], list[dict[str, Any]]]) -> None:
        self.fetch = fetch

    def get(self, path: str) -> Any:
        return SimpleNamespace(raise_for_status=lambda: None, json=lambda: {"currency": "EUR"})

    def paginate(self, path: str, data_selector: str) -> Iterator[list[dict[str, Any]]]:
        yield self.fetch(path)


def _pull(fetch: Callable[[str], list[dict[str, Any]]], window: Window, pivot: str, cap: int) -> Any:
    resource = analytics_resource(FakeClient(fetch), [ACCOUNT], window, pivot, cap)  # type: ignore[arg-type]
    hints: dict[str, Any] = dict(resource.compute_table_schema())
    assert hints["write_disposition"] == "merge" and hints["x-merge-strategy"] == "delete-insert"
    key = [name for name, hint in hints["columns"].items() if hint.get("merge_key")]
    hard_delete = [name for name, hint in hints["columns"].items() if hint.get("hard_delete")]
    return list(resource), key, hard_delete


def _delete_insert(
    table: list[dict[str, Any]], load: list[dict[str, Any]], key: list[str], hard_delete: list[str]
) -> list[dict[str, Any]]:
    incoming = {tuple(row[k] for k in key) for row in load}
    kept = [row for row in table if tuple(row[k] for k in key) not in incoming]
    return kept + [row for row in load if not any(row.get(name) for name in hard_delete)]


def _element(day: date, pivot_id: str, kind: str = "sponsoredCreative") -> dict[str, Any]:
    stamp = {"year": day.year, "month": day.month, "day": day.day}
    return {
        "dateRange": {"start": stamp, "end": stamp},
        "pivotValues": [f"urn:li:{kind}:{pivot_id}"],
        "impressions": 100,
        "clicks": 2,
        "costInLocalCurrency": "1.5",
    }


# --- each request claims only the days it answered ---


def test_every_answer_names_the_window_it_was_asked_for() -> None:
    """A window split three times and a day split by campaign batches: every list of elements comes with
    the days its request covered, every element falls inside them, and together they cover the window."""
    account = CappedAnalytics({str(810000 + n): 2 for n in range(60)}, START, days=4, cap=100)
    window = Window(START, START + timedelta(days=3))
    answers = list(fetch_answers(account, ACCOUNT, window, "CREATIVE", cap=100))
    assert len(answers) > 4 and all(isinstance(answer, Answer) for answer in answers)
    for answer in answers:
        assert answer.window.days < window.days
        for element in answer.elements:
            stamp = element["dateRange"]["start"]
            assert date(stamp["year"], stamp["month"], stamp["day"]) in answer.window
    assert {day for answer in answers for day in answer.window} == set(window)


def test_a_day_no_request_answered_is_never_cleared(monkeypatch: pytest.MonkeyPatch) -> None:
    """The load claims only what came back: when the requests answered day 1 alone, day 2 keeps its rows."""
    window = Window(START, START + timedelta(days=1))
    day_one = Window(START, START)

    def only_day_one(*_args: Any, **_kwargs: Any) -> Iterator[Answer]:
        yield Answer(day_one, [_element(START, "9000001")])

    table = [
        {"account_id": ACCOUNT, "date": START + timedelta(days=1), "creative_id": "9000002", "impressions": 7}
    ]
    monkeypatch.setattr(analytics, "fetch_answers", only_day_one)
    rows, key, hard_delete = _pull(lambda _path: [], window, "CREATIVE", cap=10)
    assert not any(is_cleared(row) for row in rows)
    after = _delete_insert(table, rows, key, hard_delete)
    assert [row["impressions"] for row in after if row["date"] == START + timedelta(days=1)] == [7]


def test_a_capped_creative_day_with_no_campaign_fails_and_clears_nothing() -> None:
    """Day 2 reaches the cap at the creative pivot, and the campaign pivot of that day comes back empty
    (LinkedIn settles the pivots apart). The run fails; it never clears the creative rows of day 2."""
    window = Window(START, START + timedelta(days=1))
    day_two = START + timedelta(days=1)
    creatives = {
        START: [_element(START, "9000001")],
        day_two: [_element(day_two, f"90001{n}") for n in range(3)],
    }

    def fetch(path: str) -> list[dict[str, Any]]:
        if "pivot=CAMPAIGN" in path:
            return []
        return [e for day, elements in creatives.items() if _asks(path, day) for e in elements]

    seen: list[Any] = []
    resource = analytics_resource(FakeClient(fetch), [ACCOUNT], window, "CREATIVE", cap=3)  # type: ignore[arg-type]
    with pytest.raises(Exception) as failure:
        for item in resource:
            seen.append(item)
    assert _caused_by(failure.value, AnalyticsCapError)
    assert not any(is_cleared(item) for item in seen)


def test_a_capped_creative_day_whose_campaign_batches_come_back_empty_fails_and_clears_nothing() -> None:
    """Day 2 reaches the cap at the creative pivot; its campaign pivot names campaign 555, and the creative
    batch for 555 comes back empty (the pivots are settled apart). The batches answered nothing for a day
    with at least ``cap`` creative rows: the run fails, and the creative rows of day 2 are never cleared."""
    window = Window(START, START + timedelta(days=1))
    day_two = START + timedelta(days=1)
    creatives = {
        START: [_element(START, "9000001")],
        day_two: [_element(day_two, f"90001{n}") for n in range(3)],
    }

    def fetch(path: str) -> list[dict[str, Any]]:
        if "pivot=CAMPAIGN" in path:
            only_day_two = _asks(path, day_two) and not _asks(path, START)
            return [_element(day_two, "555", "sponsoredCampaign")] if only_day_two else []
        if "campaigns=List(" in path:
            return []
        return [e for day, elements in creatives.items() if _asks(path, day) for e in elements]

    seen: list[Any] = []
    resource = analytics_resource(FakeClient(fetch), [ACCOUNT], window, "CREATIVE", cap=3)  # type: ignore[arg-type]
    with pytest.raises(Exception) as failure:
        for item in resource:
            seen.append(item)
    assert _caused_by(failure.value, AnalyticsCapError)
    assert not any(is_cleared(item) for item in seen)


def _flat(items: list[Any]) -> list[dict[str, Any]]:
    return [row for item in items for row in (item if isinstance(item, list) else [item])]


def test_a_capped_creative_day_whose_campaign_batches_come_back_short_fails_and_writes_nothing() -> None:
    """Day 2 reaches the cap at the creative pivot (3 rows or more); its campaign pivot names campaign 555,
    and the creative batch for 555 answers one creative. The batches answered fewer rows than the day is
    known to hold: loading that one row would delete the others of the (account, day 2) slice. The run
    fails, and no row of day 2 (data or clearing) leaves the resource."""
    window = Window(START, START + timedelta(days=1))
    day_two = START + timedelta(days=1)
    creatives = {
        START: [_element(START, "9000001")],
        day_two: [_element(day_two, f"90001{n}") for n in range(3)],
    }

    def fetch(path: str) -> list[dict[str, Any]]:
        if "pivot=CAMPAIGN" in path:
            only_day_two = _asks(path, day_two) and not _asks(path, START)
            return [_element(day_two, "555", "sponsoredCampaign")] if only_day_two else []
        if "campaigns=List(" in path:
            return [_element(day_two, "9000100")]
        return [e for day, elements in creatives.items() if _asks(path, day) for e in elements]

    seen: list[Any] = []
    resource = analytics_resource(FakeClient(fetch), [ACCOUNT], window, "CREATIVE", cap=3)  # type: ignore[arg-type]
    with pytest.raises(Exception) as failure:
        for item in resource:
            seen.append(item)
    assert _caused_by(failure.value, AnalyticsCapError)
    assert [row for row in _flat(seen) if row["date"] == day_two] == []


def test_a_capped_day_of_many_campaigns_with_one_batch_empty_fails_and_writes_nothing() -> None:
    """One day of 60 campaigns, two creatives each: 120 creative rows, cut off at the cap of 100. The day
    is asked in two batches (50 campaigns, then 10); the first batch comes back empty while the second
    answers its 20 rows. The batches answered fewer rows than the cut-off response held: the run fails and
    writes nothing for the day."""
    account = CappedAnalytics({str(810000 + n): 2 for n in range(60)}, START, days=1, cap=100)
    window = Window(START, START)

    def fetch(path: str) -> list[dict[str, Any]]:
        if "campaigns=List(" in path and "sponsoredCampaign%3A810000," in path:
            account.requests.append(path)
            return []  # the batch of the first 50 campaigns
        return account(path)

    with pytest.raises(AnalyticsCapError):
        list(fetch_answers(fetch, ACCOUNT, window, "CREATIVE", cap=100))
    assert sum("campaigns=List(" in path for path in account.requests) == 2

    seen: list[Any] = []
    resource = analytics_resource(FakeClient(fetch), [ACCOUNT], window, "CREATIVE", cap=100)  # type: ignore[arg-type]
    with pytest.raises(Exception) as failure:
        for item in resource:
            seen.append(item)
    assert _caused_by(failure.value, AnalyticsCapError)
    assert _flat(seen) == []


def test_a_campaign_batch_never_claims_the_whole_day() -> None:
    """A batch asks for some campaigns of one day, not for the (account, day) slice: its answer is marked
    partial, while every answer of a request that asked for whole days is complete."""
    account = CappedAnalytics({str(810000 + n): 2 for n in range(60)}, START, days=2, cap=100)
    window = Window(START, START + timedelta(days=1))
    answers = list(fetch_answers(account, ACCOUNT, window, "CREATIVE", cap=100))
    batches = [answer for answer in answers if not answer.complete]
    assert batches and all(answer.window.days == 1 for answer in batches)
    assert sum(len(answer.elements) for answer in batches) == len(account.rows("CREATIVE"))


def test_a_day_answered_only_by_campaign_batches_is_never_cleared(monkeypatch: pytest.MonkeyPatch) -> None:
    """A day whose only answers are campaign batches was never asked whole: no batch clears it, even an empty
    one, and its earlier rows stay."""
    window = Window(START, START)

    def one_empty_batch(*_args: Any, **_kwargs: Any) -> Iterator[Answer]:
        yield Answer(window, [], complete=False)

    table = [{"account_id": ACCOUNT, "date": START, "creative_id": "9000002", "impressions": 7}]
    monkeypatch.setattr(analytics, "fetch_answers", one_empty_batch)
    rows, key, hard_delete = _pull(lambda _path: [], window, "CREATIVE", cap=10)
    assert not any(is_cleared(row) for row in rows)
    assert [row["impressions"] for row in _delete_insert(table, rows, key, hard_delete)] == [7]


def _asks(path: str, day: date) -> bool:
    """Whether the request path's dateRange holds ``day``."""
    found = _RANGE.search(path)
    assert found, path
    y1, m1, d1, y2, m2, d2 = (int(part) for part in found.groups())
    return date(y1, m1, d1) <= day <= date(y2, m2, d2)


def _caused_by(error: BaseException | None, kind: type[BaseException]) -> bool:
    while error is not None:
        if isinstance(error, kind):
            return True
        error = error.__cause__ or error.__context__
    return False


# --- many requests, one slice: every request's rows survive the load ---


class GapAnalytics(CappedAnalytics):
    """``CappedAnalytics`` with some days that have no activity at all."""

    def __init__(self, *args: Any, gaps: set[date], **kwargs: Any) -> None:
        super().__init__(*args, **kwargs)
        self.gaps = gaps

    def rows(self, pivot: str) -> list[dict[str, Any]]:
        def day(row: dict[str, Any]) -> date:
            stamp = row["dateRange"]["start"]
            return date(stamp["year"], stamp["month"], stamp["day"])

        return [row for row in super().rows(pivot) if day(row) not in self.gaps]


@pytest.mark.parametrize(("pivot", "pivot_id"), [("CAMPAIGN", "campaign_id"), ("CREATIVE", "creative_id")])
def test_a_pull_of_many_requests_keeps_every_requests_rows(pivot: str, pivot_id: str) -> None:
    """Four days in many requests (halves, then campaign batches for the creative pivot); the last day has
    no activity left. Every row of every request is in the table after the load, the earlier pull's rows of
    the active days are replaced, and the empty day is cleared by exactly one clearing row, after the data."""
    window = Window(START, START + timedelta(days=3))
    last = window.end
    first = GapAnalytics({str(810000 + n): 2 for n in range(60)}, START, days=4, cap=100, gaps=set())
    rows, key, hard_delete = _pull(first, window, pivot, cap=100)
    table = _delete_insert([], rows, key, hard_delete)
    assert {row["date"] for row in table} == set(window)

    again = GapAnalytics({str(820000 + n): 2 for n in range(60)}, START, days=4, cap=100, gaps={last})
    rows, key, hard_delete = _pull(again, window, pivot, cap=100)
    assert len(again.requests) > 4  # many requests answered one (account, window) slice
    data = [row for row in rows if not is_cleared(row)]
    cleared = [row for row in rows if is_cleared(row)]
    assert [(row["account_id"], row["date"]) for row in cleared] == [(ACCOUNT, last)]
    assert rows.index(cleared[0]) > max(rows.index(row) for row in data)  # once, after every request's rows
    after = _delete_insert(table, rows, key, hard_delete)
    want = sorted((row["date"], row[pivot_id]) for row in data)
    assert sorted((row["date"], row[pivot_id]) for row in after) == want
    assert len(want) == len(again.rows(pivot)) == 60 * (2 if pivot == "CREATIVE" else 1) * 3
