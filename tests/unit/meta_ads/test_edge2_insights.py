"""Round 2: insights where features meet. A pacer stop inside a day (while polling, while paging), across
accounts, the job budget each cadence costs at the restatement edge, precision of large and float values,
breakdowns beside ad level, repeated options, and the JSON promise of the ``actions`` columns."""

from __future__ import annotations

import json
from collections.abc import Iterator
from datetime import date
from decimal import Decimal
from typing import Any

import pytest

from omw.pacing import Decision, MetaPacer, StopReason
from omw.sources.meta_ads import CADENCES, cadence_window, meta_ads
from omw.sources.meta_ads.source import shape_insight
from omw.sources.windows import Window
from tests.unit.meta_ads.conftest import ACCOUNT, FakeAccount, FakeJob, fixture_rows

WINDOW = Window(date(2026, 10, 1), date(2026, 10, 3))
STOP = Decision(96.0, "x-fb-ads-insights-throttle:app_id_util_pct", 0.0, StopReason.UTILISATION, "simulated")


def _source(accounts: dict[str, Any], pacer: MetaPacer, **kwargs: Any) -> Any:
    return meta_ads(
        account_ids=list(accounts),
        accounts=accounts,
        pacer=pacer,
        window=kwargs.pop("window", WINDOW),
        entities=kwargs.pop("entities", []),
        sleep=lambda _: None,
        **kwargs,
    )


def _item(**overrides: Any) -> dict[str, Any]:
    item = dict(fixture_rows("insights_campaigns_2026-10-01")[0])
    item.update(overrides)
    return item


# ---- a stop inside a day ----------------------------------------------------------------------------------


class StopWhilePaging(FakeJob):
    """A report whose second page of rows is refused: the pacer stops after the first row was read."""

    def __init__(self, rows: list[dict[str, Any]], pacer: MetaPacer) -> None:
        super().__init__(rows)
        self.pacer = pacer

    def get_result(self, params: dict[str, Any] | None = None) -> Iterator[dict[str, Any]]:
        yield self._rows[0]
        self.pacer.apply(STOP)
        yield from self._rows[1:]


class StopWhilePolling(FakeJob):
    def __init__(self, rows: list[dict[str, Any]], pacer: MetaPacer) -> None:
        super().__init__(rows, [{"id": "9", "async_status": "Job Running", "async_percent_completion": 40}])
        self.pacer = pacer

    def api_get(self) -> FakeJob:
        self.pacer.apply(STOP)
        return self


class StoppingOn(FakeAccount):
    def __init__(self, day: str, job: type[FakeJob], **kwargs: Any) -> None:
        super().__init__(**kwargs)
        self.day = day
        self.job = job

    def get_insights(self, params: dict[str, Any], is_async: bool = False) -> FakeJob:
        job = super().get_insights(params, is_async)
        if params["time_range"]["since"] == self.day:
            return self.job(job._rows, self.pacer)  # type: ignore[call-arg]
        return job


@pytest.mark.parametrize("job", [StopWhilePaging, StopWhilePolling])
def test_a_stop_inside_a_day_keeps_the_days_before_and_no_row_of_that_day(
    pacer: MetaPacer, job: type[FakeJob]
) -> None:
    """The docstring's promise: a day is yielded only once fully fetched. A day cut while its report job is
    polled or paged must leave nothing, not the rows read before the stop."""
    account = StoppingOn("2026-10-02", job, pacer=pacer)
    rows = list(_source({ACCOUNT: account}, pacer).resources["insights_campaigns"])
    assert {r["date"] for r in rows} == {date(2026, 10, 1)} and len(rows) == 2
    assert [p["time_range"]["since"] for p in account.insight_params] == ["2026-10-01", "2026-10-02"]
    assert pacer.stopped is not None


def test_a_stop_on_the_second_account_keeps_the_first_whole_and_asks_nothing_after(pacer: MetaPacer) -> None:
    other = "100000000000002"
    first = FakeAccount(pacer=pacer)
    second = FakeAccount(other, currency="EUR", pacer=pacer, stop_on=date(2026, 10, 2))
    source = _source({ACCOUNT: first, other: second}, pacer, breakdowns=["countries"])
    rows = list(source.resources["insights_campaigns"])
    assert {(r["account_id"], r["date"]) for r in rows} == {
        (ACCOUNT, date(2026, 10, d)) for d in (1, 2, 3)
    } | {(other, date(2026, 10, 1))}
    assert len(second.insight_params) == 2
    # Every resource after the stop ends at once: the breakdown asks nothing more of either account.
    asked = len(first.insight_params) + len(second.insight_params)
    assert list(source.resources["insights_countries"]) == []
    assert len(first.insight_params) + len(second.insight_params) == asked


# ---- what each cadence costs, at the restatement edge -----------------------------------------------------


@pytest.mark.parametrize("mode", ["daily", "weekly", "today"])
def test_each_cadence_costs_one_job_per_day_account_and_table(pacer: MetaPacer, mode: Any) -> None:
    """DESIGN.md §5: a 28-day window is about 28 jobs per account per day, the hourly one 2. Each level and
    breakdown is its own table, one job per day each."""
    today = date(2028, 3, 1)  # the weekly window reaches back across the leap day
    other = "100000000000002"
    accounts = {ACCOUNT: FakeAccount(pacer=pacer), other: FakeAccount(other, pacer=pacer)}
    source = meta_ads(
        account_ids=list(accounts),
        accounts=accounts,
        pacer=pacer,
        mode=mode,
        today=today,
        entities=[],
        levels=["campaign", "ad"],
        breakdowns=["age_gender"],
        sleep=lambda _: None,
    )
    for name in ("insights_campaigns", "insights_ads", "insights_age_gender"):
        list(source.resources[name])
    per_account = [[p["time_range"]["since"] for p in a.insight_params] for a in accounts.values()]
    window = cadence_window(mode, today)
    days = [d.isoformat() for d in window]
    assert len(days) == CADENCES[mode]
    for asked in per_account:
        assert len(asked) == 3 * CADENCES[mode] and sorted(set(asked)) == days
    if mode == "weekly":  # the oldest day Meta may still restate is in; the day before it is not
        assert days[0] == "2028-02-02" and "2028-02-29" in days and days[-1] == "2028-02-29"
    if mode == "today":
        assert days == ["2028-02-29", "2028-03-01"]


def test_breakdowns_stay_campaign_level_beside_an_ad_level_pull(pacer: MetaPacer) -> None:
    account = FakeAccount(pacer=pacer)
    source = _source({ACCOUNT: account}, pacer, levels=["ad"], breakdowns=["countries"])
    list(source.resources["insights_countries"])
    assert {p["level"] for p in account.insight_params} == {"campaign"}
    assert all("filtering" not in p for p in account.insight_params)  # no live-ad-set filter
    keys = {
        name: [
            c
            for c, h in dict(source.resources[name].compute_table_schema())["columns"].items()
            if h.get("merge_key")
        ]
        for name in ("insights_ads", "insights_countries")
    }
    assert keys == {
        "insights_ads": ["account_id", "date", "adset_id"],
        "insights_countries": ["account_id", "date"],
    }


# ---- values -----------------------------------------------------------------------------------------------


def test_a_spend_sent_as_a_json_number_keeps_its_written_decimals() -> None:
    """A float spend (a JSON number, not Meta's usual string) is read from its shortest repr, never widened
    to the binary expansion 0.1000000000000000055..."""
    assert shape_insight("campaign", ACCOUNT, "USD", _item(spend=0.1))["spend"] == Decimal("0.1")
    assert shape_insight("campaign", ACCOUNT, "USD", _item(spend=19.99))["spend"] == Decimal("19.99")
    assert shape_insight("campaign", ACCOUNT, "USD", _item(spend=7))["spend"] == Decimal(7)


def test_large_counts_and_spend_are_exact() -> None:
    row = shape_insight(
        "campaign",
        ACCOUNT,
        "IDR",
        _item(spend="98765432109876.54", impressions="9223372036854775807", clicks=2**40, reach="0"),
    )
    assert row["spend"] == Decimal("98765432109876.54")
    assert row["impressions"] == 9223372036854775807 and row["clicks"] == 2**40 and row["reach"] == 0
    total = sum((Decimal("0.01") for _ in range(1000)), Decimal(0))
    assert total == Decimal("10.00")  # summing a Decimal spend never drifts as float would


def test_two_identical_pulls_shape_identical_rows(pacer: MetaPacer) -> None:
    first = list(
        _source({ACCOUNT: FakeAccount(pacer=pacer)}, pacer, breakdowns=["age_gender"]).resources[
            "insights_age_gender"
        ]
    )
    second = list(
        _source({ACCOUNT: FakeAccount(pacer=pacer)}, pacer, breakdowns=["age_gender"]).resources[
            "insights_age_gender"
        ]
    )
    assert first == second and first


@pytest.mark.xfail(
    strict=True,
    reason='BUG: a null actions/action_values from Meta loads as the text "null", not the JSON list "[]"',
)
def test_null_actions_are_an_empty_json_list_like_missing_ones() -> None:
    """The marts columns promise "JSON list of {action_type, value}"; a missing list already loads as "[]"
    (round 1), and leads turn a null ``field_data`` into "[]". A null must too."""
    row = shape_insight("campaign", ACCOUNT, "USD", _item(actions=None, action_values=None))
    assert json.loads(row["actions"]) == [] and json.loads(row["action_values"]) == []


# ---- repeated options --------------------------------------------------------------------------------------


@pytest.mark.xfail(
    strict=True,
    reason="BUG: a level or breakdown named twice (--level campaign --level campaign) crashes in dlt with "
    "InvalidResourceDataTypeMultiplePipes instead of being pulled once",
)
@pytest.mark.parametrize("option", [{"levels": ["campaign", "campaign"]}, {"breakdowns": ["countries"] * 2}])
def test_a_level_or_breakdown_named_twice_is_pulled_once(pacer: MetaPacer, option: dict[str, Any]) -> None:
    """``main`` appends every ``--level``/``--breakdown`` given; repeating one must not crash the run nor
    pay twice for the same report jobs."""
    account = FakeAccount(pacer=pacer)
    source = _source({ACCOUNT: account}, pacer, **option)
    name = "insights_countries" if "breakdowns" in option else "insights_campaigns"
    list(source.resources[name])
    assert len(account.insight_params) == WINDOW.days
