"""Edge cases of the insights resources: row shaping, the per-day slice, restatement, errors and re-runs.

There is no in-process destination that applies dlt's ``delete-insert`` merge here (no DuckDB, no Docker in
unit tests), so ``_replace`` models it as dlt documents it: every destination row whose merge-key values
match a row of the load is deleted, then the load is inserted, except the rows its ``hard_delete`` column
flags (the clearing rows of ``omw.sources.slices``), which only delete. The model is checked against the
hints the resource declares, so it only holds while those hints say ``delete-insert`` on that key with that
``hard_delete`` column. ``tests/unit/test_slices.py`` checks the same against the SQL dlt runs on ClickHouse.
"""

from __future__ import annotations

import json
from collections.abc import Iterable, Sequence
from datetime import date
from decimal import Decimal
from typing import Any

import pytest
from facebook_business.exceptions import FacebookRequestError

from omw.pacing import MetaPacer
from omw.sources.meta_ads import meta_ads
from omw.sources.meta_ads.helpers import JobPolling
from omw.sources.meta_ads.source import insights_params, shape_insight
from omw.sources.slices import CLEARED, is_cleared
from omw.sources.windows import Window
from tests.unit.meta_ads.conftest import ACCOUNT, FakeAccount, FakeJob, fixture_rows

WINDOW = Window(date(2026, 10, 1), date(2026, 10, 3))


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


def _merge_key(source: Any, resource: str) -> list[str]:
    hints: dict[str, Any] = dict(source.resources[resource].compute_table_schema())
    assert hints["write_disposition"] == "merge" and hints["x-merge-strategy"] == "delete-insert"
    assert hints["columns"][CLEARED].get("hard_delete") is True
    return [name for name, column in hints["columns"].items() if column.get("merge_key")]


def _replace(table: list[dict[str, Any]], load: Iterable[dict[str, Any]], key: Sequence[str]) -> None:
    """dlt's ``delete-insert`` on ``merge_key``: drop the rows the load's key values match, then insert
    the load's rows that the ``hard_delete`` column does not flag."""
    rows = list(load)
    loaded = {tuple(row[k] for k in key) for row in rows}
    table[:] = [row for row in table if tuple(row[k] for k in key) not in loaded]
    table.extend(row for row in rows if not is_cleared(row))


class EmptyDays(FakeAccount):
    """An account whose insights jobs return no row for the given days (a day Meta no longer reports)."""

    def __init__(self, empty: set[str], **kwargs: Any) -> None:
        super().__init__(**kwargs)
        self.empty = empty

    def get_insights(self, params: dict[str, Any], is_async: bool = False) -> FakeJob:
        job = super().get_insights(params, is_async)
        return FakeJob([]) if params["time_range"]["since"] in self.empty else job


# ---- shaping ---------------------------------------------------------------------------------------------


def _item(**overrides: Any) -> dict[str, Any]:
    item = dict(fixture_rows("insights_campaigns_2026-10-01")[0])
    item.update(overrides)
    return item


def test_spend_keeps_every_decimal_meta_sends_and_is_never_a_float() -> None:
    for sent, kept in (("0.1", "0.1"), ("1234567.89", "1234567.89"), ("0.005", "0.005"), ("12", "12")):
        spend = shape_insight("campaign", ACCOUNT, "USD", _item(spend=sent))["spend"]
        assert isinstance(spend, Decimal) and spend == Decimal(kept)


def test_spend_of_a_zero_offset_currency_is_whole_units_as_sent() -> None:
    """Insights spend is already in the account currency's major units (unlike budgets, which are minor
    units): a JPY spend of 1500 is 1500 yen, not 15."""
    row = shape_insight("campaign", ACCOUNT, "JPY", _item(spend="1500"))
    assert row["spend"] == Decimal("1500") and row["currency"] == "JPY"
    usd = shape_insight("campaign", ACCOUNT, "USD", _item(spend="15.00"))
    assert usd["spend"] == Decimal("15.00")


def test_missing_and_empty_metrics_are_zero_not_null() -> None:
    item = _item(spend="", impressions=None, ctr="")
    for name in ("clicks", "reach", "cpc", "cpm", "frequency", "actions", "action_values"):
        item.pop(name)
    row = shape_insight("campaign", ACCOUNT, "USD", item)
    assert row["spend"] == Decimal(0) and row["impressions"] == 0 and row["clicks"] == 0 and row["reach"] == 0
    assert row["ctr"] == 0.0 and row["cpc"] == 0.0 and row["cpm"] == 0.0 and row["frequency"] == 0.0
    assert row["actions"] == "[]" and row["action_values"] == "[]"


def test_actions_are_compact_json_that_round_trips() -> None:
    row = shape_insight("campaign", ACCOUNT, "USD", _item())
    assert json.loads(row["actions"]) == _item()["actions"]
    assert " " not in row["actions"]


def test_the_day_is_date_start_as_meta_reports_it_in_the_account_timezone() -> None:
    row = shape_insight("campaign", ACCOUNT, "USD", _item(date_start="2026-12-31", date_stop="2026-12-31"))
    assert row["date"] == date(2026, 12, 31)


def test_a_missing_id_or_name_is_an_empty_string() -> None:
    item = _item()
    item.pop("campaign_name")
    row = shape_insight("ad", ACCOUNT, "USD", item)
    assert (
        row["campaign_name"] == "" and row["adset_id"] == "" and row["ad_id"] == "" and row["ad_name"] == ""
    )


def test_a_null_id_or_name_is_an_empty_string_not_none() -> None:
    """Columns are non-nullable text with an empty default (entities and leads use ``or ""``); a null Meta
    sends must not reach marts as a campaign called "None" (and a campaign key ``none``)."""
    row = shape_insight("ad", ACCOUNT, "USD", _item(campaign_name=None, adset_name=None, ad_id=None))
    assert row["campaign_name"] == "" and row["adset_name"] == "" and row["ad_id"] == ""
    segment = shape_insight("campaign", ACCOUNT, "USD", _item(country=None), breakdown="countries")
    assert segment["country"] == ""


def test_breakdown_rows_carry_their_segment_and_report() -> None:
    row = shape_insight("campaign", ACCOUNT, "USD", _item(age="25-34", gender="unknown"), "age_gender")
    assert row["report"] == "age_gender" and row["level"] == "campaign"
    assert (row["age"], row["gender"]) == ("25-34", "unknown")


def test_insights_params_ask_one_day_with_the_attribution_windows() -> None:
    params = insights_params("campaign", date(2026, 2, 28), 25, "placements")
    assert params["time_range"] == {"since": "2026-02-28", "until": "2026-02-28"}
    assert params["action_attribution_windows"] == ["7d_click", "1d_view"]
    assert params["breakdowns"] == ["publisher_platform", "platform_position"] and params["limit"] == 25


# ---- the per-day slice -----------------------------------------------------------------------------------


def test_days_are_asked_oldest_first_and_every_row_of_a_day_is_kept(pacer: MetaPacer) -> None:
    account = FakeAccount(pacer=pacer)
    rows = list(_source({ACCOUNT: account}, pacer, page_size=1).resources["insights_campaigns"])
    asked = [p["time_range"]["since"] for p in account.insight_params]
    assert asked == sorted(asked) == ["2026-10-01", "2026-10-02", "2026-10-03"]
    assert len(rows) == 6  # page_size is the SDK's page, not a cap on the day: both campaigns of each day


def test_the_result_is_paged_with_the_page_size(pacer: MetaPacer) -> None:
    jobs: list[FakeJob] = []

    class Recording(FakeAccount):
        def get_insights(self, params: dict[str, Any], is_async: bool = False) -> FakeJob:
            jobs.append(super().get_insights(params, is_async))
            return jobs[-1]

    list(_source({ACCOUNT: Recording(pacer=pacer)}, pacer, page_size=7).resources["insights_campaigns"])
    assert [job.result_params for job in jobs] == [{"limit": 7}] * 3


def test_an_empty_day_does_not_end_the_window(pacer: MetaPacer) -> None:
    account = EmptyDays({"2026-10-02"}, pacer=pacer)
    items = list(_source({ACCOUNT: account}, pacer).resources["insights_campaigns"])
    rows = [r for r in items if not is_cleared(r)]  # the empty day yields a clearing row, not data
    assert {r["date"] for r in rows} == {date(2026, 10, 1), date(2026, 10, 3)}
    assert [r["date"] for r in items if is_cleared(r)] == [date(2026, 10, 2)]
    assert len(account.insight_params) == 3


def test_a_window_with_no_rows_yields_nothing_and_does_not_fail(pacer: MetaPacer) -> None:
    account = FakeAccount(pacer=pacer)
    window = Window(date(2026, 11, 1), date(2026, 11, 2))
    assert list(_source({ACCOUNT: account}, pacer, window=window).resources["insights_campaigns"]) == []


def test_every_account_gets_its_own_currency_and_id(pacer: MetaPacer) -> None:
    other = "100000000000002"
    accounts = {ACCOUNT: FakeAccount(pacer=pacer), other: FakeAccount(other, currency="JPY", pacer=pacer)}
    rows = list(_source(accounts, pacer).resources["insights_campaigns"])
    assert {(r["account_id"], r["currency"]) for r in rows} == {(ACCOUNT, "USD"), (other, "JPY")}
    assert [a.currency_lookups for a in accounts.values()] == [1, 1]


def test_a_failed_report_job_fails_the_resource_instead_of_loading_an_empty_day(pacer: MetaPacer) -> None:
    class Failing(FakeAccount):
        def get_insights(self, params: dict[str, Any], is_async: bool = False) -> FakeJob:
            super().get_insights(params, is_async)
            return FakeJob([], [{"id": "1", "async_status": "Job Failed", "async_percent_completion": 0}])

    with pytest.raises(Exception, match="Job Failed"):
        list(_source({ACCOUNT: Failing(pacer=pacer)}, pacer).resources["insights_campaigns"])
    assert pacer.stopped is None


def test_a_job_that_never_starts_fails_the_resource(pacer: MetaPacer) -> None:
    class Stuck(FakeAccount):
        def get_insights(self, params: dict[str, Any], is_async: bool = False) -> FakeJob:
            super().get_insights(params, is_async)
            return FakeJob(
                [], [{"id": "1", "async_status": "Job Not Started", "async_percent_completion": 0}]
            )

    polling = JobPolling(first_wait_seconds=0, max_wait_seconds=0, max_wait_to_start_seconds=-1)
    with pytest.raises(Exception, match="did not start"):
        list(_source({ACCOUNT: Stuck(pacer=pacer)}, pacer, polling=polling).resources["insights_campaigns"])


def test_an_auth_error_from_the_sdk_is_surfaced_not_swallowed_as_a_stop(pacer: MetaPacer) -> None:
    body = json.dumps({"error": {"code": 190, "type": "OAuthException", "message": "Session has expired"}})

    class Expired(FakeAccount):
        def get_insights(self, params: dict[str, Any], is_async: bool = False) -> FakeJob:
            raise FacebookRequestError("Call was not successful", {}, 400, {}, body)

    with pytest.raises(Exception, match="Session has expired|not successful"):
        list(_source({ACCOUNT: Expired(pacer=pacer)}, pacer).resources["insights_campaigns"])
    assert pacer.stopped is None


# ---- restatement and re-runs ----------------------------------------------------------------------------


def test_a_restated_day_replaces_its_rows_instead_of_adding_a_second_copy(pacer: MetaPacer) -> None:
    table: list[dict[str, Any]] = []
    first = _source({ACCOUNT: FakeAccount(pacer=pacer)}, pacer)
    key = _merge_key(first, "insights_campaigns")
    assert key == ["account_id", "date"]
    _replace(table, first.resources["insights_campaigns"], key)

    restated = {"2026-10-02": fixture_rows("insights_campaigns_restated_2026-10-02")}
    second = _source({ACCOUNT: FakeAccount(pacer=pacer, restated=restated)}, pacer)
    _replace(table, second.resources["insights_campaigns"], key)

    assert len(table) == 6
    day = [r for r in table if r["date"] == date(2026, 10, 2)]
    assert sorted(r["spend"] for r in day) == [Decimal("23.40"), Decimal("51.75")]
    assert len({(r["date"], r["campaign_id"]) for r in table}) == len(table)


def test_a_rerun_of_the_same_window_is_idempotent(pacer: MetaPacer) -> None:
    table: list[dict[str, Any]] = []
    for _ in range(3):
        source = _source({ACCOUNT: FakeAccount(pacer=pacer)}, pacer, levels=["ad"])
        _replace(table, source.resources["insights_ads"], _merge_key(source, "insights_ads"))
    once: list[dict[str, Any]] = []
    source = _source({ACCOUNT: FakeAccount(pacer=pacer)}, pacer, levels=["ad"])
    _replace(once, source.resources["insights_ads"], _merge_key(source, "insights_ads"))
    key = ("date", "ad_id")
    assert sorted(table, key=lambda r: tuple(r[k] for k in key)) == sorted(
        once, key=lambda r: tuple(r[k] for k in key)
    )


def test_an_ad_set_paused_since_keeps_its_ad_rows_while_live_ones_are_replaced(pacer: MetaPacer) -> None:
    days = ("2026-10-01", "2026-10-02", "2026-10-03")
    paused = "23860000000000009"
    paused_rows = {
        day: [
            {**row, "adset_id": paused, "ad_id": f"2387000000000009{i}", "spend": "9.99"}
            for i, row in enumerate(fixture_rows(f"insights_ads_{day}"))
        ]
        for day in days
    }
    while_live = {day: fixture_rows(f"insights_ads_{day}") + paused_rows[day] for day in days}
    table: list[dict[str, Any]] = []
    source = _source({ACCOUNT: FakeAccount(pacer=pacer, restated=while_live)}, pacer, levels=["ad"])
    key = _merge_key(source, "insights_ads")
    _replace(table, source.resources["insights_ads"], key)
    before = len(table)

    restated = {
        day: [{**row, "spend": "1.00"} for row in fixture_rows(f"insights_ads_{day}")] for day in days
    }
    rerun = _source({ACCOUNT: FakeAccount(pacer=pacer, restated=restated)}, pacer, levels=["ad"])
    _replace(table, rerun.resources["insights_ads"], key)
    assert len(table) == before
    assert {r["spend"] for r in table if r["adset_id"] == paused} == {Decimal("9.99")}
    assert {r["spend"] for r in table if r["adset_id"] != paused} == {Decimal("1.00")}


def test_a_day_meta_no_longer_reports_is_cleared_by_the_re_pull(pacer: MetaPacer) -> None:
    """The run replaces the ``(account_id, date)`` slice it fetched (module docstring, DESIGN.md §4). A day
    in the window that now comes back empty was fetched too; its earlier rows must not survive as spend."""
    table: list[dict[str, Any]] = []
    first = _source({ACCOUNT: FakeAccount(pacer=pacer)}, pacer)
    key = _merge_key(first, "insights_campaigns")
    _replace(table, first.resources["insights_campaigns"], key)

    second = _source({ACCOUNT: EmptyDays({"2026-10-02"}, pacer=pacer)}, pacer)
    _replace(table, second.resources["insights_campaigns"], key)
    assert [r for r in table if r["date"] == date(2026, 10, 2)] == []
