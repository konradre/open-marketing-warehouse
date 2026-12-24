"""The meta_ads source: resources, hints, slice windows, a clean pacer stop, and the pipeline on dummy."""

from __future__ import annotations

from collections.abc import Iterator
from datetime import date, datetime
from decimal import Decimal
from pathlib import Path
from typing import Any

import dlt
import pytest

from omw.pacing import Decision, MetaPacer, StopReason
from omw.pipelines.meta_ads import run
from omw.sources.meta_ads import CADENCES, cadence_window, check_token, meta_ads
from omw.sources.meta_ads.leads import INITIAL_CREATED_TIME, leads_resource
from omw.sources.meta_ads.source import insights_params, shape_insight
from omw.sources.meta_ads.token import TokenExpiredError
from omw.sources.windows import Window
from tests.unit.meta_ads.conftest import ACCOUNT, FakeAccount, FakeJob, fake_lead_fetcher, fixture_rows

TODAY = date(2026, 10, 4)  # daily window 2026-09-27..10-03 covers the fixture days 10-01..03
WINDOW = Window(date(2026, 10, 1), date(2026, 10, 3))


def _source(account: FakeAccount, pacer: MetaPacer, **kwargs: Any) -> Any:
    return meta_ads(account_ids=[ACCOUNT], accounts={ACCOUNT: account}, pacer=pacer, window=WINDOW, **kwargs)


def test_cadences_end_yesterday() -> None:
    assert CADENCES == {"daily": 7, "weekly": 28, "today": 2}
    assert cadence_window("daily", TODAY) == Window(date(2026, 9, 27), date(2026, 10, 3))
    assert cadence_window("weekly", TODAY) == Window(date(2026, 9, 6), date(2026, 10, 3))


def test_today_cadence_ends_today() -> None:
    assert cadence_window("today", TODAY) == Window(date(2026, 10, 3), TODAY)


def test_resources_and_hints(account: FakeAccount, pacer: MetaPacer) -> None:
    source = _source(account, pacer, levels=["campaign", "ad"])
    assert set(source.resources) == {
        "campaigns",
        "ad_sets",
        "ads",
        "insights_campaigns",
        "insights_ads",
        "sync_windows",
    }
    campaigns: dict[str, Any] = dict(source.resources["campaigns"].compute_table_schema())
    assert campaigns["write_disposition"] == "merge"
    assert [c for c, h in campaigns["columns"].items() if h.get("primary_key")] == ["id"]
    insights: dict[str, Any] = dict(source.resources["insights_ads"].compute_table_schema())
    assert insights["x-merge-strategy"] == "delete-insert"
    # Ad level: only the ad sets a run fetched are replaced (live ones), never the whole day.
    assert [c for c, h in insights["columns"].items() if h.get("merge_key")] == [
        "account_id",
        "date",
        "adset_id",
    ]
    campaign_level: dict[str, Any] = dict(source.resources["insights_campaigns"].compute_table_schema())
    assert [c for c, h in campaign_level["columns"].items() if h.get("merge_key")] == ["account_id", "date"]
    assert insights["x-clickhouse-sort"] == ["account_id", "date", "campaign_id", "adset_id", "ad_id"]
    assert all(h["nullable"] is False for h in insights["columns"].values())
    assert account.currency_lookups == 1


def test_insights_params_per_level() -> None:
    campaign = insights_params("campaign", date(2026, 10, 1), 100)
    assert campaign["time_range"] == {"since": "2026-10-01", "until": "2026-10-01"}
    assert campaign["time_increment"] == 1 and campaign["level"] == "campaign"
    (status,) = campaign["filtering"]
    assert (status["field"], status["operator"]) == ("campaign.effective_status", "IN")
    ad = insights_params("ad", date(2026, 10, 1), 100)
    live, status = ad["filtering"]
    assert live == {"field": "adset.effective_status", "operator": "IN", "value": ["ACTIVE"]}
    assert (status["field"], status["operator"]) == ("ad.effective_status", "IN")


def test_shape_insight_types_and_report() -> None:
    row = shape_insight("campaign", ACCOUNT, "USD", fixture_rows("insights_campaigns_2026-10-01")[0])
    assert row["source"] == "meta_ads" and row["report"] == "campaigns" and row["level"] == "campaign"
    assert row["date"] == date(2026, 10, 1) and row["currency"] == "USD"
    assert row["spend"] == Decimal("48.50") and isinstance(row["impressions"], int)
    assert '"purchase"' in row["actions"]
    assert "adset_id" not in row
    ad_row = shape_insight("ad", ACCOUNT, "USD", fixture_rows("insights_ads_2026-10-01")[0])
    assert ad_row["report"] == "ads" and ad_row["ad_id"] == "23870000000000001"


def test_a_row_of_another_day_than_the_one_asked_for_is_not_loaded(pacer: MetaPacer) -> None:
    """Asked for 3 October, Meta answers with the rows of the 2nd. A row is stored under its own date: these
    would stand beside the rows the 2nd has, in a day nobody asked to replace. The day is not loaded."""

    class Astray(FakeAccount):
        def get_insights(self, params: dict[str, Any], is_async: bool = False) -> FakeJob:
            job = super().get_insights(params, is_async)
            if params["time_range"]["since"] == "2026-10-03":
                return FakeJob(fixture_rows("insights_campaigns_2026-10-02"))
            return job

    source = _source(Astray(pacer=pacer), pacer)
    with pytest.raises(Exception, match="was asked for 2026-10-03 and answered with rows of 2026-10-02"):
        list(source.resources["insights_campaigns"])


@pytest.mark.parametrize("stop", ["2026-10-04", None])
def test_a_row_that_ends_on_another_day_than_it_begins_is_not_loaded(
    pacer: MetaPacer, stop: str | None
) -> None:
    """It begins on the day that was asked for and ends a day later, or says no end: it holds more than the
    day it would be stored under, or nobody can tell. At every level."""

    class Wide(FakeAccount):
        def get_insights(self, params: dict[str, Any], is_async: bool = False) -> FakeJob:
            job = super().get_insights(params, is_async)
            if params["time_range"]["since"] != "2026-10-03":
                return job
            rows = fixture_rows(f"insights_{params['level']}s_2026-10-02")
            return FakeJob([{**row, "date_start": "2026-10-03", "date_stop": stop} for row in rows])

    for level in ("campaign", "ad"):
        source = _source(Wide(pacer=pacer), pacer, levels=(level,))
        with pytest.raises(Exception, match=f"answered with rows of 2026-10-03 to {stop}"):
            list(source.resources[f"insights_{level}s"])


def test_entities_and_insights_cover_the_window(account: FakeAccount, pacer: MetaPacer) -> None:
    source = _source(account, pacer)
    campaigns = list(source.resources["campaigns"])
    assert [c["account_id"] for c in campaigns] == [ACCOUNT, ACCOUNT]
    days = list(source.resources["insights_campaigns"])
    assert len(days) == 6
    assert [p["time_range"]["since"] for p in account.insight_params] == [
        "2026-10-01",
        "2026-10-02",
        "2026-10-03",
    ]


def test_a_pacer_stop_ends_the_window_with_the_complete_days(pacer: MetaPacer) -> None:
    account = FakeAccount(pacer=pacer, stop_on=date(2026, 10, 3))
    source = _source(account, pacer, entities=[])
    days = list(source.resources["insights_campaigns"])
    assert {row["date"] for row in days} == {date(2026, 10, 1), date(2026, 10, 2)}
    assert pacer.stopped is not None and pacer.stopped.reason is StopReason.UTILISATION


def test_a_stopped_run_loads_its_complete_days_but_is_not_logged_as_a_sync(
    tmp_path: Path, pacer: MetaPacer
) -> None:
    """The sync log is what the freshness check reads as "last successful sync" (DESIGN.md §7). A run the
    pacer ended before the window was complete is not one: its days load, its log row does not."""
    account = FakeAccount(pacer=pacer, stop_on=date(2026, 10, 3))
    result = run(
        _pipeline(tmp_path),
        "daily",
        [ACCOUNT],
        today=TODAY,
        pacer=pacer,
        apply_sql=False,
        record_ops=False,
        accounts={ACCOUNT: account},
    )
    assert result.stopped is not None and result.counts["insights_campaigns"] == 4
    assert result.counts.get("sync_windows", 0) == 0


def test_a_run_stopped_before_it_loads_reports_no_rows_of_an_earlier_run(
    tmp_path: Path, pacer: MetaPacer
) -> None:
    pipeline = _pipeline(tmp_path)
    kwargs: dict[str, Any] = {"today": TODAY, "apply_sql": False, "record_ops": False}
    first = run(
        pipeline, "daily", [ACCOUNT], pacer=pacer, accounts={ACCOUNT: FakeAccount(pacer=pacer)}, **kwargs
    )
    assert first.counts["insights_campaigns"] == 6
    blocked = MetaPacer(sleep=lambda _: None)
    account = FakeAccount(pacer=blocked, stop_on_currency=True)
    second = run(pipeline, "daily", [ACCOUNT], pacer=blocked, accounts={ACCOUNT: account}, **kwargs)
    assert second.stopped is not None and second.counts == {}


def test_resources_after_a_stop_do_nothing(pacer: MetaPacer) -> None:
    account = FakeAccount(pacer=pacer, stop_on=date(2026, 10, 1))
    source = _source(account, pacer)
    assert list(source.resources["insights_campaigns"]) == []
    assert list(source.resources["ads"]) == []
    assert account.entity_calls == []


def test_validation(account: FakeAccount, pacer: MetaPacer) -> None:
    with pytest.raises(ValueError, match="levels"):
        _source(account, pacer, levels=["adset"])
    with pytest.raises(ValueError, match="entities"):
        _source(account, pacer, entities=["leads"])
    with pytest.raises(ValueError, match="access_token"):
        meta_ads(account_ids=[ACCOUNT], access_token=None, pacer=pacer)


def test_token_check() -> None:
    assert check_token(None, TODAY).event is None
    assert check_token("2026-10-30", TODAY).event is None
    expiring = check_token("2026-10-08", TODAY)
    assert expiring.expiring and expiring.event == "token_expiring" and expiring.days_left == 4
    expired = check_token(date(2026, 10, 3), TODAY)
    assert expired.expired and expired.event == "token_expired"


def _pipeline(tmp_path: Path) -> dlt.Pipeline:
    return dlt.pipeline(
        pipeline_name="meta_ads_unit",
        destination=dlt.destinations.dummy(completed_prob=1.0),
        dataset_name="meta_ads",
        pipelines_dir=str(tmp_path),
    )


def test_run_loads_the_cadence_window(tmp_path: Path, pacer: MetaPacer) -> None:
    account = FakeAccount(pacer=pacer)
    result = run(
        _pipeline(tmp_path),
        "daily",
        [ACCOUNT],
        today=TODAY,
        pacer=pacer,
        apply_sql=False,
        record_ops=False,
        accounts={ACCOUNT: account},
    )
    assert result.counts["insights_campaigns"] == 6 and result.counts["campaigns"] == 2
    assert result.counts["sync_windows"] == 1
    assert result.stopped is None and result.events == []
    assert [p["time_range"]["since"] for p in account.insight_params][0] == "2026-09-27"


def test_run_records_a_stop_and_still_loads(tmp_path: Path, pacer: MetaPacer) -> None:
    account = FakeAccount(pacer=pacer, stop_on=date(2026, 10, 2))
    result = run(
        _pipeline(tmp_path),
        "weekly",
        [ACCOUNT],
        today=TODAY,
        pacer=pacer,
        apply_sql=False,
        record_ops=False,
        accounts={ACCOUNT: account},
    )
    assert result.stopped is not None
    assert result.counts.get("insights_campaigns", 0) == 2  # 2026-10-01 only
    assert [e.event for e in result.events] == ["stopped"]
    assert result.events[0].reason == "utilisation" and result.events[0].mode == "weekly"


def test_run_refuses_an_expired_token(tmp_path: Path, pacer: MetaPacer) -> None:
    with pytest.raises(TokenExpiredError):
        run(
            _pipeline(tmp_path),
            "daily",
            [ACCOUNT],
            today=TODAY,
            token_expires_at="2026-10-01",
            pacer=pacer,
            apply_sql=False,
            record_ops=False,
            accounts={ACCOUNT: FakeAccount(pacer=pacer)},
        )


def test_breakdowns_are_campaign_level_insights_in_their_own_tables(
    account: FakeAccount, pacer: MetaPacer
) -> None:
    source = _source(account, pacer, breakdowns=["age_gender", "countries"])
    assert {"insights_age_gender", "insights_countries"} <= set(source.resources)
    hints: dict[str, Any] = dict(source.resources["insights_age_gender"].compute_table_schema())
    assert hints["x-clickhouse-sort"] == ["account_id", "date", "campaign_id", "age", "gender"]
    assert {"age", "gender"} <= set(hints["columns"])
    rows = list(source.resources["insights_age_gender"])
    assert account.insight_params[0]["breakdowns"] == ["age", "gender"]
    assert account.insight_params[0]["level"] == "campaign"
    assert rows and rows[0]["report"] == "age_gender" and rows[0]["gender"] in ("female", "male")
    campaign_clicks = sum(int(r["clicks"]) for r in fixture_rows("insights_campaigns_2026-10-01"))
    segment_clicks = sum(r["clicks"] for r in rows if r["date"].isoformat() == "2026-10-01")
    assert (
        campaign_clicks - 2 <= segment_clicks <= campaign_clicks
    )  # integer shares never exceed the campaign
    with pytest.raises(ValueError, match="unknown breakdowns"):
        _source(account, pacer, breakdowns=["device"])


def test_leads_are_pulled_per_ad_after_the_cursor_without_exposing_answers(
    account: FakeAccount, pacer: MetaPacer
) -> None:
    source = _source(account, pacer, leads=True, lead_fetcher=fake_lead_fetcher)
    assert "leads" in source.resources
    rows = list(source.resources["leads"])
    assert [r["id"] for r in rows] == [f"2390000000000000{i}" for i in (1, 2, 3, 4)]
    assert rows[0]["date"].isoformat() == "2026-10-01" and rows[0]["field_count"] == 2
    assert rows[3]["is_organic"] is True and rows[1]["platform"] == "ig"
    assert "example.test" in rows[0]["field_data"]  # the answers stay in raw as JSON
    ad_ids = [ad_id for ad_id, _ in account.lead_calls]
    assert ad_ids == [a["id"] for a in fixture_rows("ads")]
    filtering = account.lead_calls[0][1]["filtering"][0]
    assert filtering["field"] == "time_created" and filtering["value"] == int(
        INITIAL_CREATED_TIME.timestamp()
    )
    hints: dict[str, Any] = dict(source.resources["leads"].compute_table_schema())
    assert hints["write_disposition"] == "merge" and hints["x-clickhouse-sort"] == ["id"]
    assert "leads" not in _source(account, pacer).resources


def test_an_injected_session_is_paced_once_and_shared_by_every_account() -> None:
    """``session`` is the HTTP seam under the SDK (fixture mode). Pacing it once per account would count
    and delay every response as many times as there are accounts."""
    from omw.demo.replay.transport import Call, FixtureAdapter, fixture_session

    def graph(call: Call) -> tuple[int, dict[str, str]]:
        return 200, {"id": call.path.rsplit("/", 2)[-2], "currency": "EUR"}

    adapter = FixtureAdapter({"graph.facebook.com": graph})
    session = fixture_session(adapter)
    pacer = MetaPacer(sleep=lambda _: None)
    source = meta_ads(account_ids=["1", "act_2"], access_token="tok", session=session, pacer=pacer)

    assert set(source.resources) >= {"campaigns", "insights_campaigns"}
    lookups = [call for call in adapter.calls if call.query.get("fields") == "currency"]
    assert [call.path.rstrip("/").rsplit("/", 1)[-1] for call in lookups] == ["act_1", "act_2"]
    assert all(call.query["access_token"] == "tok" for call in lookups)
    assert pacer.summary.requests == len(adapter.calls) == 2  # each response paced exactly once


def _leads_by_ad(leads: dict[str, list[tuple[str, str]]]) -> Any:
    """A lead fetcher over ``{ad_id: [(lead id, created_time)]}`` that honours Meta's ``time_created``
    filter. The dict can change between runs, as an ad's leads do."""

    def fetch(account: Any, ad_id: str, params: dict[str, Any]) -> Iterator[dict[str, Any]]:
        since = int(params["filtering"][0]["value"])
        for lead_id, created in leads.get(ad_id, []):
            if int(datetime.strptime(created, "%Y-%m-%dT%H:%M:%S%z").timestamp()) > since:
                yield {"id": lead_id, "ad_id": ad_id, "created_time": created}

    return fetch


def _lead_run(pipeline: dlt.Pipeline, pacer: MetaPacer, fetcher: Any) -> Any:
    return run(
        pipeline,
        "daily",
        [ACCOUNT],
        today=TODAY,
        pacer=pacer,
        leads=True,
        lead_fetcher=fetcher,
        entities=[],
        apply_sql=False,
        record_ops=False,
        accounts={ACCOUNT: FakeAccount(pacer=pacer)},
    )


def test_leads_of_ads_a_stopped_run_did_not_reach_are_loaded_by_the_next_run(tmp_path: Path) -> None:
    """Leads are fetched ad by ad. A run the pacer stops after the first ad has not asked the others, so
    the cursor must not move past their leads: the newest lead of the first ad says nothing about them."""
    first_ad, second_ad = (a["id"] for a in fixture_rows("ads")[:2])
    leads = {
        first_ad: [("23900000000000011", "2026-10-03T17:15:00+0000")],
        second_ad: [("23900000000000012", "2026-10-01T09:15:00+0000")],
    }
    fetch = _leads_by_ad(leads)
    pipeline = _pipeline(tmp_path)

    stopping = MetaPacer(sleep=lambda _: None)

    def stop_at_the_second_ad(account: Any, ad_id: str, params: dict[str, Any]) -> Iterator[dict[str, Any]]:
        if ad_id == second_ad:
            stopping.apply(Decision(96.0, "x-app-usage:call_count", 0.0, StopReason.UTILISATION, "simulated"))
        return fetch(account, ad_id, params)

    first = _lead_run(pipeline, stopping, stop_at_the_second_ad)
    assert first.stopped is not None and first.counts["leads"] == 1

    second = _lead_run(pipeline, MetaPacer(sleep=lambda _: None), fetch)
    assert second.stopped is None
    assert second.counts.get("leads", 0) >= 1  # the lead of the second ad, older than the first ad's


def test_a_lead_that_arrives_on_an_ad_already_asked_is_loaded_by_the_next_run(tmp_path: Path) -> None:
    """The pass takes time. A lead created on the first ad after it was asked is older than a lead the
    second ad returns a moment later; the next run must still ask for it."""
    first_ad, second_ad = (a["id"] for a in fixture_rows("ads")[:2])
    leads = {second_ad: [("23900000000000022", "2026-10-03T12:01:00+0000")]}
    accounts = {ACCOUNT: FakeAccount()}

    def resource() -> Any:
        return leads_resource(accounts, 100, lambda _name, items: items, _leads_by_ad(leads))

    pipeline = _pipeline(tmp_path)
    pipeline.run(resource())
    assert pipeline.last_trace.last_normalize_info.row_counts["leads"] == 1
    leads[first_ad] = [("23900000000000021", "2026-10-03T12:00:30+0000")]  # visible only after the pass
    pipeline.run(resource())
    loaded = pipeline.last_trace.last_normalize_info.row_counts["leads"]
    assert loaded == 2  # the late lead, and the other one again inside the overlap (merged on id)
