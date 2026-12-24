"""Meta Ads fixtures loaded through dlt into ClickHouse as `pipeline`, read back as `agent`; ops events."""

from __future__ import annotations

from collections.abc import Iterator
from datetime import date, datetime, timedelta
from decimal import Decimal
from typing import Any

import dlt
import pytest
from clickhouse_connect.driver.client import Client
from clickhouse_connect.driver.exceptions import DatabaseError

from omw.checks.freshness import freshness_checks
from omw.checks.results import Status
from omw.pacing import MetaPacer
from omw.pipelines.destination import clickhouse
from omw.pipelines.meta_ads import run
from tests.integration.conftest import setting
from tests.unit.meta_ads.conftest import ACCOUNT, FakeAccount, FakeJob, fake_lead_fetcher, fixture_rows

pytestmark = pytest.mark.integration

DATASET = "meta_ads"
TODAY = date(2026, 10, 4)  # daily window 2026-09-27..10-03 covers the fixture days


def _destination() -> Any:
    return clickhouse(
        credentials={
            "host": setting("OMW_CLICKHOUSE_HOST"),
            "port": int(setting("OMW_CLICKHOUSE_NATIVE_PORT")),
            "http_port": int(setting("OMW_CLICKHOUSE_HTTP_PORT")),
            "username": "pipeline",
            "password": setting("OMW_PIPELINE_PASSWORD"),
            "database": "raw",
            "secure": 0,
        }
    )


def _drop_everything(admin_client: Client) -> None:
    tables = admin_client.query(
        "SELECT database, name, engine FROM system.tables WHERE (database = 'raw' AND name LIKE {p:String}) "
        "OR (database = 'marts' AND name LIKE {p:String})",
        parameters={"p": f"{DATASET}%"},
    ).result_rows
    for database, name, engine in tables:
        kind = "VIEW" if engine == "View" else "TABLE"
        admin_client.command(f"DROP {kind} IF EXISTS {database}.`{name}`")
    admin_client.command("DROP TABLE IF EXISTS ops.pacing_events")


@pytest.fixture(scope="module")
def loaded(admin_client: Client, tmp_path_factory: pytest.TempPathFactory) -> Iterator[dlt.Pipeline]:
    _drop_everything(admin_client)
    pipeline = dlt.pipeline(
        pipeline_name="meta_ads_it",
        destination=_destination(),
        dataset_name=DATASET,
        pipelines_dir=str(tmp_path_factory.mktemp("dlt")),
    )
    pacer = MetaPacer(sleep=lambda _: None)
    result = run(
        pipeline,
        "daily",
        [ACCOUNT],
        levels=["campaign", "ad"],
        breakdowns=["age_gender", "countries", "placements"],
        leads=True,
        lead_fetcher=fake_lead_fetcher,
        today=TODAY,
        pacer=pacer,
        accounts={ACCOUNT: FakeAccount(pacer=pacer)},
    )
    assert result.counts["insights_campaigns"] == 6 and result.counts["insights_ads"] == 6
    assert result.counts["leads"] == 4
    assert result.counts["insights_age_gender"] == 12 and result.counts["insights_countries"] == 4
    yield pipeline
    _drop_everything(admin_client)


def test_raw_tables_follow_the_conventions(loaded: dlt.Pipeline, admin_client: Client) -> None:
    expected = {
        "insights_campaigns": "account_id, date, campaign_id",
        "insights_ads": "account_id, date, campaign_id, adset_id, ad_id",
        "campaigns": "id",
    }
    for table, sort_key in expected.items():
        rows = admin_client.query(
            "SELECT sorting_key FROM system.tables WHERE database = 'raw' AND name = {t:String}",
            parameters={"t": f"{DATASET}___{table}"},
        ).result_rows
        assert rows and rows[0][0] == sort_key, table
    types = admin_client.query(
        "SELECT name, type FROM system.columns WHERE database = 'raw' AND table = {t:String}",
        parameters={"t": f"{DATASET}___insights_campaigns"},
    ).result_rows
    assert not [c for c, t in types if "Nullable" in t and not c.startswith("_dlt")], types


def test_agent_reads_both_grains_through_commented_views(loaded: dlt.Pipeline, agent_client: Client) -> None:
    for grain in ("campaigns", "ads"):
        view = f"marts.{DATASET}_{grain}"
        count, reports = agent_client.query(f"SELECT count(), uniqExact(report) FROM {view}").result_rows[0]
        assert count == 6 and reports == 1, view
        columns = agent_client.query(
            "SELECT name, type, comment FROM system.columns WHERE database = 'marts' AND table = {t:String}",
            parameters={"t": f"{DATASET}_{grain}"},
        ).result_rows
        assert columns and all(comment for _, _, comment in columns), [c for c, _, m in columns if not m]
        by_name = {c: t for c, t, _ in columns}
        assert by_name["spend"].startswith("Decimal") and by_name["account_id"] == "LowCardinality(String)"
    spend = agent_client.query(
        f"SELECT sum(spend) FROM marts.{DATASET}_campaigns WHERE date = '2026-10-01'"
    ).result_rows[0][0]
    assert Decimal(str(spend)) == Decimal("70.60")


def test_entity_lists_carry_budgets_in_the_account_currency(
    loaded: dlt.Pipeline, agent_client: Client
) -> None:
    campaigns = {
        r[0]: r[1:]
        for r in agent_client.query(
            "SELECT campaign_name, currency, daily_budget, lifetime_budget, status, stop_time "
            f"FROM marts.{DATASET}_campaign_list"
        ).result_rows
    }
    prospecting = campaigns["Widgets - Prospecting"]
    assert prospecting[0] == "USD" and Decimal(str(prospecting[1])) == Decimal("50")  # "5000" cents
    assert Decimal(str(prospecting[2])) == Decimal("0") and prospecting[3] == "ACTIVE"
    assert prospecting[4] == datetime(1970, 1, 1)  # open-ended: the optional time is absent in the fixture
    ad_sets = {
        r[0]: r[1:]
        for r in agent_client.query(
            "SELECT adset_name, campaign_name, currency, bid_amount, daily_budget "
            f"FROM marts.{DATASET}_ad_set_list"
        ).result_rows
    }
    assert (
        ad_sets["Prospecting - Broad"][0] == "Widgets - Prospecting"
        and ad_sets["Prospecting - Broad"][1] == "USD"
    )
    for view in ("campaign_list", "ad_set_list", "ad_list"):
        columns = agent_client.query(
            "SELECT name, comment FROM system.columns WHERE database = 'marts' AND table = {t:String}",
            parameters={"t": f"{DATASET}_{view}"},
        ).result_rows
        assert columns and all(comment for _, comment in columns), view


def test_breakdowns_sum_to_campaigns_on_spend_and_clicks(loaded: dlt.Pipeline, agent_client: Client) -> None:
    for view in ("age_gender", "countries", "placements"):
        rows = agent_client.query(
            f"SELECT b.date, b.campaign_id, sum(b.spend), sum(b.clicks), any(c.spend), any(c.clicks) "
            f"FROM marts.{DATASET}_{view} AS b "
            f"JOIN marts.{DATASET}_campaigns AS c ON c.date = b.date AND c.campaign_id = b.campaign_id "
            "GROUP BY b.date, b.campaign_id"
        ).result_rows
        assert rows, view
        for _, _, spend, clicks, campaign_spend, campaign_clicks in rows:
            assert Decimal(str(spend)) <= Decimal(str(campaign_spend)) and clicks <= campaign_clicks
            assert Decimal(str(spend)) >= Decimal(str(campaign_spend)) - Decimal("0.02")
        columns = agent_client.query(
            "SELECT name, comment FROM system.columns WHERE database = 'marts' AND table = {t:String}",
            parameters={"t": f"{DATASET}_{view}"},
        ).result_rows
        assert columns and all(comment for _, comment in columns), view


def test_leads_are_counted_in_the_account_currency_without_answers(
    loaded: dlt.Pipeline, admin_client: Client, agent_client: Client
) -> None:
    rows = agent_client.query(
        "SELECT date, currency, campaign_id, ad_id, is_organic, platform, answer_count "
        f"FROM marts.{DATASET}_leads ORDER BY lead_id"
    ).result_rows
    assert len(rows) == 4 and rows[0][1] == "USD" and rows[0][6] == 2 and rows[1][5] == "ig"
    assert rows[3][4] is True and rows[0][2] == "23850000000000001"
    assert [r[0].isoformat() for r in rows] == ["2026-10-01", "2026-10-02", "2026-10-03", "2026-10-03"]
    columns = {
        name: comment
        for name, comment in agent_client.query(
            "SELECT name, comment FROM system.columns WHERE database = 'marts' AND table = {t:String}",
            parameters={"t": f"{DATASET}_leads"},
        ).result_rows
    }
    assert columns and all(columns.values()) and "field_data" not in columns
    assert (
        "example.test"
        in admin_client.query("SELECT field_data FROM raw.meta_ads___leads ORDER BY id LIMIT 1").result_rows[
            0
        ][0]
    )


def test_raw_stays_invisible_to_the_agent(loaded: dlt.Pipeline, agent_client: Client) -> None:
    with pytest.raises(DatabaseError, match="Code: 497"):
        agent_client.query(f"SELECT count() FROM raw.{DATASET}___insights_campaigns")
    with pytest.raises(DatabaseError, match="Code: 497"):
        agent_client.query("SELECT count() FROM ops.pacing_events")


def test_restated_days_are_replaced_not_duplicated(loaded: dlt.Pipeline, agent_client: Client) -> None:
    pacer = MetaPacer(sleep=lambda _: None)
    restated = {"2026-10-02": fixture_rows("insights_campaigns_restated_2026-10-02")}
    run(
        loaded,
        "daily",
        [ACCOUNT],
        today=TODAY,
        pacer=pacer,
        accounts={ACCOUNT: FakeAccount(pacer=pacer, restated=restated)},
    )
    rows = agent_client.query(
        f"SELECT date, count(), sum(spend) FROM marts.{DATASET}_campaigns GROUP BY date ORDER BY date"
    ).result_rows
    assert [(d, n) for d, n, _ in rows] == [
        (date(2026, 10, 1), 2),
        (date(2026, 10, 2), 2),
        (date(2026, 10, 3), 2),
    ]
    assert Decimal(str(rows[1][2])) == Decimal("75.15")


def test_a_stopped_run_keeps_complete_days_and_records_the_reason(
    loaded: dlt.Pipeline, admin_client: Client, agent_client: Client
) -> None:
    pacer = MetaPacer(sleep=lambda _: None)
    account = FakeAccount(pacer=pacer, stop_on=date(2026, 10, 3))
    result = run(loaded, "weekly", [ACCOUNT], today=TODAY, pacer=pacer, accounts={ACCOUNT: account})
    assert result.stopped is not None and result.counts.get("insights_campaigns") == 4
    assert agent_client.query(f"SELECT count() FROM marts.{DATASET}_campaigns").result_rows[0][0] == 6
    events = admin_client.query(
        "SELECT source, account_id, mode, event, reason, utilisation FROM ops.pacing_events "
        "ORDER BY recorded_at"
    ).result_rows
    assert events == [("meta_ads", ACCOUNT, "weekly", "stopped", "utilisation", 96.0)]


def test_a_stopped_run_does_not_count_as_a_sync_for_freshness(
    loaded: dlt.Pipeline, admin_client: Client
) -> None:
    """DESIGN.md §7: freshness is the last successful sync. A run the pacer ended on its first day loads
    nothing new and must not move the sync log; the next freshness check still counts from the last run
    that completed its window, and fails once that is past the budget."""
    log_sql = f"SELECT count(), max(loaded_at) FROM raw.{DATASET}___sync_windows"
    before = admin_client.query(log_sql).result_rows[0]
    pacer = MetaPacer(sleep=lambda _: None)
    account = FakeAccount(pacer=pacer, stop_on=date(2026, 9, 27))
    result = run(loaded, "daily", [ACCOUNT], today=TODAY, pacer=pacer, accounts={ACCOUNT: account})
    assert result.stopped is not None and result.counts.get("insights_campaigns", 0) == 0
    assert admin_client.query(log_sql).result_rows[0] == before

    last_complete: datetime = before[1].replace(tzinfo=None)
    budgets = {"meta_ads": 30.0}
    [late] = freshness_checks(admin_client, last_complete + timedelta(hours=31), budgets)
    assert late.status is Status.FAIL and "31.0h ago" in late.detail
    [in_time] = freshness_checks(admin_client, last_complete + timedelta(hours=1), budgets)
    assert in_time.status is Status.PASS


class TwoAdSets(FakeAccount):
    """Ad-level insights of two ad sets, one ad each, on the three fixture days. ``paused`` names ad sets
    paused since: Meta leaves their ads out of a query filtered on ``adset.effective_status`` ACTIVE."""

    paused: frozenset[str] = frozenset()

    def get_insights(self, params: dict[str, Any], is_async: bool = False) -> FakeJob:
        if params["level"] != "ad":
            return super().get_insights(params, is_async)
        day = params["time_range"]["since"]
        live_only = any(f["field"] == "adset.effective_status" for f in params.get("filtering", []))
        rows = [
            {
                "date_start": day,
                "date_stop": day,
                "campaign_id": "23850000000000001",
                "adset_id": adset_id,
                "ad_id": ad_id,
                "impressions": "1000",
                "clicks": "50",
                "spend": spend,
            }
            for adset_id, ad_id, spend in (
                ("23860000000000001", "23870000000000001", "28.00"),
                ("23860000000000009", "23870000000000009", "12.00"),
            )
            if "2026-10-01" <= day <= "2026-10-03" and not (live_only and adset_id in self.paused)
        ]
        return FakeJob(rows)


def test_pausing_an_ad_set_keeps_the_ad_rows_of_the_days_it_ran(
    loaded: dlt.Pipeline, agent_client: Client
) -> None:
    """Ad-level insights are pulled for live ad sets only (DESIGN.md §5). An ad set paused today still ran
    last week: re-pulling the window without it must not delete what it spent on those days."""
    by_day = f"SELECT date, sum(spend), count() FROM marts.{DATASET}_ads GROUP BY date ORDER BY date"

    def sync(paused: frozenset[str]) -> list[tuple[date, Decimal, int]]:
        pacer = MetaPacer(sleep=lambda _: None)
        account = TwoAdSets(pacer=pacer)
        account.paused = paused
        run(loaded, "daily", [ACCOUNT], levels=["ad"], today=TODAY, pacer=pacer, accounts={ACCOUNT: account})
        return [(d, Decimal(str(s)), n) for d, s, n in agent_client.query(by_day).result_rows]

    both = sync(frozenset())
    assert both == [(date(2026, 10, day), Decimal("40"), 2) for day in (1, 2, 3)]
    assert sync(frozenset({"23860000000000009"})) == both


def test_budgets_of_an_account_in_rupiah_are_whole_units(loaded: dlt.Pipeline, agent_client: Client) -> None:
    """Meta gives IDR an offset of 1: a budget of "5000" is Rp 5 000, not Rp 50.00. The last test of the
    module, because it turns the fixture account into a rupiah account."""
    pacer = MetaPacer(sleep=lambda _: None)
    account = FakeAccount(pacer=pacer, currency="IDR")
    run(loaded, "daily", [ACCOUNT], today=TODAY, pacer=pacer, accounts={ACCOUNT: account})
    listed = agent_client.query(
        f"SELECT campaign_id, currency, daily_budget, lifetime_budget FROM marts.{DATASET}_campaign_list"
    ).result_rows
    reported = {c["id"]: c for c in fixture_rows("campaigns")}
    assert listed and {currency for _, currency, _, _ in listed} == {"IDR"}
    for campaign_id, _, daily, lifetime in listed:
        assert Decimal(str(daily)) == Decimal(reported[campaign_id].get("daily_budget") or 0), campaign_id
        assert Decimal(str(lifetime)) == Decimal(reported[campaign_id].get("lifetime_budget") or 0)
    assert any(Decimal(str(daily)) > 0 for _, _, daily, _ in listed)
    ad_sets = agent_client.query(
        f"SELECT adset_id, daily_budget, bid_amount FROM marts.{DATASET}_ad_set_list"
    ).result_rows
    reported_sets = {s["id"]: s for s in fixture_rows("ad_sets")}
    for adset_id, daily, bid in ad_sets:
        assert Decimal(str(daily)) == Decimal(reported_sets[adset_id].get("daily_budget") or 0), adset_id
        assert Decimal(str(bid)) == Decimal(reported_sets[adset_id].get("bid_amount") or 0), adset_id
