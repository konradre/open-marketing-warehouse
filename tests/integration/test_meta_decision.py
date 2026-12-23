"""The Meta decision data on ClickHouse: planted numbers come back exactly, and a day that is not whole never
reads as zero. Loaded as `pipeline`, read as `agent`."""

from __future__ import annotations

from collections.abc import Iterator, Sequence
from datetime import date, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from typing import Any

import dlt
import pytest
from clickhouse_connect.driver.client import Client

from omw.checks.decision import decision_checks
from omw.checks.results import Status
from omw.checks.runner import existing_objects
from omw.pacing import MetaPacer
from omw.pipelines.meta_ads import backfill_decision, run
from tests.integration.test_meta_ads_load import DATASET, _destination, _drop_everything
from tests.unit.meta_ads.decision_world import ACCOUNT_ID, D1, D2, D3, EVENT, WORLD, AdDay, DecisionAccount

pytestmark = pytest.mark.integration

TODAY = date(2026, 10, 4)
DAYS = f"marts.{DATASET}_decision_days"
ADS = f"marts.{DATASET}_decision_ads"
CAMPAIGNS = f"marts.{DATASET}_decision_campaigns"
RAW_ADS = f"raw.{DATASET}___decision_ads"


@pytest.fixture
def pipeline(admin_client: Client, tmp_path: Path) -> Iterator[dlt.Pipeline]:
    _drop_everything(admin_client)
    yield dlt.pipeline(
        pipeline_name="meta_decision_it",
        destination=_destination(),
        dataset_name=DATASET,
        pipelines_dir=str(tmp_path),
    )
    _drop_everything(admin_client)


def _fill(
    pipeline: dlt.Pipeline, rows: Sequence[AdDay] = WORLD, since: date = D1, event: str = EVENT, **fields: Any
) -> tuple[int, DecisionAccount]:
    pacer = MetaPacer(sleep=lambda _: None)
    account = DecisionAccount(rows, pacer=pacer, **fields)
    loaded, _ = backfill_decision(
        pipeline, {ACCOUNT_ID: event}, since, TODAY, pacer=pacer, accounts={ACCOUNT_ID: account}
    )
    return loaded, account


def _rows(client: Client, sql: str) -> list[tuple[Any, ...]]:
    return [tuple(row) for row in client.query(sql).result_rows]


def _state(client: Client) -> dict[date, tuple[int, str]]:
    return {d: (whole, why) for d, whole, why in _rows(client, f"SELECT date, whole, reason FROM {DAYS}")}


def test_every_planted_number_comes_back(pipeline: dlt.Pipeline, agent_client: Client) -> None:
    assert _fill(pipeline)[0] == 3
    assert _state(agent_client) == {D1: (1, ""), D2: (1, ""), D3: (1, "")}
    got = _rows(agent_client, f"SELECT ad_id, date, spend, impressions, link_clicks, conversions FROM {ADS}")
    want = [
        (r.ad, r.day, Decimal(str(r.spend)), r.impressions, r.inline_link_clicks, r.clicked + r.viewed)
        for r in WORLD
    ]
    assert sorted(got) == sorted(want)
    totals = _rows(
        agent_client, f"SELECT date, spend, conversions, event, account_created FROM {DAYS} ORDER BY date"
    )
    made = date(2026, 9, 28)
    assert totals == [
        (D1, Decimal("185.5"), 3, EVENT, made),
        (D2, Decimal("200"), 1, EVENT, made),
        (D3, Decimal("0"), 0, EVENT, made),
    ]
    by_campaign = f"SELECT campaign_id, sum(spend) FROM {CAMPAIGNS} GROUP BY ALL ORDER BY ALL"
    assert _rows(agent_client, by_campaign) == [("c1", Decimal("375.5")), ("c2", Decimal("10"))]


def test_an_ad_with_the_only_conversion_missing_makes_the_day_unknown(
    pipeline: dlt.Pipeline, agent_client: Client
) -> None:
    """The campaign and the account still agree; only the ad grain tells."""
    _fill(pipeline, lose=("a1",))
    state = _state(agent_client)
    assert state[D1] == state[D2] == (0, "the ads of a campaign do not add up to it")
    assert state[D3] == (1, "")
    assert _rows(agent_client, f"SELECT count() FROM {ADS}") == [(0,)]


def test_a_conversion_lost_alone_is_enough(pipeline: dlt.Pipeline, agent_client: Client) -> None:
    whole = {"actions": [{"action_type": "link_click", "value": "60"}]}
    _fill(pipeline, patch={("ad", D1.isoformat()): whole})
    assert _state(agent_client)[D1] == (0, "the ads of a campaign do not add up to it")


def test_campaigns_that_miss_part_of_the_account_make_the_day_unknown(
    pipeline: dlt.Pipeline, agent_client: Client
) -> None:
    _fill(pipeline, patch={("account", D2.isoformat()): {"spend": "250.00"}})
    assert _state(agent_client)[D2] == (0, "the campaigns do not add up to the account")


def test_rounding_and_late_impressions_are_not_a_difference(
    pipeline: dlt.Pipeline, agent_client: Client
) -> None:
    _fill(pipeline, patch={("account", D2.isoformat()): {"spend": "201.90", "impressions": "9080"}})
    assert _state(agent_client)[D2] == (1, "")


def test_a_row_lost_after_the_load_shows_at_the_next_read(
    pipeline: dlt.Pipeline, admin_client: Client, agent_client: Client
) -> None:
    """A load in progress looks the same: the day's record is there and its rows are not, or not all."""
    _fill(pipeline)
    admin_client.command(f"DELETE FROM {RAW_ADS} WHERE ad_id = 'a2'")
    assert _state(agent_client)[D1] == (0, "stored rows are not the ones that were pulled")
    admin_client.command(
        f"INSERT INTO {RAW_ADS} SELECT * FROM {RAW_ADS} WHERE ad_id = 'a1' AND date = '{D2}'"
    )
    assert _state(agent_client)[D2] == (0, "stored rows are not the ones that were pulled")


def test_a_backfill_pulls_only_what_is_not_whole(pipeline: dlt.Pipeline, agent_client: Client) -> None:
    _fill(pipeline, lose=("a2",))
    loaded, account = _fill(pipeline)
    assert loaded == 1 and {day for _, day in account.calls} == {D1.isoformat()}
    assert _state(agent_client)[D1] == (1, "")
    assert _fill(pipeline)[0] == 0


def test_another_event_is_pulled_again_from_the_start(pipeline: dlt.Pipeline, agent_client: Client) -> None:
    _fill(pipeline)
    assert _fill(pipeline, event="lead")[0] == 3
    assert _rows(agent_client, f"SELECT DISTINCT event, conversions FROM {DAYS}") == [("lead", 0)]


def test_a_stop_keeps_the_days_before_it_and_the_next_run_goes_on(
    pipeline: dlt.Pipeline, agent_client: Client
) -> None:
    assert _fill(pipeline, stop_on=(D2, "campaign"))[0] == 1
    assert set(_state(agent_client)) == {D1}
    assert _fill(pipeline)[0] == 2 and len(_state(agent_client)) == 3


def test_an_account_that_never_delivered_is_whole_and_zero(
    pipeline: dlt.Pipeline, agent_client: Client
) -> None:
    _fill(pipeline, rows=())
    assert _rows(agent_client, f"SELECT count(), sum(whole), sum(spend) FROM {DAYS}") == [(3, 3, Decimal(0))]


def test_the_daily_run_restates_a_day_in_place(pipeline: dlt.Pipeline, agent_client: Client) -> None:
    def daily(rows: Sequence[AdDay]) -> None:
        pacer = MetaPacer(sleep=lambda _: None)
        account = DecisionAccount(rows, pacer=pacer)
        run(
            pipeline,
            "daily",
            [ACCOUNT_ID],
            today=TODAY,
            pacer=pacer,
            accounts={ACCOUNT_ID: account},
            entities=(),
            events={ACCOUNT_ID: EVENT},
        )

    daily(WORLD)
    before = _rows(agent_client, f"SELECT pull_id FROM {DAYS} ORDER BY ALL")
    daily(WORLD[1:])  # Meta took the first ad's day back
    assert _rows(agent_client, f"SELECT pull_id FROM {DAYS} ORDER BY ALL") != before
    assert set(_state(agent_client).values()) == {(1, "")} and len(_state(agent_client)) == 7
    assert _rows(agent_client, f"SELECT sum(spend) FROM {ADS} WHERE date = '{D1}'") == [(Decimal("85.5"),)]


def test_the_check_names_the_days_that_are_not_whole(
    pipeline: dlt.Pipeline, admin_client: Client, agent_client: Client
) -> None:
    _fill(pipeline)
    (good,) = decision_checks(agent_client, TODAY, existing_objects(admin_client))
    assert good.status is Status.PASS and good.expected == 3
    (late,) = decision_checks(agent_client, TODAY + timedelta(days=2), existing_objects(admin_client))
    assert late.status is Status.FAIL and "2 day(s)" in late.detail and "never pulled" in late.detail
    admin_client.command(f"DELETE FROM {RAW_ADS} WHERE ad_id = 'a2'")
    (bad,) = decision_checks(agent_client, TODAY, existing_objects(admin_client))
    assert bad.status is Status.FAIL and str(D1) in bad.detail and "stored rows" in bad.detail
    assert decision_checks(agent_client, TODAY, set()) == []


def test_the_check_warns_of_an_event_nobody_has_seen(
    pipeline: dlt.Pipeline, admin_client: Client, agent_client: Client
) -> None:
    _fill(pipeline, event="offsite_conversion.custom.typo")
    (warned,) = decision_checks(agent_client, TODAY, existing_objects(admin_client))
    assert warned.status is Status.WARN and "typo" in warned.detail and "163 link clicks" in warned.detail


def test_the_views_are_commented_and_raw_stays_hidden(pipeline: dlt.Pipeline, agent_client: Client) -> None:
    _fill(pipeline)
    names = [v.removeprefix("marts.") for v in (DAYS, ADS, CAMPAIGNS)]
    listed = ", ".join(f"'{n}'" for n in names)
    bare = f"SELECT table, name FROM system.columns WHERE table IN ({listed}) AND comment = ''"
    assert _rows(agent_client, bare) == []
    pulled = _rows(agent_client, f"SELECT max(pulled_at) FROM {DAYS}")[0][0]
    assert isinstance(pulled, datetime)
    with pytest.raises(Exception, match="(?i)not enough privileges|access_denied|unknown"):
        agent_client.query(f"SELECT 1 FROM {RAW_ADS}")


def test_days_counted_for_an_earlier_event_fail_the_check(
    pipeline: dlt.Pipeline, admin_client: Client, agent_client: Client
) -> None:
    _fill(pipeline, event="lead")
    pacer = MetaPacer(sleep=lambda _: None)
    account = DecisionAccount(WORLD, pacer=pacer)
    accounts = {ACCOUNT_ID: account}
    backfill_decision(pipeline, {ACCOUNT_ID: EVENT}, D3, TODAY, pacer=pacer, accounts=accounts)
    (mixed,) = decision_checks(agent_client, TODAY, existing_objects(admin_client))
    assert mixed.status is Status.FAIL and "2 day(s)" in mixed.detail and "counted for lead" in mixed.detail


def test_an_unreadable_day_is_unknown_and_says_why(pipeline: dlt.Pipeline, agent_client: Client) -> None:
    """Its record has no rows and totals of zero, so everything else about it agrees."""
    half = {"actions": [{"action_type": EVENT, "value": "1.5", "7d_click": "1.5"}]}
    _fill(pipeline, patch={("ad", D1.isoformat()): half})
    whole, why = _state(agent_client)[D1]
    assert whole == 0 and "not a whole number" in why


def test_an_ad_listed_twice_makes_the_day_unknown_however_small(
    pipeline: dlt.Pipeline, agent_client: Client
) -> None:
    """The sums cannot tell: a second row of forty cents is inside the rounding."""
    small = AdDay(D2, "c1", "s1", "a5", 0.4, 1, 0)
    _fill(pipeline, rows=(*WORLD, small), twice=("a5",))
    assert _state(agent_client)[D2] == (0, "one campaign or ad has two rows")
