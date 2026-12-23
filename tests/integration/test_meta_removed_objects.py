"""A Meta campaign and its ads archived between two syncs, on ClickHouse: the lists drop them, their spend and
their campaign key stay."""

from __future__ import annotations

from collections.abc import Iterator, Sequence
from pathlib import Path
from typing import Any

import dlt
import pytest
from clickhouse_connect.driver.client import Client

from omw.pacing import MetaPacer
from omw.pipelines.meta_ads import run
from tests.integration.test_meta_ads_load import DATASET, TODAY, _destination, _drop_everything
from tests.unit.meta_ads.conftest import ACCOUNT, FakeAccount, FakeJob, fixture_rows

pytestmark = pytest.mark.integration

OTHER = "100000000000002"


class Account(FakeAccount):
    """Behaves as Meta documents it: ``removed`` campaigns leave every list (with their ad sets and ads), and
    leave the insights unless the request names the ARCHIVED status."""

    def __init__(self, account_id: str, pacer: MetaPacer, removed: Sequence[str] = ()) -> None:
        super().__init__(account_id, pacer=pacer)
        self.removed = set(removed)

    def _id(self, value: str) -> str:
        """The fixtures' ids, kept apart per account: ids are unique across Meta."""
        return value if self.account_id == ACCOUNT else f"9{value}"

    def _own(self, row: dict[str, Any]) -> dict[str, Any]:
        ids = {
            key: self._id(str(row[key])) for key in ("id", "campaign_id", "adset_id", "ad_id") if key in row
        }
        return {**row, **ids, "account_id": self.account_id}

    def _entities(self, name: str, fields: Any, params: dict[str, Any]) -> Iterator[dict[str, Any]]:
        for row in map(self._own, super()._entities(name, fields, params)):
            if row.get("campaign_id", row["id"]) not in self.removed:
                yield row

    def get_insights(self, params: dict[str, Any], is_async: bool = False) -> FakeJob:
        job = super().get_insights(params, is_async)
        asked = {status for f in params.get("filtering", []) for status in f["value"]}
        rows = [self._own(row) for row in job.get_result()]
        return FakeJob([r for r in rows if r["campaign_id"] not in self.removed or "ARCHIVED" in asked])


def _sync(pipeline: dlt.Pipeline, *accounts: tuple[str, Sequence[str]]) -> None:
    pacer = MetaPacer(sleep=lambda _: None)
    fakes = {account_id: Account(account_id, pacer, removed) for account_id, removed in accounts}
    result = run(
        pipeline, "daily", list(fakes), levels=["campaign", "ad"], today=TODAY, pacer=pacer, accounts=fakes
    )
    assert result.ok


@pytest.fixture
def pipeline(admin_client: Client, tmp_path: Path) -> Iterator[dlt.Pipeline]:
    _drop_everything(admin_client)
    admin_client.command("DROP TABLE IF EXISTS marts.campaign_keys")
    yield dlt.pipeline(
        pipeline_name="meta_removed_it",
        destination=_destination(),
        dataset_name=DATASET,
        pipelines_dir=str(tmp_path),
    )
    _drop_everything(admin_client)
    admin_client.command("DROP TABLE IF EXISTS marts.campaign_keys")


def _rows(client: Client, sql: str) -> list[tuple[Any, ...]]:
    return [tuple(row) for row in client.query(sql).result_rows]


SPEND = f"SELECT account_id, campaign_id, sum(spend) FROM marts.{DATASET}_campaigns GROUP BY ALL ORDER BY ALL"
AD_SPEND = f"SELECT account_id, ad_id, sum(spend) FROM marts.{DATASET}_ads GROUP BY ALL ORDER BY ALL"
KEYS = "SELECT native_id, campaign_key FROM marts.campaign_keys FINAL WHERE source = 'meta_ads' ORDER BY ALL"


def _listed(client: Client, view: str, column: str) -> set[tuple[Any, ...]]:
    return set(_rows(client, f"SELECT account_id, {column} FROM marts.{DATASET}_{view}"))


def test_an_archived_campaign_leaves_the_lists_and_keeps_its_spend_and_key(
    pipeline: dlt.Pipeline, agent_client: Client
) -> None:
    gone = str(fixture_rows("insights_campaigns_2026-10-01")[0]["campaign_id"])
    _sync(pipeline, (ACCOUNT, ()), (OTHER, ()))
    spend, ad_spend, keys = (_rows(agent_client, sql) for sql in (SPEND, AD_SPEND, KEYS))
    ads = _listed(agent_client, "ad_list", "campaign_id")
    assert (ACCOUNT, gone) in ads and any(row[1] == gone and row[2] > 0 for row in spend)

    _sync(pipeline, (ACCOUNT, (gone,)), (OTHER, ()))
    assert _rows(agent_client, SPEND) == spend and _rows(agent_client, AD_SPEND) == ad_spend
    assert _rows(agent_client, KEYS) == keys
    for view in ("campaign_list", "ad_set_list", "ad_list"):
        assert (ACCOUNT, gone) not in _listed(agent_client, view, "campaign_id"), view
    assert _listed(agent_client, "ad_list", "campaign_id") == ads - {(ACCOUNT, gone)}


def test_a_campaign_archived_before_the_first_sync_still_has_a_key(
    pipeline: dlt.Pipeline, agent_client: Client
) -> None:
    row = fixture_rows("insights_campaigns_2026-10-01")[0]
    _sync(pipeline, (ACCOUNT, (str(row["campaign_id"]),)))
    assert str(row["campaign_id"]) in {native_id for native_id, _ in _rows(agent_client, KEYS)}


def test_an_account_emptied_of_campaigns_has_empty_lists_beside_a_full_one(
    pipeline: dlt.Pipeline, agent_client: Client
) -> None:
    every = [str(row["id"]) for row in fixture_rows("campaigns")]
    _sync(pipeline, (ACCOUNT, ()), (OTHER, ()))
    before = _listed(agent_client, "ad_list", "ad_id")
    _sync(pipeline, (ACCOUNT, every), (OTHER, ()))
    for view in ("campaign_list", "ad_set_list", "ad_list"):
        assert {account for account, _ in _listed(agent_client, view, "campaign_id")} == {OTHER}, view
    assert _listed(agent_client, "ad_list", "ad_id") == {row for row in before if row[0] == OTHER}
