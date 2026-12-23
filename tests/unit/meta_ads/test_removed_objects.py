"""Archived and deleted Meta objects. Meta leaves them out of every list and, asked without a status, out of
the account's insights at campaign and ad level: their spend must stay, and the lists must drop them."""

from __future__ import annotations

from collections.abc import Iterator, Sequence
from datetime import date
from typing import Any

import pytest
from facebook_business.adobjects.ad import Ad
from facebook_business.adobjects.campaign import Campaign

from omw.metrics.campaign_keys import CAMPAIGN_TABLES, loaded_campaigns
from omw.metrics.ddl import read_views
from omw.pacing import Decision, MetaPacer, StopReason
from omw.pipelines.marts import SQL_DIR
from omw.sources.meta_ads import meta_ads
from omw.sources.meta_ads.settings import AD_STATUSES, CAMPAIGN_STATUSES
from omw.sources.meta_ads.source import insights_params
from omw.sources.slices import is_cleared
from tests.unit.meta_ads.conftest import FakeAccount

A, B = "100000000000001", "100000000000002"


def _sdk_statuses(kind: Any) -> set[str]:
    return {value for name, value in vars(kind.EffectiveStatus).items() if not name.startswith("_")}


def test_the_insights_name_every_status_the_sdk_knows() -> None:
    """A status Meta adds later would drop its objects' spend unseen: an SDK upgrade must fail here first."""
    assert set(CAMPAIGN_STATUSES) == _sdk_statuses(Campaign)
    assert set(AD_STATUSES) == _sdk_statuses(Ad)


@pytest.mark.parametrize("breakdown", [None, "countries"])
def test_campaign_insights_ask_for_archived_and_deleted_campaigns(breakdown: str | None) -> None:
    (status,) = insights_params("campaign", date(2026, 10, 1), 100, breakdown)["filtering"]
    assert {"ARCHIVED", "DELETED", "PAUSED", "ACTIVE"} <= set(status["value"])


def test_ad_insights_ask_for_the_removed_ads_of_a_live_ad_set() -> None:
    live, status = insights_params("ad", date(2026, 10, 1), 100)["filtering"]
    assert live["value"] == ["ACTIVE"] and {"ARCHIVED", "DELETED"} <= set(status["value"])


class ListingAccount(FakeAccount):
    """An account whose ads are given; ``stop_after`` makes the pacer stop once that many were read."""

    def __init__(self, account_id: str, ads: Sequence[str], pacer: MetaPacer, stop_after: int = -1) -> None:
        super().__init__(account_id, pacer=pacer)
        self.ads, self.stop_after = ads, stop_after

    def get_ads(self, fields: Sequence[str], params: dict[str, Any]) -> Iterator[dict[str, Any]]:
        for read, ad_id in enumerate(self.ads):
            if read == self.stop_after:
                assert self.pacer is not None
                self.pacer.apply(Decision(96.0, "x", 0.0, StopReason.UTILISATION, "simulated"))
            yield {"id": ad_id, "account_id": self.account_id, "name": ad_id, "status": "ACTIVE"}


def _ads(pacer: MetaPacer, *accounts: ListingAccount) -> Any:
    source = meta_ads(
        account_ids=[a.account_id for a in accounts],
        accounts={a.account_id: a for a in accounts},
        pacer=pacer,
        today=date(2026, 10, 3),
        entities=["ads"],
        page_size=2,
    )
    return source.resources["ads"]


def test_a_list_replaces_the_whole_account(pacer: MetaPacer) -> None:
    resource = _ads(pacer, ListingAccount(A, ["1", "2", "3"], pacer))
    schema = dict(resource.compute_table_schema())
    assert schema["write_disposition"] == "merge" and schema["x-merge-strategy"] == "delete-insert"
    columns = schema["columns"]
    assert columns["account_id"]["merge_key"] and columns["id"]["primary_key"]
    assert [row["id"] for row in resource] == ["1", "2", "3"]


def test_an_account_that_lists_nothing_is_cleared_and_the_others_keep_theirs(pacer: MetaPacer) -> None:
    rows = list(_ads(pacer, ListingAccount(A, [], pacer), ListingAccount(B, ["9"], pacer)))
    cleared, kept = rows
    assert is_cleared(cleared) and cleared["account_id"] == A
    assert not is_cleared(kept) and (kept["account_id"], kept["id"]) == (B, "9")


def test_a_list_cut_short_by_the_pacer_replaces_nothing(pacer: MetaPacer) -> None:
    """Two full pages of ``B`` were read before the stop: loading them would drop its other ads."""
    accounts = ListingAccount(A, ["1"], pacer), ListingAccount(B, ["5", "6", "7", "8", "9"], pacer, 4)
    rows = list(_ads(pacer, *accounts))
    assert pacer.stopped is not None
    assert [(row["account_id"], row["id"]) for row in rows] == [(A, "1")]


def test_the_ad_list_shows_status_and_creation_and_joins_its_parents() -> None:
    view = read_views(SQL_DIR)["marts.meta_ads_ad_list"]
    assert {"ad_id", "adset_name", "campaign_name", "effective_status", "created_date"} <= set(view.columns)
    assert not view.aggregates and "date" not in view.columns


class _Warehouse:
    """Answers the entity table with one campaign and the insights history with three."""

    def query(self, sql: str) -> Any:
        listed = [("1", "Live now")]
        past = [("1", "Old name"), ("2", "Archived early"), ("3", "Archived later")]
        rows = past if "insights_campaigns" in sql else listed
        return type("Result", (), {"result_rows": rows})()


def test_an_archived_campaign_gets_a_key_from_its_spend_and_never_loses_a_stored_one() -> None:
    meta = next(t for t in CAMPAIGN_TABLES if t.source == "meta_ads")
    stored = {("meta_ads", "3"): ("renamed_key", "Renamed", "derived")}
    client: Any = _Warehouse()
    found = loaded_campaigns(client, meta, {meta.table, meta.history}, stored)
    assert found == [("1", "Live now"), ("2", "Archived early")]
    assert loaded_campaigns(client, meta, {meta.table}, stored) == [("1", "Live now")]
