"""Window slices (``omw.sources.slices``): what the clearing rows are, the SQL dlt runs for them on
ClickHouse, and the sync log that refuses a run in which a slice loaded nothing."""

from __future__ import annotations

from collections.abc import Iterator
from datetime import date
from decimal import Decimal
from pathlib import Path
from typing import Any

import dlt
import pytest
from dlt.common.schema import Schema
from dlt.destinations import clickhouse
from dlt.destinations.impl.clickhouse.clickhouse import ClickHouseMergeJob
from dlt.extract import DltResource

from omw.pacing import MetaPacer
from omw.pipelines.destination import SYNC_DELETE, InsertFirstClickHouseClient, InsertFirstMergeJob
from omw.pipelines.destination import clickhouse as omw_clickhouse
from omw.pipelines.sync_log import SYNC_LOG, normalized_counts, run_then_log
from omw.sources.columns import column
from omw.sources.ga4 import ga4
from omw.sources.google_ads import google_ads
from omw.sources.linkedin_ads import LinkedInAuth, linkedin_ads
from omw.sources.meta_ads import meta_ads
from omw.sources.search_console import search_console
from omw.sources.slices import CLEARED, Fetched, clearing_row, is_cleared, replace_slices, sliced_columns
from omw.sources.windows import Window
from tests.unit.meta_ads.conftest import ACCOUNT, FakeAccount, FakeJob

DLT_COLUMNS: dict[str, Any] = {
    "_dlt_load_id": {"name": "_dlt_load_id", "data_type": "text", "nullable": False},
    "_dlt_id": {"name": "_dlt_id", "data_type": "text", "nullable": False, "unique": True, "row_key": True},
}

WINDOW = Window(date(2026, 10, 1), date(2026, 10, 3))
KEY = ("account_id", "date")
COLUMNS = sliced_columns(
    {
        "account_id": column("text"),
        "date": column("date"),
        "spend": column("decimal"),
        "clicks": column("bigint"),
    }
)


def _row(account: str, day: int, spend: str = "1.00") -> dict[str, Any]:
    return {"account_id": account, "date": date(2026, 10, day), "spend": Decimal(spend), "clicks": 1}


def _items(fetched: list[Fetched], key: tuple[str, ...] = KEY) -> list[dict[str, Any]]:
    return [item for page in replace_slices(fetched, key, COLUMNS) for item in page]


# --- the helper -------------------------------------------------------------------------------------------


def test_rows_pass_through_and_each_empty_asked_day_gets_one_clearing_row() -> None:
    items = _items([Fetched({"account_id": "1"}, WINDOW, [_row("1", 1), _row("1", 3)])])
    assert [r for r in items if not is_cleared(r)] == [_row("1", 1), _row("1", 3)]
    (cleared,) = [r for r in items if is_cleared(r)]
    assert cleared == {
        "account_id": "1",
        "date": date(2026, 10, 2),
        "spend": Decimal(0),
        "clicks": 0,
        CLEARED: True,
    }


def test_a_slice_that_loaded_nothing_is_never_cleared() -> None:
    """An account with no row in its whole window is a failed pull: the sync log refuses the run, and the
    rows of the last good pull stay."""
    items = _items(
        [Fetched({"account_id": "1"}, WINDOW, [_row("1", 2)]), Fetched({"account_id": "2"}, WINDOW, [])]
    )
    assert sorted((r["account_id"], r["date"].day) for r in items if is_cleared(r)) == [("1", 1), ("1", 3)]


def test_only_the_days_actually_fetched_are_cleared() -> None:
    """A pull that stopped after day 2 (the Meta pacer) never asked for day 3: its rows stay."""
    fetched = [
        Fetched({"account_id": "1"}, [date(2026, 10, 1)], [_row("1", 1)]),
        Fetched({"account_id": "1"}, [date(2026, 10, 2)], []),
    ]
    assert [r["date"].day for r in _items(fetched) if is_cleared(r)] == [2]


def test_a_finer_slice_is_cleared_per_value_the_rows_name() -> None:
    """Meta's ad level replaces (account, day, ad set): an ad set seen in the window has its empty days
    cleared; an ad set not seen at all (paused since) keeps every row."""
    rows = [{**_row("1", 1), "adset_id": "a"}, {**_row("1", 2), "adset_id": "b"}]
    items = _items([Fetched({"account_id": "1"}, WINDOW, rows)], key=("account_id", "date", "adset_id"))
    cleared = sorted((r["adset_id"], r["date"].day) for r in items if is_cleared(r))
    assert cleared == [("a", 2), ("a", 3), ("b", 1), ("b", 3)]


def test_a_streamed_fetch_is_yielded_in_pages() -> None:
    rows = (_row("1", 1 + n % 3) for n in range(12_001))
    pages = list(replace_slices([Fetched({"account_id": "1"}, WINDOW, rows)], KEY, COLUMNS))
    assert [len(page) for page in pages] == [5000, 5000, 2001]
    assert not any(is_cleared(r) for page in pages for r in page)


def test_a_fetch_must_fix_merge_key_columns_only() -> None:
    with pytest.raises(ValueError, match="merge key"):
        list(replace_slices([Fetched({"campaign_id": "1"}, WINDOW, [])], KEY, COLUMNS))


def test_a_clearing_row_skips_nullable_columns() -> None:
    columns = {**COLUMNS, "stop_time": {"data_type": "timestamp", "nullable": True}}
    assert "stop_time" not in clearing_row(columns, {"account_id": "1", "date": date(2026, 10, 1)})


def test_meta_clears_the_empty_days_it_fetched_and_not_those_after_a_pacer_stop() -> None:
    class EmptySecondDay(FakeAccount):
        def get_insights(self, params: dict[str, Any], is_async: bool = False) -> FakeJob:
            job = super().get_insights(params, is_async)
            return FakeJob([]) if params["time_range"]["since"] == "2026-10-02" else job

    pacer = MetaPacer(sleep=lambda _: None)
    account = EmptySecondDay(pacer=pacer, stop_on=date(2026, 10, 3))
    source = meta_ads(
        account_ids=[ACCOUNT], accounts={ACCOUNT: account}, pacer=pacer, window=WINDOW, entities=[]
    )
    items = list(source.resources["insights_campaigns"])
    assert {r["date"].day for r in items if not is_cleared(r)} == {1}
    assert [r["date"].day for r in items if is_cleared(r)] == [2]


# --- the SQL dlt runs on ClickHouse -----------------------------------------------------------------------


def _sliced_resources() -> Iterator[DltResource]:
    meta = meta_ads(
        account_ids=["1"],
        accounts={"1": {"currency": "USD"}},
        levels=["campaign", "ad"],
        breakdowns=["countries"],
        entities=[],
        window=WINDOW,
    )
    yield from (meta.resources[name] for name in ("insights_campaigns", "insights_ads", "insights_countries"))
    auth = LinkedInAuth("202601", token_provider=lambda: "test-token")
    linkedin = linkedin_ads(account_ids=["1"], auth=auth, window=WINDOW)
    yield from (linkedin.resources[name] for name in ("ad_analytics", "ad_analytics_creatives"))
    console = search_console(site_urls=["https://example.test/"], client=object(), window=WINDOW)  # type: ignore[arg-type]
    yield from (resource for name, resource in console.resources.items() if name != SYNC_LOG)
    analytics = ga4(property_ids=["1"], client=object(), window=WINDOW)  # type: ignore[arg-type]
    yield from (resource for name, resource in analytics.resources.items() if name != SYNC_LOG)
    ads = google_ads(customer_ids=["1"], client=object(), window=WINDOW, entities=False)  # type: ignore[arg-type]
    yield from (resource for name, resource in ads.resources.items() if name != SYNC_LOG)


def _merge_sql(resource: DltResource, *, omw: bool = False) -> list[str]:
    """The merge SQL for ``resource``: dlt's stock ClickHouse merge job (a record of dlt's behaviour), or with
    ``omw`` the job the production destination runs, on the table as normalize leaves it (with dlt's load id
    and row key)."""
    factory = omw_clickhouse if omw else clickhouse
    destination = factory(credentials="clickhouse://user:secret@localhost:9000/warehouse")
    schema = Schema("sliced")
    table_schema: dict[str, Any] = dict(resource.compute_table_schema())
    if omw:
        table_schema["columns"] = {**table_schema["columns"], **DLT_COLUMNS}
    schema.update_table(table_schema)  # type: ignore[arg-type]
    client = destination.client(schema, destination.spec()._bind_dataset_name(dataset_name="raw"))
    table = client.prepare_load_table(resource.name)
    if omw:
        assert isinstance(client, InsertFirstClickHouseClient)
        return InsertFirstMergeJob.gen_merge_sql([table], client.sql_client)
    return list(ClickHouseMergeJob.gen_merge_sql([table], client.sql_client))


@pytest.mark.parametrize("resource", list(_sliced_resources()), ids=lambda r: r.name)
def test_the_merge_deletes_by_key_once_and_never_inserts_a_clearing_row(resource: DltResource) -> None:
    """One lightweight DELETE keyed on the merge key (the clearing rows' keys among them), then one INSERT
    from staging that skips them: no ALTER TABLE mutation, nothing stored for an empty day."""
    hints: dict[str, Any] = dict(resource.compute_table_schema())
    key = [name for name, hint in hints["columns"].items() if hint.get("merge_key")]
    assert hints["columns"][CLEARED] == {
        "name": CLEARED,
        "data_type": "bool",
        "nullable": False,
        "hard_delete": True,
    }
    delete, insert = _merge_sql(resource)
    columns = ", ".join(f"`{name}`" for name in key)
    assert delete.startswith("DELETE FROM ") and f"WHERE ({columns}) IN (SELECT {columns} FROM " in delete
    assert insert.startswith("INSERT INTO ")
    assert insert.endswith(f"WHERE (`{CLEARED}` IS NULL OR `{CLEARED}` = False)")
    assert not any("ALTER" in statement for statement in (delete, insert))


@pytest.mark.parametrize("resource", list(_sliced_resources()), ids=lambda r: r.name)
def test_the_production_merge_deletes_by_key_and_never_inserts_a_clearing_row(resource: DltResource) -> None:
    """The same check against the omw destination every pipeline loads through (insert first, then a
    synchronous lightweight DELETE of the older loads' rows of the keys in staging)."""
    key = [name for name, hint in resource.compute_table_schema()["columns"].items() if hint.get("merge_key")]
    clear, insert, delete = _merge_sql(resource, omw=True)
    columns = ", ".join(f"`{name}`" for name in key)
    assert clear.startswith("DELETE FROM ") and clear.endswith(SYNC_DELETE)
    assert insert.startswith("INSERT INTO ")
    assert f"WHERE (`{CLEARED}` IS NULL OR `{CLEARED}` = False)" in insert
    assert delete.startswith("DELETE FROM ") and f"WHERE (({columns}) IN (SELECT {columns} FROM " in delete
    assert delete.endswith(SYNC_DELETE)
    assert not any("ALTER" in statement for statement in (clear, insert, delete))


# --- the sync log -----------------------------------------------------------------------------------------


def _pipeline(tmp_path: Path) -> dlt.Pipeline:
    return dlt.pipeline(
        pipeline_name="slices_unit",
        destination=dlt.destinations.dummy(completed_prob=1.0),
        dataset_name="slices",
        pipelines_dir=str(tmp_path),
    )


def _source(rows: dict[str, list[dict[str, Any]]]) -> Any:
    """Two accounts' window of one report, its clearing rows, and a sync log row per account."""

    @dlt.source(name="slices")
    def slices() -> Any:
        fetched = [
            Fetched({"account_id": account}, WINDOW, account_rows) for account, account_rows in rows.items()
        ]
        yield dlt.resource(
            lambda: replace_slices(fetched, KEY, COLUMNS),
            name="core",
            write_disposition={"disposition": "merge", "strategy": "delete-insert"},
            merge_key=list(KEY),
            columns=COLUMNS,
        )
        yield dlt.resource([{"account_id": account} for account in rows], name=SYNC_LOG)

    return slices()


def test_counts_leave_the_clearing_rows_out(tmp_path: Path) -> None:
    pipeline = _pipeline(tmp_path)
    result = run_then_log(
        pipeline, _source({"1": [_row("1", 1)], "2": [_row("2", 3)]}), "core", per="account_id"
    )
    assert normalized_counts(pipeline)["core"] == 6  # 2 rows and 4 clearing rows went to staging
    assert result.counts["core"] == 2 and result.counts[SYNC_LOG] == 2
    assert result.logged and result.empty == []


def test_one_account_without_rows_is_no_sync(tmp_path: Path) -> None:
    pipeline = _pipeline(tmp_path)
    result = run_then_log(pipeline, _source({"1": [_row("1", 1)], "2": []}), "core", per="account_id")
    assert result.empty == ["2"] and not result.logged
    assert result.counts["core"] == 1 and SYNC_LOG not in result.counts


def test_no_rows_at_all_names_every_account(tmp_path: Path) -> None:
    result = run_then_log(_pipeline(tmp_path), _source({"1": [], "2": []}), "core", per="account_id")
    assert result.empty == ["1", "2"] and not result.logged and "core" not in result.counts


def _with_campaigns(rows: dict[str, list[dict[str, Any]]], campaigns: list[dict[str, Any]]) -> Any:
    source = _source(rows)
    source.resources.add(dlt.resource([campaigns], name="campaigns"))
    return source


def _live(campaign: Any) -> bool:
    return bool(campaign["status"] == "ACTIVE")


def test_only_an_account_with_a_live_campaign_must_load_rows(tmp_path: Path) -> None:
    """Account 2 runs paused campaigns only: its empty window is no failure. Account 3 runs a live one."""
    campaigns = [
        {"account_id": "1", "status": "ACTIVE"},
        {"account_id": "2", "status": "PAUSED"},
        {"account_id": "3", "status": "PAUSED"},
        {"account_id": "3", "status": "ACTIVE"},
    ]
    rows: dict[str, list[dict[str, Any]]] = {"1": [_row("1", 1)], "2": []}
    idle = run_then_log(
        _pipeline(tmp_path),
        _with_campaigns(rows, campaigns),
        "core",
        per="account_id",
        live={"campaigns": _live},
    )
    assert idle.empty == [] and idle.logged and idle.counts[SYNC_LOG] == 2
    rows["3"] = []
    failed = run_then_log(
        _pipeline(tmp_path),
        _with_campaigns(rows, campaigns),
        "core",
        per="account_id",
        live={"campaigns": _live},
    )
    assert failed.empty == ["3"] and not failed.logged


def test_a_run_without_the_live_resource_requires_every_account(tmp_path: Path) -> None:
    result = run_then_log(
        _pipeline(tmp_path),
        _source({"1": [_row("1", 1)], "2": []}),
        "core",
        per="account_id",
        live={"campaigns": _live},
    )
    assert result.empty == ["2"] and not result.logged


@pytest.mark.parametrize("rows", [{"1": [_row("1", 1)], "2": []}, {"1": [], "2": []}])
def test_a_deselected_live_resource_requires_every_account(
    tmp_path: Path, rows: dict[str, list[dict[str, Any]]]
) -> None:
    """The campaigns are in the source but not selected: the run pulls none, so it cannot tell an idle
    account from a failed pull, and every account must load rows. A silent empty pull is never a sync."""
    campaigns = [{"account_id": "1", "status": "ACTIVE"}, {"account_id": "2", "status": "ACTIVE"}]
    source = _with_campaigns(rows, campaigns).with_resources("core", SYNC_LOG)
    result = run_then_log(_pipeline(tmp_path), source, "core", per="account_id", live={"campaigns": _live})
    assert result.empty == [account for account, account_rows in rows.items() if not account_rows]
    assert not result.logged and SYNC_LOG not in result.counts


def test_with_several_live_resources_an_account_must_be_live_in_each_one_pulled(tmp_path: Path) -> None:
    """Campaigns and ad sets: account 2 has a live campaign but only paused ad sets, so it may be empty;
    account 3 is live in both and must load rows. Without the ad sets selected, the campaigns alone decide."""
    campaigns = [{"account_id": a, "status": "ACTIVE"} for a in ("1", "2", "3")]
    ad_sets = [
        {"account_id": "1", "status": "ACTIVE"},
        {"account_id": "2", "status": "PAUSED"},
        {"account_id": "3", "status": "ACTIVE"},
    ]
    rows: dict[str, list[dict[str, Any]]] = {"1": [_row("1", 1)], "2": [], "3": []}

    def source() -> Any:
        with_both = _with_campaigns(rows, campaigns)
        with_both.resources.add(dlt.resource([ad_sets], name="ad_sets"))
        return with_both

    live = {"campaigns": _live, "ad_sets": _live}
    both = run_then_log(_pipeline(tmp_path), source(), "core", per="account_id", live=live)
    assert both.empty == ["3"] and not both.logged
    campaigns_only = source().with_resources("core", "campaigns", SYNC_LOG)
    alone = run_then_log(_pipeline(tmp_path), campaigns_only, "core", per="account_id", live=live)
    assert alone.empty == ["2", "3"] and not alone.logged


def test_live_needs_per(tmp_path: Path) -> None:
    with pytest.raises(ValueError, match="per"):
        run_then_log(_pipeline(tmp_path), _source({"1": []}), "core", live={"campaigns": _live})
