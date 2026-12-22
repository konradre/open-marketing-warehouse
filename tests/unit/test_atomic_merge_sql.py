"""The SQL of the insert-first merge (``omw.pipelines.destination``, open item O1) for every sliced report
table, and where it keeps dlt's own merge. Run on ClickHouse in ``tests/integration/test_atomic_merge.py``."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest
from dlt.common.schema import Schema
from dlt.destinations.impl.clickhouse.clickhouse import ClickHouseClient, ClickHouseMergeJob
from dlt.extract import DltResource

from omw.pipelines import ga4, google_ads, linkedin_ads, meta_ads, search_console, stripe, twenty
from omw.pipelines.destination import (
    SYNC_DELETE,
    InsertFirstClickHouseClient,
    InsertFirstMergeJob,
    clickhouse,
)
from omw.sources.slices import CLEARED
from omw.sources.twenty import twenty as twenty_source
from omw.sources.twenty.source import OBJECTS
from tests.unit.test_slices import _sliced_resources

DLT_COLUMNS: dict[str, Any] = {
    "_dlt_load_id": {"name": "_dlt_load_id", "data_type": "text", "nullable": False},
    "_dlt_id": {"name": "_dlt_id", "data_type": "text", "nullable": False, "unique": True, "row_key": True},
}


def _client(tables: list[dict[str, Any]]) -> ClickHouseClient:
    destination = clickhouse(credentials="clickhouse://user:secret@localhost:9000/warehouse")
    schema = Schema("sliced")
    for table in tables:
        schema.update_table(table)  # type: ignore[arg-type]
    return destination.client(schema, destination.spec()._bind_dataset_name(dataset_name="raw"))


def _with_dlt_columns(resource: DltResource) -> dict[str, Any]:
    """The table as normalize leaves it: with dlt's load id and row key."""
    table: dict[str, Any] = dict(resource.compute_table_schema())
    table["columns"] = {**table["columns"], **DLT_COLUMNS}
    return table


@pytest.mark.parametrize("resource", list(_sliced_resources()), ids=lambda r: r.name)
def test_the_merge_inserts_first_then_deletes_only_older_loads_of_the_same_keys(
    resource: DltResource,
) -> None:
    table = _with_dlt_columns(resource)
    client = _client([table])
    prepared = client.prepare_load_table(resource.name)
    clear, insert, delete = InsertFirstMergeJob.gen_merge_sql([prepared], client.sql_client)
    key = ", ".join(f"`{name}`" for name, hint in table["columns"].items() if hint.get("merge_key"))
    root, staging = client.sql_client.get_qualified_table_names(resource.name)

    # 1. a broken-off insert of this same load is cleared; a complete one (each row once) is kept
    assert clear.startswith(f"DELETE FROM {root} WHERE `_dlt_load_id` IN (SELECT DISTINCT `_dlt_load_id`")
    assert "uniqExact(`_dlt_id`)" in clear and " != " in clear
    assert clear.endswith(f") {SYNC_DELETE}")  # step 2 counts what step 1 left: the delete must be done
    # 2. the load, without its clearing rows, unless it is stored already
    assert insert.startswith(f"INSERT INTO {root}(")
    assert f"FROM {staging} WHERE (`{CLEARED}` IS NULL OR `{CLEARED}` = False)" in insert
    this_load = f"(SELECT DISTINCT `_dlt_load_id` FROM {staging})"
    assert insert.endswith(f"WHERE (SELECT count() FROM {root} WHERE `_dlt_load_id` IN {this_load}) = 0")
    # 3. every older row of a key in the load (the clearing rows' keys among them); never this load's
    assert delete == (
        f"DELETE FROM {root} WHERE (({key}) IN (SELECT {key} FROM {staging}))"
        f" AND `_dlt_load_id` NOT IN (SELECT DISTINCT `_dlt_load_id` FROM {staging})"
        " SETTINGS lightweight_deletes_sync = 2"
    )
    assert not any("ALTER" in statement for statement in (clear, insert, delete))


def test_a_table_with_a_primary_and_a_merge_key_deletes_older_rows_of_either() -> None:
    columns: dict[str, Any] = {
        "id": {"name": "id", "data_type": "text", "nullable": False, "primary_key": True},
        "day": {"name": "day", "data_type": "date", "nullable": False, "merge_key": True},
        **DLT_COLUMNS,
    }
    client = _client([{"name": "both", "write_disposition": "merge", "columns": columns}])
    prepared = client.prepare_load_table("both")
    *_, delete = InsertFirstMergeJob.gen_merge_sql([prepared], client.sql_client)
    assert "((`id`) IN (SELECT `id` FROM " in delete and " OR (`day`) IN (SELECT `day` FROM " in delete
    assert delete.endswith(
        "AND `_dlt_load_id` NOT IN (SELECT DISTINCT `_dlt_load_id` FROM `warehouse`.`raw_staging___both`)"
        " SETTINGS lightweight_deletes_sync = 2"
    )


def _stock(tables: list[dict[str, Any]]) -> tuple[list[str], list[str]]:
    client = _client(tables)
    chain = [client.prepare_load_table(table["name"]) for table in tables]
    return (
        InsertFirstMergeJob.gen_merge_sql(chain, client.sql_client),
        list(ClickHouseMergeJob.gen_merge_sql(chain, client.sql_client)),
    )


def test_a_table_with_nested_tables_keeps_dlts_merge() -> None:
    root = {
        "name": "parent",
        "write_disposition": "merge",
        "columns": {"id": {"name": "id", "data_type": "text", "merge_key": True}, **DLT_COLUMNS},
    }
    child = {
        "name": "parent__items",
        "parent": "parent",
        "columns": {
            "value": {"name": "value", "data_type": "text"},
            "_dlt_root_id": {"name": "_dlt_root_id", "data_type": "text", "root_key": True},
            "_dlt_parent_id": {"name": "_dlt_parent_id", "data_type": "text", "parent_key": True},
            "_dlt_id": {"name": "_dlt_id", "data_type": "text", "row_key": True, "unique": True},
        },
    }
    ours, dlts = _stock([root, child])
    assert ours == dlts


def test_a_table_without_dlts_load_id_keeps_dlts_merge() -> None:
    table = {
        "name": "plain",
        "write_disposition": "merge",
        "columns": {"id": {"name": "id", "data_type": "text", "merge_key": True}},
    }
    ours, dlts = _stock([table])
    assert ours == dlts


def test_the_destination_keeps_dlts_name_and_every_pipeline_loads_through_it(tmp_path: Path) -> None:
    destination = clickhouse()
    assert destination.destination_name == "clickhouse"  # the same config section and campaign-keys check
    assert destination.client_class is InsertFirstClickHouseClient
    for module in (ga4, google_ads, linkedin_ads, meta_ads, search_console, stripe, twenty):
        pipeline = module.build_pipeline(str(tmp_path / module.__name__))
        assert pipeline.destination is not None
        assert pipeline.destination.client_class is InsertFirstClickHouseClient, module.__name__


@pytest.mark.parametrize("table", list(OBJECTS))
def test_a_primary_key_table_inserts_the_newest_version_of_each_record(table: str) -> None:
    """Twenty reads a record twice in one run when it changes mid-read: of the copies in staging, the insert
    keeps the one with the latest ``updated_at`` (``dedup_sort: desc``), and the completeness check of step
    1 counts the same de-duplicated rows."""
    source = twenty_source(base_url="https://crm.invalid", api_key="k")
    stored = dict(source.discover_schema().get_table(table))
    stored["columns"] = {**stored["columns"], **DLT_COLUMNS}
    client = _client([stored])
    clear, insert, delete = InsertFirstMergeJob.gen_merge_sql(
        [client.prepare_load_table(table)], client.sql_client
    )
    newest = "ROW_NUMBER() OVER (partition BY `id` ORDER BY `updated_at` DESC) AS _dlt_dedup_rn"
    for statement in (clear, insert):
        assert newest in statement
        assert "WHERE _dlt_dedup_rn = 1 AND (1 = 1)" in statement
    assert delete.startswith(
        f"DELETE FROM {client.sql_client.get_qualified_table_names(table)[0]} WHERE ((`id`)"
    )
