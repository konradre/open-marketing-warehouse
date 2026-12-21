"""The insert-first merge (``omw.pipelines.destination``, open item O1) on ClickHouse, statement by statement.

Each test puts the stored table in the state a failed attempt can leave behind (nothing done, an insert
that broke off part way, an insert done but the old rows not yet deleted, everything done) and runs the
whole merge as the ``pipeline`` user. Every state ends in the same answer: the load's rows once, the
older rows of its keys gone, every other row untouched, no clearing row stored.
"""

from __future__ import annotations

from collections.abc import Iterator
from datetime import date
from typing import Any

import pytest
from clickhouse_connect.driver.client import Client
from dlt.common.schema import Schema

from omw.pipelines.destination import InsertFirstMergeJob, clickhouse
from omw.sources.slices import CLEARED
from tests.integration.conftest import connect, setting

pytestmark = pytest.mark.integration

DATASET = "atomic_it"
OLD, NEW = "1700000000.1", "1700000001.1"
DDL = (
    "(account_id String, date Date, creative_id String, impressions Int64, "
    f"{CLEARED} Bool DEFAULT false, _dlt_load_id String, _dlt_id String) "
    "ENGINE = MergeTree ORDER BY (account_id, date)"
)
Row = tuple[str, date, str, int, bool, str, str]


def _day(day: int) -> date:
    return date(2026, 10, day)


def _job_sql(table: str, keys: dict[str, str]) -> tuple[list[str], str, str]:
    """The merge statements for ``table``, with ``keys`` (column -> ``merge_key``/``primary_key``)."""
    columns: dict[str, Any] = {
        "account_id": {"data_type": "text", "nullable": False},
        "date": {"data_type": "date", "nullable": False},
        "creative_id": {"data_type": "text", "nullable": False},
        "impressions": {"data_type": "bigint", "nullable": False},
        CLEARED: {"data_type": "bool", "nullable": False, "hard_delete": True},
        "_dlt_load_id": {"data_type": "text", "nullable": False},
        "_dlt_id": {"data_type": "text", "nullable": False, "unique": True, "row_key": True},
    }
    for name, hint in keys.items():
        columns[name][hint] = True
    schema = Schema("atomic")
    schema.update_table(
        {
            "name": table,
            "write_disposition": "merge",
            "x-merge-strategy": "delete-insert",  # type: ignore[typeddict-unknown-key]
            "columns": {name: {"name": name, **hint} for name, hint in columns.items()},
        }
    )
    destination = clickhouse(credentials="clickhouse://user:secret@localhost:9000/raw")
    client = destination.client(schema, destination.spec()._bind_dataset_name(dataset_name=DATASET))
    prepared = client.prepare_load_table(table)
    root, staging = client.sql_client.get_qualified_table_names(table)
    return InsertFirstMergeJob.gen_merge_sql([prepared], client.sql_client), root, staging


@pytest.fixture
def pipeline_client() -> Iterator[Client]:
    client = connect("pipeline", setting("OMW_PIPELINE_PASSWORD"))
    yield client
    client.close()


@pytest.fixture
def tables(admin_client: Client) -> Iterator[None]:
    def drop() -> None:
        for (name,) in admin_client.query(
            "SELECT name FROM system.tables WHERE database = 'raw' AND name LIKE {p:String}",
            parameters={"p": f"{DATASET}%"},
        ).result_rows:
            admin_client.command(f"DROP TABLE IF EXISTS raw.`{name}`")

    drop()
    yield
    drop()


def _create(admin_client: Client, root: str, staging: str, stored: list[Row], load: list[Row]) -> None:
    for name, rows in ((root, stored), (staging, load)):
        admin_client.command(f"CREATE TABLE {name} {DDL}")
        if rows:
            admin_client.insert(name.replace("`", ""), rows)


def _stored(client: Client, root: str) -> list[tuple[Any, ...]]:
    return [
        tuple(row)
        for row in client.query(
            f"SELECT account_id, date, creative_id, impressions, {CLEARED}, _dlt_load_id FROM {root} "
            "ORDER BY account_id, date, creative_id, _dlt_load_id"
        ).result_rows
    ]


def _merge(client: Client, sql: list[str]) -> None:
    for statement in sql:
        client.command(statement)


STORED: list[Row] = [
    ("a1", _day(1), "c1", 10, False, OLD, "o1"),
    ("a1", _day(1), "c2", 11, False, OLD, "o2"),
    ("a1", _day(2), "c1", 12, False, OLD, "o3"),  # the load clears this day
    ("a1", _day(3), "c1", 13, False, OLD, "o4"),  # not re-pulled: kept
    ("a2", _day(1), "c9", 14, False, OLD, "o5"),  # another account: kept
]
LOAD: list[Row] = [
    ("a1", _day(1), "c1", 20, False, NEW, "n1"),
    ("a1", _day(1), "c3", 21, False, NEW, "n2"),
    ("a1", _day(2), "", 0, True, NEW, "n3"),  # a clearing row
]
ANSWER = [
    ("a1", _day(1), "c1", 20, False, NEW),
    ("a1", _day(1), "c3", 21, False, NEW),
    ("a1", _day(3), "c1", 13, False, OLD),
    ("a2", _day(1), "c9", 14, False, OLD),
]
MERGE_KEY = {"account_id": "merge_key", "date": "merge_key"}


@pytest.mark.parametrize(
    "left_behind",
    [
        pytest.param([], id="nothing-done"),
        pytest.param([LOAD[0]], id="insert-broke-off"),
        pytest.param([LOAD[0], LOAD[0]], id="insert-broke-off-with-a-repeated-block"),
        pytest.param(LOAD[:2], id="insert-done-old-rows-not-deleted"),
    ],
)
def test_every_state_a_failed_attempt_leaves_ends_in_the_same_answer(
    admin_client: Client, pipeline_client: Client, tables: None, left_behind: list[Row]
) -> None:
    sql, root, staging = _job_sql("rows", MERGE_KEY)
    _create(admin_client, root, staging, STORED + left_behind, LOAD)
    _merge(pipeline_client, sql)
    assert _stored(pipeline_client, root) == ANSWER
    _merge(pipeline_client, sql)  # run once more, as dlt's retry of a pending package would
    assert _stored(pipeline_client, root) == ANSWER


def test_a_failed_insert_keeps_the_old_rows_and_the_retry_finishes_the_merge(
    admin_client: Client, pipeline_client: Client, tables: None
) -> None:
    sql, root, staging = _job_sql("rows", MERGE_KEY)
    _create(admin_client, root, staging, STORED, LOAD)
    admin_client.command(f"ALTER TABLE {root} ADD CONSTRAINT atomic_small CHECK impressions < 15")
    with pytest.raises(Exception):  # noqa: B017 - the constraint's DB exception
        _merge(pipeline_client, sql)
    assert _stored(pipeline_client, root) == [row[:6] for row in STORED]
    admin_client.command(f"ALTER TABLE {root} DROP CONSTRAINT atomic_small")
    _merge(pipeline_client, sql)
    assert _stored(pipeline_client, root) == ANSWER


def test_a_load_of_clearing_rows_only_deletes_and_inserts_nothing(
    admin_client: Client, pipeline_client: Client, tables: None
) -> None:
    sql, root, staging = _job_sql("rows", MERGE_KEY)
    _create(admin_client, root, staging, STORED, [LOAD[2]])
    _merge(pipeline_client, sql)
    assert _stored(pipeline_client, root) == [row[:6] for row in STORED if row[1] != _day(2)]


def test_a_primary_key_table_keeps_one_row_per_key_and_a_rerun_changes_nothing(
    admin_client: Client, pipeline_client: Client, tables: None
) -> None:
    sql, root, staging = _job_sql("entities", {"creative_id": "primary_key"})
    twice = ("a1", _day(1), "c1", 20, False, NEW, "n4")  # the same key twice in the load: one is kept
    _create(admin_client, root, staging, STORED, [LOAD[0], twice, LOAD[1]])
    _merge(pipeline_client, sql)
    expected = [
        ("a1", _day(1), "c1", 20, False, NEW),
        ("a1", _day(1), "c2", 11, False, OLD),
        ("a1", _day(1), "c3", 21, False, NEW),
        ("a2", _day(1), "c9", 14, False, OLD),
    ]
    assert _stored(pipeline_client, root) == expected
    _merge(pipeline_client, sql)
    assert _stored(pipeline_client, root) == expected
