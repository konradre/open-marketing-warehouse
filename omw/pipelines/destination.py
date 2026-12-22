"""dlt's ClickHouse destination with a merge that never leaves a window empty (open item O1,
docs/design/atomic-merge.md).

dlt's ``delete-insert`` merge on ClickHouse runs ``DELETE ... WHERE key IN (staging)`` and then
``INSERT ... SELECT`` from staging, as separate statements: ClickHouse has no transactions. When the insert
fails (a memory or quota limit, a dropped connection, a constraint), the re-pulled window reads empty until
the load package is loaded again, and a terminal error abandons it.

``InsertFirstMergeJob`` turns the order round. Every statement is safe to run again, so a pending package
that dlt retries (or the next run loads first) finishes the same merge:

1. ``DELETE`` the rows of this load that an earlier, failed attempt left behind, unless they are exactly
   the rows the insert writes, each once (counted by ``_dlt_id``): an insert that broke off part way is
   cleared, a complete one is kept.
2. ``INSERT`` the load from staging, skipping ``hard_delete`` (clearing) rows, unless this load's rows are
   already all there.
3. ``DELETE`` the rows of every *older* load whose key (merge key or primary key) appears in staging, the
   clearing rows' keys among them.

A failure at step 2 leaves the older rows in place; a failure at step 3 leaves both copies until the retry
(read twice, never lost).

The order holds only if each ``DELETE`` has finished when the next statement runs: step 2 counts the rows
step 1 left. A lightweight ``DELETE`` waits for itself only under ``lightweight_deletes_sync`` > 0 (the
server default is 2, but a profile or a user can set 0), so both deletes carry ``SETTINGS
lightweight_deletes_sync = 2`` (``SYNC_DELETE``).

Tables with nested tables, a merge source filter or a destination scope keep dlt's own merge job.
"""

from __future__ import annotations

from collections.abc import Sequence
from typing import Any

from dlt.common.schema.typing import C_DLT_ID, C_DLT_LOAD_ID
from dlt.common.schema.utils import get_columns_names_with_prop, get_dedup_sort_tuple
from dlt.destinations import clickhouse as _dlt_clickhouse
from dlt.destinations.impl.clickhouse.clickhouse import ClickHouseClient, ClickHouseMergeJob
from dlt.destinations.sql_client import SqlClientBase

__all__ = ["SYNC_DELETE", "InsertFirstMergeJob", "InsertFirstClickHouseClient", "clickhouse"]

# A lightweight DELETE returns only once its rows are gone (on every replica): steps 2 and 3 read what the
# delete before them left. ClickHouse: "the same as mutations_sync, but controls only execution of
# lightweight deletes".
SYNC_DELETE = "SETTINGS lightweight_deletes_sync = 2"


class InsertFirstMergeJob(ClickHouseMergeJob):
    """``delete-insert`` as insert, then delete the older loads' rows of the same keys."""

    @classmethod
    def gen_merge_sql(cls, table_chain: Sequence[Any], sql_client: SqlClientBase[Any]) -> list[str]:
        root_table = table_chain[0]
        source_filter, destination_scope = cls.get_merge_conditions(root_table, sql_client)
        primary = get_columns_names_with_prop(root_table, "primary_key")
        merge = get_columns_names_with_prop(root_table, "merge_key")
        if (
            len(table_chain) != 1
            or source_filter
            or destination_scope is not None
            or not (primary or merge)
            or C_DLT_LOAD_ID not in root_table["columns"]
            or C_DLT_ID not in root_table["columns"]
        ):
            return list(super().gen_merge_sql(table_chain, sql_client))
        return insert_first_sql(cls, root_table, sql_client, primary, merge)


def insert_first_sql(
    job: type[ClickHouseMergeJob],
    root_table: Any,
    sql_client: SqlClientBase[Any],
    primary: Sequence[str],
    merge: Sequence[str],
) -> list[str]:
    """The three statements of ``InsertFirstMergeJob`` for one root table without nested tables."""
    escape = sql_client.escape_column_name
    escape_lit = sql_client.capabilities.escape_literal
    root, staging = sql_client.get_qualified_table_names(root_table["name"])
    load_id = escape(C_DLT_LOAD_ID)
    primary_keys = [escape(name) for name in primary]
    columns = [escape(name) for name in get_columns_names_with_prop(root_table, "name")]
    col_str = ", ".join(columns)

    hard_delete_col, not_deleted = job._get_hard_delete_col_and_cond(
        root_table, escape, escape_lit, invert=True
    )
    keep = not_deleted if hard_delete_col is not None and not_deleted else "1 = 1"
    if primary_keys:
        sort = get_dedup_sort_tuple(root_table)
        dedup_sort: Any = None if sort is None else (escape(sort[0]), sort[1])
        rows = job.gen_select_from_dedup_sql(
            staging,
            primary_keys,
            columns,
            dedup_sort,
            keep,
            skip_dedup=bool(root_table.get("x-stage-data-deduplicated", False)),
        )
    else:
        rows = f"SELECT {col_str} FROM {staging} WHERE {keep}"

    this_load = f"(SELECT DISTINCT {load_id} FROM {staging})"
    stored = f"(SELECT count() FROM {root} WHERE {load_id} IN {this_load})"
    # complete: every row the insert writes, each once (an insert only ever writes rows of `rows`)
    row_key = escape(C_DLT_ID)
    stored_rows = f"(SELECT (count(), uniqExact({row_key})) FROM {root} WHERE {load_id} IN {this_load})"
    expected = f"(SELECT (count(), count()) FROM ({rows}) AS _omw_merge_rows)"
    sql = [
        f"DELETE FROM {root} WHERE {load_id} IN"
        f" (SELECT DISTINCT {load_id} FROM {staging} WHERE {stored_rows} != {expected})"
        f" {SYNC_DELETE}",
        f"INSERT INTO {root}({col_str}) SELECT {col_str} FROM ({rows}) AS _omw_merge_rows WHERE {stored} = 0",
    ]
    key_conditions = []
    for keys in (primary, merge):
        if keys:
            key_tuple = ", ".join(escape(name) for name in keys)
            key_conditions.append(f"({key_tuple}) IN (SELECT {key_tuple} FROM {staging})")
    sql.append(
        f"DELETE FROM {root} WHERE ({' OR '.join(key_conditions)}) AND {load_id} NOT IN {this_load}"
        f" {SYNC_DELETE}"
    )
    return sql


class InsertFirstClickHouseClient(ClickHouseClient):
    def _create_merge_followup_jobs(self, table_chain: Sequence[Any]) -> list[Any]:
        # the job generates scd2 as dlt does; only delete-insert changes
        return [InsertFirstMergeJob.from_table_chain(table_chain, self.sql_client)]


class clickhouse(_dlt_clickhouse):  # noqa: N801 - dlt names a destination by its factory class
    """dlt's ClickHouse destination (same name, same config section) with ``InsertFirstMergeJob``."""

    @property
    def client_class(self) -> type[ClickHouseClient]:
        return InsertFirstClickHouseClient
