"""Replacing a ``(source, report, window)`` slice (DESIGN.md §4) through dlt's ``delete-insert`` merge.

dlt's ``delete-insert`` deletes the destination rows whose merge-key values (an account or a property, and a
day) appear in the load, then inserts the load. A day that comes back empty on a re-pull has no row in the
load, so its earlier rows would stay: spend the platform no longer reports.

``replace_slices`` closes that gap. It passes the fetched rows through, then yields one *clearing row* for
every (slice, day) the run fetched and found empty. A clearing row carries the merge key and sets ``CLEARED``,
the table's ``hard_delete`` column: dlt deletes by its key like any other row of the load and never inserts
it. On ClickHouse the merge (``omw.pipelines.destination``, docs/design/atomic-merge.md) inserts the load
from staging without the clearing rows, then deletes with lightweight ``DELETE``s the older loads' rows whose
key is in staging, the clearing rows' keys among them. No ``ALTER TABLE ... DELETE`` mutation, and the whole
slice changes in one load, as the clickhouse-agent-query-safety skill asks.

A slice that loaded no row at all in its window is left as it is. Zero rows for a window that should have data
is a failed pull (the dlt-custom-source skill), and a failed pull must not erase the last good one: the sync
log (``omw.pipelines.sync_log``) refuses such a run instead, and the source goes stale.
"""

from __future__ import annotations

from collections.abc import Iterable, Iterator, Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, date, datetime
from decimal import Decimal
from typing import Any

from dlt.common.schema.typing import TColumnSchema

CLEARED = "_omw_cleared"
"""The ``hard_delete`` column of a sliced report table. True only on a clearing row, which is never stored;
every stored row reads false (the column default)."""

PAGE_ROWS = 5000
"""Rows per yielded page when a fetch streams its rows."""

_DEFAULTS: dict[str, Any] = {
    "text": "",
    "bigint": 0,
    "double": 0.0,
    "decimal": Decimal(0),
    "bool": False,
    "date": date(1970, 1, 1),
    "timestamp": datetime(1970, 1, 1, tzinfo=UTC),
}


def cleared_column() -> TColumnSchema:
    return {"data_type": "bool", "nullable": False, "hard_delete": True}


def sliced_columns(columns: Mapping[str, TColumnSchema]) -> dict[str, TColumnSchema]:
    """``columns`` plus the ``CLEARED`` hard-delete column every resource fed by ``replace_slices`` needs."""
    return {**columns, CLEARED: cleared_column()}


def is_cleared(item: Any) -> bool:
    """A clearing row: it deletes its (slice, day) and is never loaded as data."""
    return isinstance(item, Mapping) and bool(item.get(CLEARED))


def clearing_row(columns: Mapping[str, TColumnSchema], key: Mapping[str, Any]) -> dict[str, Any]:
    """A row that deletes the ``key`` (merge-key values) slice and is never inserted. Every non-null column
    gets its type's default, so the row loads into the staging table like any other."""
    row: dict[str, Any] = {
        name: _DEFAULTS[str(hint.get("data_type"))]
        for name, hint in columns.items()
        if hint.get("nullable") is False and str(hint.get("data_type")) in _DEFAULTS
    }
    row.update(key)
    row[CLEARED] = True
    return row


@dataclass(frozen=True)
class Fetched:
    """One answer of a platform: the merge-key values its request fixed, the days it covered, its rows."""

    scope: Mapping[str, Any]
    """Merge-key columns the request fixed, for example ``{"account_id": "1"}``."""
    days: Iterable[date]
    """Every day the request asked for, and only those: when one window is read in several requests, each
    part names its own days. A request that asked for only part of a day's slice (one batch of campaigns)
    names none. A day in it without a row came back empty; a day no part names is never cleared."""
    rows: Iterable[dict[str, Any]]


def replace_slices(
    fetched: Iterable[Fetched],
    merge_key: Sequence[str],
    columns: Mapping[str, TColumnSchema],
    date_column: str = "date",
) -> Iterator[list[dict[str, Any]]]:
    """Every fetched row, in pages, then a clearing row for each (slice, day) that was asked and came back
    empty, for every slice that loaded at least one row.

    A slice is the merge key without ``date_column``: an account (and an ad set), or a property and search
    type. Its days come from the ``Fetched`` parts whose ``scope`` it matches. A part that is never yielded
    (the pull stopped or failed first) covers nothing, so nothing it would have fetched is cleared.
    """
    slice_columns = tuple(name for name in merge_key if name != date_column)
    scope_columns: tuple[str, ...] | None = None
    asked: dict[tuple[Any, ...], set[date]] = {}
    filled: dict[tuple[Any, ...], set[date]] = {}
    for part in fetched:
        names = tuple(sorted(part.scope))
        if scope_columns is None:
            if not set(names) <= set(slice_columns):
                raise ValueError(f"scope {names} is not part of the merge key {tuple(merge_key)}")
            scope_columns = names
        elif names != scope_columns:
            raise ValueError(f"every fetch must fix the same columns: {names} != {scope_columns}")
        asked.setdefault(tuple(part.scope[name] for name in names), set()).update(part.days)
        page: list[dict[str, Any]] = []
        for row in part.rows:
            filled.setdefault(tuple(row[name] for name in slice_columns), set()).add(row[date_column])
            page.append(row)
            if len(page) >= PAGE_ROWS:
                yield page
                page = []
        if page:
            yield page
    if scope_columns is None:
        return
    clearing: list[dict[str, Any]] = []
    for values, days in filled.items():
        key = dict(zip(slice_columns, values, strict=True))
        scope = tuple(key[name] for name in scope_columns)
        for day in sorted(asked.get(scope, set()) - days):
            clearing.append(clearing_row(columns, {**key, date_column: day}))
    if clearing:
        yield clearing
