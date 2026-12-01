"""Round 2: the Search Console sync log as the freshness check reads it. ``run_backfill`` logs one
``mode = 'backfill'`` row per chunk, even for a chunk older than the property's data (no rows), while
``run_daily`` logs only a window that loaded ``core`` rows. DESIGN.md §7: "A dead token or a silent empty
pull fails here." The check runs its real SQL on an in-memory SQLite stand-in for the ``raw`` database."""

from __future__ import annotations

import sqlite3
from datetime import datetime
from types import SimpleNamespace
from typing import Any

import pytest

from omw.checks.freshness import freshness_checks
from omw.checks.results import Status
from tests.unit.search_console.conftest import SITE

TABLE = "raw.search_console___sync_windows"
NOW = datetime(2026, 10, 14, 12, 0)
BUDGET = {"search_console": 48.0}


class _SqliteWarehouse:
    def __init__(self) -> None:
        self.db = sqlite3.connect(":memory:")
        self.db.execute("ATTACH DATABASE ':memory:' AS raw")
        self.db.execute(
            f"CREATE TABLE {TABLE} (site_url TEXT, search_type TEXT, mode TEXT, window_start TEXT, "
            "window_end TEXT, loaded_at TEXT)"
        )

    def log(self, mode: str, window: tuple[str, str], loaded_at: datetime) -> None:
        self.db.execute(
            f"INSERT INTO {TABLE} VALUES (?, ?, ?, ?, ?, ?)",
            (SITE, "web", mode, window[0], window[1], loaded_at.isoformat(sep=" ")),
        )

    def query(self, sql: str) -> Any:
        rows = []
        for row in self.db.execute(sql).fetchall():
            rows.append(tuple(datetime.fromisoformat(v) if isinstance(v, str) else v for v in row))
        return SimpleNamespace(result_rows=rows)

    def command(self, sql: str) -> Any:
        raise AssertionError("freshness only reads")

    def insert(self, table: str, data: list[list[Any]], column_names: list[str]) -> Any:
        raise AssertionError("freshness only reads")


def _status(warehouse: _SqliteWarehouse) -> Status:
    (result,) = freshness_checks(warehouse, NOW, BUDGET, existing_tables={TABLE})
    return result.status


def test_a_recent_daily_sync_passes_and_an_old_one_fails() -> None:
    fresh = _SqliteWarehouse()
    fresh.log("daily", ("2026-10-04", "2026-10-13"), datetime(2026, 10, 14, 3, 0))
    assert _status(fresh) is Status.PASS

    stale = _SqliteWarehouse()
    stale.log("daily", ("2026-09-30", "2026-10-09"), datetime(2026, 10, 10, 3, 0))
    assert _status(stale) is Status.FAIL


@pytest.mark.xfail(
    strict=True,
    reason="BUG: freshness reads max(loaded_at) over every sync_windows row, and run_backfill logs a "
    "'backfill' row per chunk even when the chunk pulled nothing, so a backfill of old months makes "
    "Search Console look fresh while its daily re-pull keeps failing",
)
def test_a_backfill_run_does_not_hide_a_failing_daily_sync() -> None:
    warehouse = _SqliteWarehouse()
    warehouse.log("daily", ("2026-09-30", "2026-10-09"), datetime(2026, 10, 10, 3, 0))  # 105 h ago
    for start, end in [("2025-06-14", "2025-09-11"), ("2025-09-12", "2025-12-10")]:
        warehouse.log("backfill", (start, end), datetime(2026, 10, 14, 11, 0))  # an hour ago
    assert _status(warehouse) is Status.FAIL
