"""GA4 replaces the (property, day) slices of its window (DESIGN.md §4): a day the re-pull no longer returns
is cleared, a property whose whole window comes back empty keeps its rows, and every property must load
``core`` rows for the run to be a sync (the dlt-custom-source skill).

No destination applies dlt's ``delete-insert`` in unit tests, so ``_delete_insert`` models it from the hints
the resource declares: delete every row whose merge-key values appear in the load, then insert the load's
rows that the ``hard_delete`` column (if the table has one) does not flag. ``tests/unit/test_slices.py``
checks the same against the SQL dlt runs on ClickHouse.
"""

from __future__ import annotations

from collections.abc import Iterator, Sequence
from datetime import date
from pathlib import Path
from typing import Any

import dlt
import pytest

from omw.pipelines.ga4 import EmptyWindowError, row_counts, run_daily
from omw.sources.ga4 import GRAINS, ga4
from omw.sources.windows import Window
from tests.unit.ga4.conftest import PROPERTY, FakeGA4Client

WINDOW = Window(date(2026, 10, 1), date(2026, 10, 3))
OTHER = "987654321"


class DroppingClient(FakeGA4Client):
    """Serves the fixtures without some days, or without any row for some properties."""

    def __init__(self) -> None:
        super().__init__()
        self.drop_days: set[str] = set()
        self.empty_properties: set[str] = set()

    def run_report(
        self, property_id: str, start: date, end: date, dimensions: Sequence[str], metrics: Sequence[str]
    ) -> Iterator[dict[str, Any]]:
        for row in super().run_report(property_id, start, end, dimensions, metrics):
            if property_id not in self.empty_properties and row["dimensionValues"][0]["value"] not in (
                self.drop_days
            ):
                yield row


def _pull(client: FakeGA4Client, grain: str, properties: Sequence[str] = (PROPERTY,)) -> Any:
    """One pull of ``grain``: its rows (clearing rows included), merge key and hard-delete columns."""
    source = ga4(property_ids=list(properties), client=client, window=WINDOW, grains=[grain])
    resource = source.resources[grain]
    hints: dict[str, Any] = dict(resource.compute_table_schema())
    assert hints["write_disposition"] == "merge" and hints["x-merge-strategy"] == "delete-insert"
    columns = hints["columns"]
    key = [name for name, hint in columns.items() if hint.get("merge_key")]
    hard_delete = [name for name, hint in columns.items() if hint.get("hard_delete")]
    return list(resource), key, hard_delete


def _delete_insert(
    table: list[dict[str, Any]], load: list[dict[str, Any]], key: list[str], hard_delete: list[str]
) -> list[dict[str, Any]]:
    incoming = {tuple(row[k] for k in key) for row in load}
    kept = [row for row in table if tuple(row[k] for k in key) not in incoming]
    return kept + [row for row in load if not any(row.get(name) for name in hard_delete)]


def _sync(table: list[dict[str, Any]], client: FakeGA4Client, grain: str, **kw: Any) -> list[dict[str, Any]]:
    rows, key, hard_delete = _pull(client, grain, **kw)
    return _delete_insert(table, rows, key, hard_delete)


@pytest.mark.parametrize("grain", list(GRAINS))
def test_a_day_the_re_pull_no_longer_returns_is_cleared(grain: str) -> None:
    client = DroppingClient()
    table = _sync([], client, grain)
    assert {row["date"] for row in table} == set(WINDOW)
    before = sorted(map(str, (row for row in table if row["date"] != date(2026, 10, 3))))
    client.drop_days = {"20261003"}  # every row of that day now under GA4's thresholds
    table = _sync(table, client, grain)
    assert [row for row in table if row["date"] == date(2026, 10, 3)] == []
    assert sorted(map(str, table)) == before


def test_a_property_whose_whole_window_comes_back_empty_keeps_its_rows() -> None:
    """An empty window is a failed pull (lost access, a wrong id), not a property with nothing left: the
    run fails (below) and must not erase what the last good pull loaded."""
    client = DroppingClient()
    table = _sync([], client, "core", properties=[PROPERTY, OTHER])
    kept = sorted(map(str, (row for row in table if row["property_id"] == OTHER)))
    client.empty_properties = {OTHER}
    table = _sync(table, client, "core", properties=[PROPERTY, OTHER])
    assert sorted(map(str, (row for row in table if row["property_id"] == OTHER))) == kept
    assert len([row for row in table if row["property_id"] == PROPERTY]) == 3


def _pipeline(tmp_path: Path) -> dlt.Pipeline:
    return dlt.pipeline(
        pipeline_name="ga4_slices",
        destination=dlt.destinations.dummy(completed_prob=1.0),
        dataset_name="ga4",
        pipelines_dir=str(tmp_path),
    )


def test_daily_fails_when_one_property_returns_no_core_rows(tmp_path: Path) -> None:
    client = DroppingClient()
    client.empty_properties = {OTHER}
    pipeline = _pipeline(tmp_path)
    with pytest.raises(EmptyWindowError, match=OTHER):
        run_daily(
            pipeline, today=date(2026, 10, 4), property_ids=[PROPERTY, OTHER], client=client, marts_sql=None
        )
    counts = row_counts(pipeline)  # what went to staging: 3 rows, and 4 clearing rows for the empty days
    assert counts["core"] == 3 + 4 and counts.get("sync_windows", 0) == 0


def test_daily_counts_leave_out_the_clearing_rows(tmp_path: Path) -> None:
    """The 7-day window has fixtures for 3 days: the 4 empty days are cleared, not loaded."""
    counts = run_daily(
        _pipeline(tmp_path),
        today=date(2026, 10, 5),
        property_ids=[PROPERTY],
        client=FakeGA4Client(),
        marts_sql=None,
    )
    assert counts["core"] == 3 and counts["channels"] == 15 and counts["sync_windows"] == 1
