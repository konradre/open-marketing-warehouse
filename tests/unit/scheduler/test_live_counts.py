"""The row counts a live job reports for ``ops.sync_runs``: rows loaded, never the clearing rows that only
delete an empty day of a re-pulled slice (``omw.sources.slices``)."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import dlt
import pytest

from omw.pipelines.sync_log import SYNC_LOG, run_then_log
from omw.scheduler import modes
from tests.unit.test_slices import _row, _source


def _attach_from(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    attach = dlt.attach

    def attach_here(pipeline_name: str, **_: Any) -> dlt.Pipeline:
        return attach(pipeline_name, pipelines_dir=str(tmp_path))

    monkeypatch.setattr(modes.dlt, "attach", attach_here)


def _pipeline(tmp_path: Path) -> dlt.Pipeline:
    return dlt.pipeline(
        pipeline_name="live_counts",
        destination=dlt.destinations.dummy(completed_prob=1.0),
        dataset_name="slices",
        pipelines_dir=str(tmp_path),
    )


def test_a_live_job_counts_the_rows_loaded_not_the_clearing_rows(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Two rows over a 3-day window of two accounts: 4 empty days are cleared, 2 rows are loaded."""
    _attach_from(monkeypatch, tmp_path)
    result = run_then_log(
        _pipeline(tmp_path), _source({"1": [_row("1", 1)], "2": [_row("2", 3)]}), "core", per="account_id"
    )
    counts = modes.last_row_counts("live_counts")
    assert counts["core"] == result.counts["core"] == 2 and counts[SYNC_LOG] == 2


def test_a_later_run_of_the_same_pipeline_is_counted_as_it_loaded(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The clearing rows belong to the run that counted them: a later plain run reports its own rows."""
    _attach_from(monkeypatch, tmp_path)
    pipeline = _pipeline(tmp_path)
    run_then_log(pipeline, _source({"1": [_row("1", 1)], "2": [_row("2", 3)]}), "core", per="account_id")
    pipeline.run([{"id": n} for n in range(5)], table_name="core")
    assert modes.last_row_counts("live_counts")["core"] == 5
