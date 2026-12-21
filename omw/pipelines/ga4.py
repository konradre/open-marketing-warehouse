"""GA4 sync entry point: ``daily`` re-fetches the last 7 days (``--days N`` for a first load), replacing them.

uv run python -m omw.pipelines.ga4 daily [--days 400]
"""

from __future__ import annotations

import argparse
import logging
import sys
from collections.abc import Sequence
from datetime import date
from pathlib import Path
from typing import Any

import dlt

from omw.pipelines.destination import clickhouse
from omw.pipelines.marts import SQL_DIR, apply_marts
from omw.pipelines.sync_log import run_then_log
from omw.sources.ga4 import RE_PULL_DAYS, SOURCE_NAME, ga4
from omw.sources.windows import intraday_today, intraday_window

log = logging.getLogger(__name__)

PIPELINE_NAME = "ga4"
MARTS_SQL = SQL_DIR / "40_ga4_marts.sql"


class EmptyWindowError(RuntimeError):
    """A property's window loaded no ``core`` rows: a wrong property, a dead key or an empty answer. A
    failed sync, even when the other properties loaded: it writes no row to the sync log the freshness check
    reads."""


def build_pipeline(pipelines_dir: str | None = None, destination: Any = None) -> dlt.Pipeline:
    """The source's pipeline; by default into the warehouse through ``omw.pipelines.destination``."""
    extra: dict[str, Any] = {"pipelines_dir": pipelines_dir} if pipelines_dir else {}
    pipeline: dlt.Pipeline = dlt.pipeline(
        pipeline_name=PIPELINE_NAME,
        destination=clickhouse() if destination is None else destination,
        dataset_name=SOURCE_NAME,
        **extra,
    )
    return pipeline


def row_counts(pipeline: dlt.Pipeline) -> dict[str, int]:
    trace = pipeline.last_trace
    if trace is None or trace.last_normalize_info is None:
        return {}
    return dict(trace.last_normalize_info.row_counts)


def run_daily(
    pipeline: dlt.Pipeline,
    today: date | None = None,
    days: int = RE_PULL_DAYS,
    fail_on_empty: bool = True,
    marts_sql: Path | None = MARTS_SQL,
    **source_kwargs: Any,
) -> dict[str, int]:
    if pipeline.has_pending_data:
        log.warning("loading a pending package from an earlier run first")
        pipeline.load()
    sync = run_then_log(
        pipeline,
        ga4(today=today, days=days, **source_kwargs),
        require_rows="core" if fail_on_empty else None,
        per="property_id",
    )
    counts = sync.counts
    if sync.empty:
        raise EmptyWindowError(
            f"the window returned no core rows for {', '.join(sync.empty)}; "
            "check the property ids and the service account"
        )
    if marts_sql is not None:
        apply_marts(pipeline, marts_sql)
    return counts


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="GA4 sync")
    parser.add_argument(
        "mode",
        choices=("daily", "today"),
        help="daily: re-fetch the rolling window and replace it; today: yesterday and today, hourly",
    )
    parser.add_argument(
        "--days",
        type=int,
        default=RE_PULL_DAYS,
        help=f"days to re-fetch, ending yesterday (default {RE_PULL_DAYS})",
    )
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    extra: dict[str, Any] = {}
    if args.mode == "today":
        # Two quiet days are an empty window, not a failure: the daily run keeps the empty-window guard.
        extra = {"window": intraday_window(intraday_today()), "mode": "today", "fail_on_empty": False}
    counts = run_daily(build_pipeline(), days=args.days, **extra)
    log.info("%s sync loaded %s", args.mode, counts)
    return 0


if __name__ == "__main__":
    sys.exit(main())
