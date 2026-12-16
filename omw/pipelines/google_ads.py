"""Google Ads sync entry points: ``daily`` re-fetches the last 30 days and replaces them; ``today`` re-fetches
yesterday and today, for the hourly job.

uv run python -m omw.pipelines.google_ads daily
uv run python -m omw.pipelines.google_ads today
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

from omw.metrics.campaign_keys import sync_after_load
from omw.pipelines.marts import SQL_DIR, apply_marts
from omw.pipelines.sync_log import run_then_log
from omw.sources.google_ads import SOURCE_NAME, google_ads
from omw.sources.windows import intraday_today, intraday_window

log = logging.getLogger(__name__)

PIPELINE_NAME = "google_ads"
MARTS_SQL = SQL_DIR / "30_google_ads_marts.sql"


class EmptyWindowError(RuntimeError):
    """A customer's window loaded no campaign performance rows: a wrong customer, a dead token or an empty
    answer. A failed sync, even when the other customers loaded: it writes no row to the sync log the
    freshness check reads."""


def build_pipeline(pipelines_dir: str | None = None, destination: Any = "clickhouse") -> dlt.Pipeline:
    extra: dict[str, Any] = {"pipelines_dir": pipelines_dir} if pipelines_dir else {}
    pipeline: dlt.Pipeline = dlt.pipeline(
        pipeline_name=PIPELINE_NAME, destination=destination, dataset_name=SOURCE_NAME, **extra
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
    fail_on_empty: bool = True,
    marts_sql: Path | None = MARTS_SQL,
    campaign_keys: bool = True,
    **source_kwargs: Any,
) -> dict[str, int]:
    if pipeline.has_pending_data:
        log.warning("loading a pending package from an earlier run first")
        pipeline.load()
    sync = run_then_log(
        pipeline,
        google_ads(today=today, **source_kwargs),
        require_rows="performance_campaigns" if fail_on_empty else None,
        per="customer_id",
    )
    counts = sync.counts
    if sync.empty:
        raise EmptyWindowError(
            f"the window returned no campaign rows for {', '.join(sync.empty)}; "
            "check the customer ids and the token"
        )
    if marts_sql is not None:
        apply_marts(pipeline, marts_sql)
    if campaign_keys:
        sync_after_load(pipeline, SOURCE_NAME)
    return counts


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Google Ads sync")
    parser.add_argument(
        "mode",
        choices=("daily", "today"),
        help="daily: re-fetch the last 30 days and replace them; today: yesterday and today, hourly",
    )
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    extra: dict[str, Any] = {}
    if args.mode == "today":
        # Two quiet days are an empty window, not a failure: the daily run keeps the empty-window guard.
        extra = {"window": intraday_window(intraday_today()), "mode": "today", "fail_on_empty": False}
    counts = run_daily(build_pipeline(), **extra)
    log.info("%s sync loaded %s", args.mode, counts)
    return 0


if __name__ == "__main__":
    sys.exit(main())
