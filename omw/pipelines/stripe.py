"""Stripe sync entry points: ``daily`` merges customers, subscriptions and recent invoices and appends new
balance transactions; ``today`` (the hourly job) merges what Stripe's events say changed since yesterday.

    uv run python -m omw.pipelines.stripe daily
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
from omw.sources.stripe import SOURCE_NAME, stripe
from omw.sources.windows import intraday_today

log = logging.getLogger(__name__)

PIPELINE_NAME = "stripe"
MARTS_SQL = SQL_DIR / "50_stripe_marts.sql"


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
    marts_sql: Path | None = MARTS_SQL,
    **source_kwargs: Any,
) -> dict[str, int]:
    if pipeline.has_pending_data:
        log.warning("loading a pending package from an earlier run first")
        pipeline.load()
    pipeline.run(stripe(today=today, **source_kwargs))
    counts = row_counts(pipeline)
    if marts_sql is not None:
        apply_marts(pipeline, marts_sql)
    return counts


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Stripe sync")
    parser.add_argument(
        "mode",
        choices=("daily", "today"),
        help="daily: full merge; today: only what changed since yesterday (Stripe events), hourly",
    )
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    extra: dict[str, Any] = {"today": intraday_today(), "mode": "today"} if args.mode == "today" else {}
    counts = run_daily(build_pipeline(), **extra)
    log.info("%s sync loaded %s", args.mode, counts)
    return 0


if __name__ == "__main__":
    sys.exit(main())
