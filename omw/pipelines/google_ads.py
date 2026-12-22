"""Google Ads sync entry points: ``daily`` re-fetches the last 31 days and replaces them; ``today`` re-fetches
yesterday and today, for the hourly job.

uv run python -m omw.pipelines.google_ads daily
uv run python -m omw.pipelines.google_ads today

A daily window in which a live customer loaded no campaign performance row fails the run and logs no sync.
A customer is live when one of the campaigns the same run pulled has status ``ENABLED`` and a schedule
(``start_date``, ``end_date``) that reaches into the window. Google Ads returns no row for a day without
metrics, so any other customer (every campaign paused, removed, ended or not yet started) may come back empty
and is still a sync; a run that does not pull the campaigns requires rows from every customer.
"""

from __future__ import annotations

import argparse
import logging
import sys
from collections.abc import Callable, Collection, Mapping, Sequence
from datetime import date
from pathlib import Path
from typing import Any

import dlt

from omw.metrics.campaign_keys import sync_after_load
from omw.pipelines.destination import clickhouse
from omw.pipelines.marts import SQL_DIR, apply_marts
from omw.pipelines.sync_log import run_then_log
from omw.sources.google_ads import RE_PULL_DAYS, SOURCE_NAME, google_ads
from omw.sources.windows import Window, account_today, intraday_today, intraday_window, trailing_window

log = logging.getLogger(__name__)

PIPELINE_NAME = "google_ads"
MARTS_SQL = SQL_DIR / "30_google_ads_marts.sql"
LIVE_STATUSES = ("ENABLED",)
"""Campaign ``status`` values of a customer that is expected to have performance rows in its window."""


class EmptyWindowError(RuntimeError):
    """A customer's window loaded no campaign performance rows: a wrong customer, a dead token or an empty
    answer. A failed sync, even when the other customers loaded: it writes no row to the sync log the
    freshness check reads."""


def _day(value: Any) -> date | None:
    """A campaign ``start_date`` or ``end_date`` (``YYYY-MM-DD``); ``None`` when absent or unreadable."""
    try:
        return date.fromisoformat(str(value)) if value else None
    except ValueError:
        return None


def is_live_campaign(campaign: Mapping[str, Any], window: Window) -> bool:
    """``ENABLED``, and neither ending before ``window`` nor starting after it."""
    if str(campaign.get("campaign_status") or "") not in LIVE_STATUSES:
        return False
    start, end = _day(campaign.get("start_date")), _day(campaign.get("end_date"))
    return not (end is not None and end < window.start) and not (start is not None and start > window.end)


def live_tests(pulled: Collection[str], window: Window) -> dict[str, Callable[[Mapping[str, Any]], bool]]:
    """The ``live`` resources of ``run_then_log``: the campaign entities, when the run pulls them."""
    return {"campaigns": lambda row: is_live_campaign(row, window)} if "campaigns" in pulled else {}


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
    fail_on_empty: bool = True,
    marts_sql: Path | None = MARTS_SQL,
    campaign_keys: bool = True,
    **source_kwargs: Any,
) -> dict[str, int]:
    if pipeline.has_pending_data:
        log.warning("loading a pending package from an earlier run first")
        pipeline.load()
    # One clock read: the source queries the window the live gate judges, even across the account midnight.
    window = source_kwargs.pop("window", None) or trailing_window(today or account_today(), RE_PULL_DAYS)
    source = google_ads(today=today, window=window, **source_kwargs)
    sync = run_then_log(
        pipeline,
        source,
        require_rows="performance_campaigns" if fail_on_empty else None,
        per="customer_id",
        live=live_tests(set(source.resources.selected), window),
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
        help=(
            f"daily: re-fetch the last {RE_PULL_DAYS} days and replace them; "
            "today: yesterday and today, hourly"
        ),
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
