"""LinkedIn Ads sync entry point: ``daily`` re-fetches the last 7 days and replaces them.

    uv run python -m omw.pipelines.linkedin_ads daily [--days N]

Checks the pinned ``LinkedIn-Version`` first: warns within three months of its sunset, refuses after it.
A window in which a live account loaded no campaign analytics fails the run and logs no sync. An account is
live when one of the campaigns the same run pulled has status ``ACTIVE`` and a run schedule that reaches
into the window (a campaign scheduled to start after it reads ``ACTIVE`` and cannot deliver; one whose
schedule ended before it should read ``COMPLETED``, and its end is read as well) and, when the run pulled the
campaign groups too, one of its groups is held to the same test (a campaign keeps reading ``ACTIVE`` inside a
paused group); when it pulled the creatives, one of
its creatives has ``intendedStatus`` ``ACTIVE``. Any other account (every campaign, group or creative paused,
completed or otherwise stopped) may come back empty and is still a sync; a run that does not pull the
campaigns requires analytics from every account.
"""

from __future__ import annotations

import argparse
import logging
import sys
from collections import Counter
from collections.abc import Callable, Collection, Mapping, Sequence
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any

import dlt
from dlt.pipeline.exceptions import PipelineStepFailed

from omw.metrics.campaign_keys import sync_after_load
from omw.pipelines.destination import clickhouse
from omw.pipelines.marts import SQL_DIR, apply_marts, raw_table_exists
from omw.pipelines.sync_log import LiveGate, run_then_log
from omw.sources.linkedin_ads import LINKEDIN_VERSION, RE_PULL_DAYS, SOURCE_NAME, check_version, linkedin_ads
from omw.sources.linkedin_ads.analytics import SplitDayError
from omw.sources.linkedin_ads.version import VersionExpiredError
from omw.sources.windows import Window, trailing_window, utc_today

log = logging.getLogger(__name__)

PIPELINE_NAME = "linkedin_ads"
LIVE_CAMPAIGN_STATUSES = ("ACTIVE",)
"""Campaign and campaign group ``status`` values, and creative ``intendedStatus`` values, of an account that
is expected to have analytics in its window."""
MARTS_SQL = SQL_DIR / "80_linkedin_ads_marts.sql"
LEADS_SQL = SQL_DIR / "80_linkedin_ads_marts_leads.sql"


class EmptyWindowError(RuntimeError):
    """An account with a live campaign loaded no campaign analytics in its window: a wrong account, a lost
    permission or an empty answer. A failed sync: it writes no row to the sync log the freshness check reads,
    and the account's earlier rows stay as they were."""


_NO_STAMP = datetime(1970, 1, 1, tzinfo=UTC)
"""What ``shape_campaign`` writes for a schedule bound LinkedIn left out."""


def _day(value: Any) -> date | None:
    """The UTC day of a run-schedule bound; ``None`` when the schedule has none."""
    if isinstance(value, datetime):
        return None if value <= _NO_STAMP else value.astimezone(UTC).date()
    return value if isinstance(value, date) else None


def is_live_campaign(campaign: Mapping[str, Any], window: Window | None = None) -> bool:
    """A campaign or a campaign group that may deliver: ``ACTIVE``, and (with ``window``) its run schedule
    neither ends before the window nor starts after it."""
    if str(campaign.get("status") or "") not in LIVE_CAMPAIGN_STATUSES:
        return False
    if window is None:
        return True
    start, end = _day(campaign.get("run_start")), _day(campaign.get("run_end"))
    return not (end is not None and end < window.start) and not (start is not None and start > window.end)


def is_live_creative(creative: Mapping[str, Any]) -> bool:
    """A creative that may serve: its ``intended_status`` is live."""
    return str(creative.get("intended_status") or "") in LIVE_CAMPAIGN_STATUSES


def live_tests(
    pulled: Collection[str], window: Window | None = None
) -> dict[str, Callable[[Mapping[str, Any]], bool]]:
    """The ``live`` resources of ``run_then_log``: the campaigns, and the campaign groups and the creatives
    each when the run pulls it beside the campaigns. Without the campaigns nothing is gated, and every account
    must load analytics. With ``window``, a campaign or group scheduled outside it is not live."""

    def schedule(row: Mapping[str, Any]) -> bool:
        return is_live_campaign(row, window)

    tests: dict[str, Callable[[Mapping[str, Any]], bool]] = {"campaigns": schedule}
    if "campaigns" in pulled and "campaign_groups" in pulled:
        tests["campaign_groups"] = schedule
    if "campaigns" in pulled and "creatives" in pulled:
        tests["creatives"] = is_live_creative
    return tests


def live_gate(window: Window | None = None) -> LiveGate:
    """The accounts with a campaign that can serve: live (``live_tests``), in a live campaign group and with
    a live creative of its own, each when the run pulled it. The parts are joined: an ACTIVE campaign in a
    paused group, beside an ACTIVE group holding only paused campaigns, cannot serve."""
    resources = ("campaigns", "campaign_groups", "creatives")

    def live(rows: Mapping[str, list[Mapping[str, Any]]]) -> set[Any]:
        tests = live_tests(set(rows), window)
        campaigns = [row for row in rows["campaigns"] if tests["campaigns"](row)]
        if "campaign_groups" in tests:
            groups = {str(row.get("id")) for row in rows["campaign_groups"] if tests["campaign_groups"](row)}
            campaigns = [row for row in campaigns if str(row.get("campaign_group_id")) in groups]
        if "creatives" in tests:
            serving = {str(row.get("campaign_id")) for row in rows["creatives"] if tests["creatives"](row)}
            campaigns = [row for row in campaigns if str(row.get("id")) in serving]
        return {row.get("account_id") for row in campaigns}

    return LiveGate("campaigns", resources, live)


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
    version: str = LINKEDIN_VERSION,
    marts_sql: Path | None = MARTS_SQL,
    campaign_keys: bool = True,
    leads: bool = False,
    fail_on_empty: bool = True,
    **source_kwargs: Any,
) -> dict[str, int]:
    """Re-fetch the rolling window and replace it. Returns rows loaded per table."""
    status = check_version(version, today)
    if status.expired:
        raise VersionExpiredError(status)
    if status.expiring:
        log.warning(status.message)
    if pipeline.has_pending_data:
        log.warning("loading a pending package from an earlier run first")
        pipeline.load()
    window = source_kwargs.get("window") or trailing_window(today or utc_today(), days)
    # Each account is its own run (slices ruling Q3): a split day that does not add up fails that account
    # alone. It loads nothing and writes no sync log row (so its freshness check raises if this persists);
    # the other accounts load and log, and the run still fails at the end.
    # The source resolves the account ids from its arguments or config, as every run does; its sync log rows
    # (built without a request) name them. Every account pulls, logs and is gated on the one run window: a
    # run that crosses UTC midnight must not move the accounts after it onto a later window.
    options = {"today": today, "days": days, "version": version, "leads": leads, **source_kwargs}
    options["window"] = window
    probe = linkedin_ads(**options)
    accounts = [str(row["account_id"]) for row in probe.resources["sync_windows"]]
    options.pop("account_ids", None)
    counts: Counter[str] = Counter()
    empty: list[str] = []
    split_failed: dict[str, str] = {}
    for account in accounts:
        account_ids = [account]
        source = linkedin_ads(account_ids=account_ids, **options)
        try:
            sync = run_then_log(
                pipeline,
                source,
                require_rows="ad_analytics" if fail_on_empty else None,
                per="account_id",
                live=live_gate(window),
            )
        except PipelineStepFailed as failure:
            split = _split_day_error(failure)
            if split is None:
                raise
            log.error("linkedin_ads account %s not loaded: %s", account_ids[0], split)
            split_failed[str(account_ids[0])] = str(split)
            continue
        counts.update(sync.counts)
        empty.extend(sync.empty)
    if empty:
        raise EmptyWindowError(
            f"no analytics rows in the window for account(s) {', '.join(empty)}, which run a live "
            "campaign; "
            "check the account ids and the token's ad account access"
        )
    if marts_sql is not None:
        apply_marts(pipeline, marts_sql)
        if leads and (
            counts.get("lead_form_responses", 0) or raw_table_exists(pipeline, "lead_form_responses")
        ):
            apply_marts(pipeline, LEADS_SQL)
    if campaign_keys:
        sync_after_load(pipeline, SOURCE_NAME)
    if split_failed:
        raise SplitDayError(
            "split days that do not add up, accounts not loaded this run (the others were): "
            + "; ".join(f"{account}: {reason}" for account, reason in split_failed.items())
        )
    return dict(counts)


def _split_day_error(failure: BaseException) -> SplitDayError | None:
    """The ``SplitDayError`` a failed pipeline step carries, however deep dlt wrapped it."""
    seen: set[int] = set()
    error: BaseException | None = failure
    while error is not None and id(error) not in seen:
        if isinstance(error, SplitDayError):
            return error
        seen.add(id(error))
        error = getattr(error, "exception", None) or error.__cause__ or error.__context__
    return None


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="LinkedIn Ads sync")
    parser.add_argument("mode", choices=("daily",), help="re-fetch the rolling window and replace it")
    parser.add_argument(
        "--days",
        type=int,
        default=RE_PULL_DAYS,
        help=f"days to re-fetch, ending yesterday (default {RE_PULL_DAYS})",
    )
    parser.add_argument(
        "--leads",
        action="store_true",
        help="also pull lead-gen form responses (needs r_marketing_leadgen_automation)",
    )
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    leads = bool(args.leads or dlt.config.get("sources.linkedin_ads.leads", bool))
    counts = run_daily(build_pipeline(), days=args.days, leads=leads)
    log.info("daily sync loaded %s", counts)
    return 0


if __name__ == "__main__":
    sys.exit(main())
