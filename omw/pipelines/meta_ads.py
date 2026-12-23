"""Meta Ads sync entry points: ``daily`` (7-day re-pull), ``weekly`` (28-day reconcile) and ``today``
(yesterday and today, for the hourly job).

    uv run python -m omw.pipelines.meta_ads daily [--level campaign|ad ...]
    uv run python -m omw.pipelines.meta_ads weekly
    uv run python -m omw.pipelines.meta_ads today
    uv run python -m omw.pipelines.meta_ads decision --since 2026-01-01  # backfill

The pacer wraps the SDK session (DESIGN.md §5). A pacer stop ends the run cleanly with the complete days it
has, exit code 0, and the reason in ``ops.pacing_events``; it writes no row to the sync log, so a source
whose runs keep stopping goes stale in the freshness check. An expired token fails before any API call.

A daily or weekly window in which a live account loaded no insights row is a failed sync, not a quiet one: no
sync log row, an ``empty_window`` event in ``ops.pacing_events`` and exit code 1. Its earlier rows stay.

An account is live when, among the campaigns the same run pulled, one reads ``effective_status`` ``ACTIVE``
and its schedule reaches into the window: no ``stop_time`` on a day before the window, no ``start_time`` on a
day after it. Meta has no ended status: a campaign or ad set past its schedule still reads ``ACTIVE``. When
the run pulled the ad sets too, the account also needs one ad set held to the same test (``start_time``,
``end_time``); when it pulled the ads, one ad whose ``effective_status`` is ``ACTIVE`` (an ad under live
parents may still be paused or disapproved). A day is the calendar day of the timestamp in the offset Meta
wrote it in (the account's time zone); a timestamp that cannot be read bounds nothing. Any other account
(every campaign, ad set or ad paused, ended or not yet started) may spend nothing and is still a sync; a run
that does not pull the campaigns cannot tell the two apart and requires insights from every account.
"""

from __future__ import annotations

import argparse
import logging
import sys
from collections.abc import Callable, Collection, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Any

import dlt

from omw.metrics.campaign_keys import sync_after_load
from omw.pacing import MetaPacer, PacerStop
from omw.pipelines.destination import clickhouse
from omw.pipelines.marts import SQL_DIR, apply_marts
from omw.pipelines.ops_log import PacingEvent, record_pacing_events, warehouse_client
from omw.pipelines.sync_log import LiveGate, run_then_log
from omw.sources.ids import id_list
from omw.sources.meta_ads import SOURCE_NAME, InsightsLevel, SyncMode, cadence_window, check_token, meta_ads
from omw.sources.meta_ads.cadences import cadence_today
from omw.sources.meta_ads.decision import DECISION_RESOURCES, decision_events
from omw.sources.meta_ads.settings import BREAKDOWNS, LEVEL_REPORT
from omw.sources.meta_ads.token import TokenExpiredError
from omw.sources.windows import Window

log = logging.getLogger(__name__)

PIPELINE_NAME = "meta_ads"
LIVE_STATUSES = ("ACTIVE",)
"""Campaign, ad set and ad ``effective_status`` values that may deliver. Meta has no ended value: one past its
schedule still reads ``ACTIVE``, so the schedule is read as well."""
OPS_SQL = SQL_DIR / "20_meta_ads_ops.sql"


def marts_sql(level: InsightsLevel) -> Path:
    return SQL_DIR / f"20_meta_ads_marts_{LEVEL_REPORT[level]}.sql"


ENTITIES_SQL = SQL_DIR / "20_meta_ads_marts_entities.sql"
AD_LIST_SQL = SQL_DIR / "20_meta_ads_marts_ad_list.sql"
LEADS_SQL = SQL_DIR / "20_meta_ads_marts_leads.sql"
DECISION_SQL = SQL_DIR / "20_meta_ads_marts_decision.sql"
DECISION_CHUNK_DAYS = 28
"""Days per account in one load of a decision backfill: what is loaded stays when a later chunk stops."""


def breakdown_sql(breakdown: str) -> Path:
    return SQL_DIR / f"20_meta_ads_marts_{breakdown}.sql"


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


@dataclass
class RunResult:
    mode: SyncMode
    counts: dict[str, int] = field(default_factory=dict)
    stopped: PacerStop | None = None
    events: list[PacingEvent] = field(default_factory=list)
    empty: list[str] = field(default_factory=list)
    """Accounts whose window loaded no insights row (daily and weekly runs only)."""

    @property
    def ok(self) -> bool:
        return not self.empty  # a pacer stop is a clean end, not a failure; an empty window is a failure


def _day(value: Any) -> date | None:
    """The calendar day of a Meta timestamp in the offset it carries; ``None`` when absent or unreadable."""
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    if not value:
        return None
    try:
        return datetime.fromisoformat(str(value)).date()
    except ValueError:
        return None


def _live_in(row: Mapping[str, Any], window: Window, start_field: str, end_field: str) -> bool:
    if str(row.get("effective_status") or "") not in LIVE_STATUSES:
        return False
    start, end = _day(row.get(start_field)), _day(row.get(end_field))
    return not (end is not None and end < window.start) and not (start is not None and start > window.end)


def is_live_campaign(campaign: Mapping[str, Any], window: Window) -> bool:
    """``ACTIVE``, and not stopped before ``window`` nor starting after it."""
    return _live_in(campaign, window, "start_time", "stop_time")


def is_live_ad_set(ad_set: Mapping[str, Any], window: Window) -> bool:
    """``ACTIVE``, and not ended before ``window`` nor starting after it."""
    return _live_in(ad_set, window, "start_time", "end_time")


def is_live_ad(ad: Mapping[str, Any]) -> bool:
    """``ACTIVE``: an ad paused, disapproved, in review or held by a paused parent does not deliver. An ad has
    no schedule of its own; its ad set's is read by ``is_live_ad_set``."""
    return str(ad.get("effective_status") or "") in LIVE_STATUSES


def live_tests(pulled: Collection[str], window: Window) -> dict[str, Callable[[Mapping[str, Any]], bool]]:
    """The ``live`` resources of ``run_then_log``: the campaigns, and the ad sets and the ads each when the
    run pulls it beside the campaigns. Without the campaigns nothing is gated, and every account must load
    insights."""
    tests: dict[str, Callable[[Mapping[str, Any]], bool]] = {
        "campaigns": lambda row: is_live_campaign(row, window)
    }
    if "campaigns" in pulled and "ad_sets" in pulled:
        tests["ad_sets"] = lambda row: is_live_ad_set(row, window)
    if "campaigns" in pulled and "ads" in pulled:
        tests["ads"] = is_live_ad
    return tests


def live_gate(window: Window) -> LiveGate:
    """The accounts with something that can deliver: a live campaign (``live_tests``) holding a live ad set
    holding a live ad, each level when the run pulled it. The levels are joined: ``effective_status``
    follows the parents, but a schedule does not, so an ad set in schedule under an ended campaign, beside a
    campaign in schedule holding only ended ad sets, cannot deliver."""

    def live(rows: Mapping[str, list[Mapping[str, Any]]]) -> set[Any]:
        tests = live_tests(set(rows), window)
        campaigns = {str(row.get("id")): row for row in rows["campaigns"] if tests["campaigns"](row)}
        leaves: list[Mapping[str, Any]] = list(campaigns.values())
        if "ad_sets" in tests:
            leaves = [
                row
                for row in rows["ad_sets"]
                if tests["ad_sets"](row) and str(row.get("campaign_id")) in campaigns
            ]
        if "ads" in tests:
            parents = {str(row.get("id")) for row in leaves}
            parent = "adset_id" if "ad_sets" in tests else "campaign_id"
            leaves = [row for row in rows["ads"] if tests["ads"](row) and str(row.get(parent)) in parents]
        return {row.get("account_id") for row in leaves}

    return LiveGate("campaigns", ("campaigns", "ad_sets", "ads"), live)


def pacing_events(
    mode: SyncMode, account_ids: Sequence[str], pacer: MetaPacer, stopped: PacerStop | None
) -> list[PacingEvent]:
    """What a run leaves in ops: one row per stop, one summary row when it slept at all."""
    summary = pacer.summary
    accounts = ",".join(account_ids)
    events: list[PacingEvent] = []
    if stopped is not None:
        events.append(
            PacingEvent(
                SOURCE_NAME,
                accounts,
                mode,
                "stopped",
                str(stopped.reason),
                stopped.utilisation,
                summary.total_sleep_seconds,
                stopped.detail,
            )
        )
    elif summary.sleeps:
        events.append(
            PacingEvent(
                SOURCE_NAME,
                accounts,
                mode,
                "slowed",
                "utilisation",
                summary.peak_utilisation,
                summary.total_sleep_seconds,
                f"{summary.sleeps} sleeps over {summary.requests} requests; tier {summary.tier or 'unknown'}",
            )
        )
    return events


def run(
    pipeline: dlt.Pipeline,
    mode: SyncMode,
    account_ids: Sequence[str],
    levels: Sequence[InsightsLevel] = ("campaign",),
    today: date | None = None,
    token_expires_at: date | str | None = None,
    breakdowns: Sequence[str] = (),
    leads: bool = False,
    pacer: MetaPacer | None = None,
    apply_sql: bool = True,
    record_ops: bool = True,
    events: Mapping[str, str] | None = None,
    **source_kwargs: Any,
) -> RunResult:
    today = today or cadence_today(mode)
    pacer = pacer or MetaPacer()
    result = RunResult(mode)

    status = check_token(token_expires_at, today)
    if status.event:
        result.events.append(
            PacingEvent(SOURCE_NAME, ",".join(account_ids), mode, status.event, "token", detail=status.detail)
        )
    if status.expired:
        if record_ops:
            _record(pipeline, result.events, apply_sql)
        raise TokenExpiredError(status)
    if status.expiring:
        log.error("%s: replace it now", status.detail)

    if pipeline.has_pending_data:
        log.warning("loading a pending package from an earlier run first")
        pipeline.load()
    try:
        source = meta_ads(
            account_ids=list(account_ids),
            mode=mode,
            levels=levels,
            breakdowns=breakdowns,
            leads=leads,
            pacer=pacer,
            today=today,
            events=events,
            **source_kwargs,
        )
        # The sync log row is written only by a run that reached the end of its window: a stopped run
        # loads its complete days and stays out of the log, so freshness counts from the last full one.
        # A daily or weekly window must load insights for every live account; the hourly one may be quiet.
        window = source_kwargs.get("window") or cadence_window(mode, today)
        sync = run_then_log(
            pipeline,
            source,
            require_rows=None if mode == "today" else f"insights_{LEVEL_REPORT[levels[0]]}",
            synced=lambda: pacer.stopped is None,
            per="account_id",
            live=live_gate(window),
        )
        result.counts = sync.counts
        if pacer.stopped is None:  # a stopped run explains its own missing days
            result.empty = sync.empty
    except PacerStop as stop:  # raised before any resource ran (for example on the currency lookup)
        log.warning("meta_ads %s ended before loading: %s", mode, stop.detail)
    result.stopped = pacer.stopped
    result.events.extend(pacing_events(mode, account_ids, pacer, pacer.stopped))
    if result.empty:
        detail = (
            f"no insights row in the {mode} window for account(s) {', '.join(result.empty)}, "
            "which run a live campaign"
        )
        log.error("meta_ads %s: %s; no sync logged", mode, detail)
        result.events.append(
            PacingEvent(SOURCE_NAME, ",".join(result.empty), mode, "empty_window", "no_rows", detail=detail)
        )

    if apply_sql:
        for level in levels:
            if result.counts.get(f"insights_{LEVEL_REPORT[level]}", 0) or _table_exists(pipeline, level):
                apply_marts(pipeline, marts_sql(level))
        for breakdown in breakdowns:
            if result.counts.get(f"insights_{breakdown}", 0) or _raw_table_exists(
                pipeline, f"insights_{breakdown}"
            ):
                apply_marts(pipeline, breakdown_sql(breakdown))
        if _entities_loaded(pipeline, result.counts):
            apply_marts(pipeline, ENTITIES_SQL)
            if result.counts.get("ads", 0) or _raw_table_exists(pipeline, "ads"):
                apply_marts(pipeline, AD_LIST_SQL)
        if leads and (result.counts.get("leads", 0) or _raw_table_exists(pipeline, "leads")):
            apply_marts(pipeline, LEADS_SQL)
        _apply_decision_views(pipeline)
        # Insights name campaigns the list no longer holds (archived, deleted): their keys come from there.
        if result.counts.get("campaigns", 0) or result.counts.get("insights_campaigns", 0):
            sync_after_load(pipeline, SOURCE_NAME)
    if record_ops:
        _record(pipeline, result.events, apply_sql)
    return result


def _apply_decision_views(pipeline: dlt.Pipeline) -> bool:
    """Apply the decision views once their three raw tables exist. Returns whether they do."""
    if all(_raw_table_exists(pipeline, name) for name in DECISION_RESOURCES):
        apply_marts(pipeline, DECISION_SQL)
        return True
    return False


def whole_days(pipeline: dlt.Pipeline, account_id: str, event: str) -> set[date]:
    """The days the warehouse holds whole for ``event``: a backfill does not pull them again."""
    if not _apply_decision_views(pipeline):
        return set()
    with pipeline.sql_client() as client:
        rows = client.execute_sql(
            "SELECT date FROM marts.meta_ads_decision_days WHERE whole AND account_id = %s AND event = %s",
            account_id,
            event,
        )
    return {row[0] for row in rows or []}


def backfill_decision(
    pipeline: dlt.Pipeline,
    events: Mapping[str, str],
    since: date,
    today: date | None = None,
    pacer: MetaPacer | None = None,
    **source_kwargs: Any,
) -> tuple[int, PacerStop | None]:
    """Pull the decision data of every day from ``since`` to yesterday that is not whole yet, oldest first. It
    writes no sync log row: a backfill says nothing about the source being up to date. Returns the days loaded
    and the pacer's stop, after which the same command goes on where this one ended."""
    pacer = pacer or MetaPacer()
    window = Window(since, (today or cadence_today("daily")) - timedelta(days=1))
    if pipeline.has_pending_data:
        pipeline.load()
    held = {account_id: whole_days(pipeline, account_id, event) for account_id, event in events.items()}
    missing = {account_id: [day for day in window if day not in held[account_id]] for account_id in events}
    loaded = 0
    try:
        while any(missing.values()) and pacer.stopped is None:
            chunk = {account_id: days[:DECISION_CHUNK_DAYS] for account_id, days in missing.items()}
            missing = {account_id: days[DECISION_CHUNK_DAYS:] for account_id, days in missing.items()}
            source = meta_ads(
                account_ids=list(events),
                events=events,
                decision_days=chunk,
                window=window,
                levels=(),
                entities=(),
                pacer=pacer,
                **source_kwargs,
            )
            pipeline.run(source.with_resources(*DECISION_RESOURCES))
            loaded += row_counts(pipeline).get("decision_days", 0)
            _apply_decision_views(pipeline)
    except PacerStop as stop:  # raised by the account lookup, before any resource ran
        log.warning("meta_ads decision backfill ended before loading: %s", stop.detail)
    return loaded, pacer.stopped


def _table_exists(pipeline: dlt.Pipeline, level: InsightsLevel) -> bool:
    return _raw_table_exists(pipeline, f"insights_{LEVEL_REPORT[level]}")


def _entities_loaded(pipeline: dlt.Pipeline, counts: Mapping[str, int]) -> bool:
    """The entity views need campaigns, ad sets and campaign insights (for the currency) to exist."""
    tables = ("campaigns", "ad_sets", "insights_campaigns")
    return all(counts.get(table, 0) or _raw_table_exists(pipeline, table) for table in tables)


def _raw_table_exists(pipeline: dlt.Pipeline, table: str) -> bool:
    with pipeline.sql_client() as client:
        rows = client.execute_sql(
            "SELECT count() FROM system.tables WHERE database = currentDatabase() AND name = %s",
            f"{SOURCE_NAME}___{table}",
        )
    return bool(rows and rows[0][0])


def _record(pipeline: dlt.Pipeline, events: Sequence[PacingEvent], apply_sql: bool) -> None:
    if apply_sql:
        apply_marts(pipeline, OPS_SQL)
    if events:
        with warehouse_client(pipeline) as client:
            record_pacing_events(client, events)


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Meta Ads sync")
    parser.add_argument(
        "mode",
        choices=("daily", "weekly", "today", "decision"),
        help="daily: 7-day re-pull; weekly: 28-day reconcile; today: yesterday and today, hourly; "
        "decision: fill the decision data from --since to yesterday",
    )
    parser.add_argument(
        "--level", action="append", choices=("campaign", "ad"), help="insights level(s); default campaign"
    )
    parser.add_argument(
        "--breakdown",
        action="append",
        choices=tuple(BREAKDOWNS),
        help="campaign-level breakdown preset(s), each its own table; default none",
    )
    parser.add_argument(
        "--leads", action="store_true", help="also pull lead-ads submissions (needs leads_retrieval)"
    )
    parser.add_argument("--since", type=date.fromisoformat, help="first day of a decision backfill")
    args = parser.parse_args(argv)
    if (args.mode == "decision") != (args.since is not None):
        parser.error("--since goes with the decision mode, which needs it")
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")

    account_ids = id_list(dlt.config["sources.meta_ads.account_ids"])
    # The decision data only holds days that are over, so the hourly run leaves it to the daily one.
    events = decision_events(dlt.config.get("sources.meta_ads.decision_events", dict), account_ids)
    if args.mode == "decision":
        if not events:
            parser.error("set sources.meta_ads.decision_events first (account id -> one action type)")
        expires = check_token(
            dlt.config.get("sources.meta_ads.token_expires_at", str), cadence_today("daily")
        )
        if expires.expired:
            raise TokenExpiredError(expires)
        days, stopped = backfill_decision(build_pipeline(), events, args.since)
        log.info("decision backfill loaded %s day(s)", days)
        if stopped is not None:
            log.warning("ended early by the pacer, run it again later: %s", stopped.detail)
        return 0
    intraday = args.mode == "today"
    # The hourly run keeps to ``today_levels`` (campaign unless set) and leaves breakdowns and leads to the
    # daily one unless asked on the command line: each level or breakdown is one more report job per day of
    # window, every hour.
    leads = bool(args.leads or (not intraday and dlt.config.get("sources.meta_ads.leads", bool)))
    levels: list[InsightsLevel] = args.level or (
        list(dlt.config.get("sources.meta_ads.today_levels", list) or ["campaign"])
        if intraday
        else list(dlt.config.get("sources.meta_ads.levels", list) or ["campaign"])
    )
    breakdowns: list[str] = args.breakdown or (
        [] if intraday else list(dlt.config.get("sources.meta_ads.breakdowns", list) or [])
    )
    expires_at = dlt.config.get("sources.meta_ads.token_expires_at", str)
    result = run(
        build_pipeline(),
        args.mode,
        account_ids,
        levels,
        token_expires_at=expires_at,
        breakdowns=breakdowns,
        leads=leads,
        today=cadence_today("today") if intraday else None,
        events={} if intraday else events,
    )
    log.info("%s sync loaded %s", args.mode, result.counts)
    if result.stopped is not None:
        log.warning("run ended early by the pacer: %s", result.stopped.detail)
    return 0 if result.ok else 1


if __name__ == "__main__":
    sys.exit(main())
