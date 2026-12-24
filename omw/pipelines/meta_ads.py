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
from datetime import date, datetime
from pathlib import Path
from typing import Any

import dlt

from omw.metrics.campaign_keys import sync_after_load
from omw.pacing import MetaPacer, PacerStop
from omw.pipelines.destination import clickhouse
from omw.pipelines.instants import instant
from omw.pipelines.marts import SQL_DIR, apply_marts
from omw.pipelines.meta_decision import (
    DecisionResult,
    begin_load,
    has_loads,
    pull_decision,
    report_load,
    witness_activity,
)
from omw.pipelines.ops_log import PacingEvent, record_pacing_events, warehouse_client
from omw.pipelines.pending import alone, drain, pipelines_home, working_folder
from omw.pipelines.sync_log import LiveGate, run_then_log
from omw.sources.ids import id_list
from omw.sources.meta_ads import SOURCE_NAME, InsightsLevel, SyncMode, cadence_window, check_token, meta_ads
from omw.sources.meta_ads.cadences import CADENCES, cadence_today
from omw.sources.meta_ads.decision import ENDED
from omw.sources.meta_ads.decision_accounts import configured_events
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


def breakdown_sql(breakdown: str) -> Path:
    return SQL_DIR / f"20_meta_ads_marts_{breakdown}.sql"


def build_pipeline(pipelines_dir: str | None = None, destination: Any = None) -> dlt.Pipeline:
    """The source's pipeline; by default into the warehouse through ``omw.pipelines.destination``. Its folder
    is held alone while it is built: a first build wipes a folder that has no state yet, and another run of
    this source may be loading from it."""
    home = pipelines_home(PIPELINE_NAME, pipelines_dir)  # found once: the lock and dlt are given the same
    with alone(working_folder(PIPELINE_NAME, home)):
        pipeline: dlt.Pipeline = dlt.pipeline(
            pipeline_name=PIPELINE_NAME,
            destination=clickhouse() if destination is None else destination,
            dataset_name=SOURCE_NAME,
            pipelines_dir=home,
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
    decision: DecisionResult | None = None

    @property
    def ok(self) -> bool:
        # a pacer stop is a clean end, not a failure; an empty window is a failure
        return not self.empty and (self.decision is None or self.decision.ok)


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
    mode: str, account_ids: Sequence[str], pacer: MetaPacer, stopped: PacerStop | None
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
    now: Callable[[], datetime] = instant,
    **source_kwargs: Any,
) -> RunResult:
    """``events`` (account id -> its one conversion) adds the decision data of those accounts, after the load
    of the reports, to a daily or weekly run. ``now``: the clock that says which of their days are over."""
    today = today or cadence_today(mode)
    pacer = pacer or MetaPacer()
    result = RunResult(mode)

    _check_token(pipeline, mode, account_ids, token_expires_at, today, result.events, record_ops, apply_sql)
    with alone(pipeline):
        drain(pipeline)
    try:
        source = meta_ads(
            account_ids=list(account_ids),
            mode=mode,
            levels=levels,
            breakdowns=breakdowns,
            leads=leads,
            pacer=pacer,
            today=today,
            **source_kwargs,
        )
        # The sync log row is written only by a run that reached the end of its window: a stopped run
        # loads its complete days and stays out of the log, so freshness counts from the last full one.
        # A daily or weekly window must load insights for every live account; the hourly one may be quiet.
        window = source_kwargs.get("window") or cadence_window(mode, today)
        # One hold of the folder for all three: what the reports show now goes on record, the record is known
        # to be stored, and only then are the reports replaced. Every run does it, the hourly one too: the
        # hour after, the report may show nothing of yesterday's conversion any more. No other run of this
        # source comes between, a decision backfill included. And what the reports show AFTER the load goes
        # on record in the same hold: an hourly run pulls no decision data, and a conversion it has just
        # brought in for a day that was known as zero must not wait for the next run to be held against it.
        # One warehouse takes the Meta reports from one working folder: where another folder has put a load on
        # record, this run replaces nothing and ends with LoadUnderWayError (begin_load).
        with alone(pipeline):
            drain(pipeline)
            # Also for an account that is no part of `events` any more: a load of it that began and did not
            # end is looked at and ended before its report is replaced (begin_load, `accounts`). A destination
            # nobody can ask (`apply_sql` off) holds no such record.
            recorded = bool(events) or (apply_sql and has_loads(pipeline))
            if events:
                witness_activity(pipeline, events, now)
            if recorded:
                begun = begin_load(pipeline, events or {}, window.start, now, account_ids)
            try:
                sync = run_then_log(
                    pipeline,
                    source,
                    require_rows=None if mode == "today" else f"insights_{LEVEL_REPORT[levels[0]]}",
                    synced=lambda: pacer.stopped is None,
                    per="account_id",
                    live=live_gate(window),
                )
            finally:
                # However the load ended, the report is what it is now and no other run touches it in this
                # hold: it is looked at, and only then is the load said to have ended. A process that dies
                # before that leaves it begun, and the view believes no empty answer of the window until the
                # next run of this folder has looked and ended that load.
                if events:
                    witness_activity(pipeline, events, now)
                    report_load(pipeline, events, ENDED, window.start, now, begun)
        result.counts = sync.counts
        if pacer.stopped is None:  # a stopped run explains its own missing days
            result.empty = sync.empty
    except PacerStop as stop:  # raised before any resource ran (for example on the currency lookup)
        log.warning("meta_ads %s ended before loading: %s", mode, stop.detail)
    if events and mode != "today":  # it only holds days that are over
        result.decision = pull_decision(
            pipeline,
            events,
            pacer,
            days=CADENCES[mode],
            now=now,
            **_decision_kwargs(source_kwargs),
        )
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
        # Insights name campaigns the list no longer holds (archived, deleted): their keys come from there.
        if result.counts.get("campaigns", 0) or result.counts.get("insights_campaigns", 0):
            sync_after_load(pipeline, SOURCE_NAME)
    if record_ops:
        _record(pipeline, result.events, apply_sql)
    return result


def _check_token(
    pipeline: dlt.Pipeline,
    mode: str,
    account_ids: Sequence[str],
    token_expires_at: date | str | None,
    today: date,
    events: list[PacingEvent],
    record_ops: bool,
    apply_sql: bool,
) -> None:
    """Adds the token's event to ``events``; an expired token ends the run before any API call."""
    status = check_token(token_expires_at, today)
    if status.event:
        events.append(
            PacingEvent(SOURCE_NAME, ",".join(account_ids), mode, status.event, "token", detail=status.detail)
        )
    if status.expired:
        if record_ops:
            _record(pipeline, events, apply_sql)
        raise TokenExpiredError(status)
    if status.expiring:
        log.error("%s: replace it now", status.detail)


DECISION_KWARGS = (
    "accounts",
    "access_token",
    "api_version",
    "session",
    "page_size",
    "polling",
    "sleep",
)


def _decision_kwargs(source_kwargs: Mapping[str, Any]) -> dict[str, Any]:
    """What the source takes from the configuration, for the decision pull: the token and the API version."""
    given = {name: source_kwargs[name] for name in DECISION_KWARGS if name in source_kwargs}
    if given.get("accounts") is None:
        given.setdefault("access_token", dlt.secrets.get("sources.meta_ads.access_token", str))
        given.setdefault("api_version", dlt.config.get("sources.meta_ads.api_version", str))
    return given


def backfill_decision(
    pipeline: dlt.Pipeline,
    events: Mapping[str, str],
    since: date,
    pacer: MetaPacer | None = None,
    token_expires_at: date | str | None = None,
    record_ops: bool = True,
    now: Callable[[], datetime] = instant,
    accept_empty: Collection[tuple[str, date]] = (),
    **kwargs: Any,
) -> DecisionResult:
    """Pull the decision data of every day from ``since`` on that is not whole yet. It writes no sync log row:
    a backfill says nothing about the source being up to date. Its stops go to ops like any other run's."""
    pacer = pacer or MetaPacer()
    found: list[PacingEvent] = []
    today = cadence_today("daily")
    _check_token(pipeline, "decision", list(events), token_expires_at, today, found, record_ops, True)
    result = pull_decision(
        pipeline,
        events,
        pacer,
        since=since,
        now=now,
        accept_empty=accept_empty,
        **_decision_kwargs(kwargs),
    )
    if record_ops:
        _record(pipeline, [*found, *pacing_events("decision", list(events), pacer, pacer.stopped)], True)
    return result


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


def log_decision(result: DecisionResult) -> None:
    log.info("decision data: %s day(s) whole, %s not", result.whole, len(result.problems))
    for account_id, first in result.out_of_reach.items():
        log.warning(
            "decision data: account %s is older than Meta's reports, which begin on %s: its first days "
            "cannot be had, so nothing that needs its whole history can be decided",
            account_id,
            first,
        )
    for account_id, why in result.failed.items():
        log.error("decision data: account %s ended early: %s", account_id, why)
    if result.stopped is not None:
        log.warning("decision data: ended early by the pacer, run it again later: %s", result.stopped.detail)


def account_day(text: str) -> tuple[str, date]:
    account, _, day = text.rpartition(":")
    if not account:
        raise argparse.ArgumentTypeError("needs an account id and a day, as 123:2026-10-01")
    return account.removeprefix("act_"), date.fromisoformat(day)


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Meta Ads sync")
    parser.add_argument(
        "mode",
        choices=("daily", "weekly", "today", "decision"),
        help="daily: 7-day re-pull; weekly: 28-day reconcile; today: yesterday and today, hourly; "
        "decision: fill the decision data from --since on",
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
    parser.add_argument(
        "--accept-empty",
        action="append",
        default=[],
        type=account_day,
        metavar="ACCOUNT:DATE",
        help="with decision: believe Meta when it now reports nothing for this one day, which had delivered",
    )
    args = parser.parse_args(argv)
    if args.accept_empty and args.mode != "decision":
        parser.error("--accept-empty goes with the decision mode")
    if (args.mode == "decision") != (args.since is not None):
        parser.error("--since goes with the decision mode, which needs it")
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")

    account_ids = id_list(dlt.config["sources.meta_ads.account_ids"])
    events = configured_events()
    expires_at = dlt.config.get("sources.meta_ads.token_expires_at", str)
    if args.mode == "decision":
        if not events:
            parser.error("set sources.meta_ads.decision_events first (account id -> one action type)")
        filled = backfill_decision(
            build_pipeline(),
            events,
            args.since,
            token_expires_at=expires_at,
            accept_empty=args.accept_empty,
        )
        log_decision(filled)
        return 0 if filled.ok else 1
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
    result = run(
        build_pipeline(),
        args.mode,
        account_ids,
        levels,
        token_expires_at=expires_at,
        breakdowns=breakdowns,
        leads=leads,
        today=cadence_today("today") if intraday else None,
        events=events,
    )
    log.info("%s sync loaded %s", args.mode, result.counts)
    if result.decision is not None:
        log_decision(result.decision)
    if result.stopped is not None:
        log.warning("run ended early by the pacer: %s", result.stopped.detail)
    return 0 if result.ok else 1


if __name__ == "__main__":
    sys.exit(main())
