"""The dlt source: entity lists replaced per account, per-level insights replacing their (account, day)
slices, and a ``sync_windows`` log."""

from __future__ import annotations

import json
import logging
from collections.abc import Callable, Iterator, Mapping, Sequence
from datetime import UTC, date, datetime, tzinfo
from decimal import Decimal
from typing import Any
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

import dlt
import requests
from dlt.common.schema.typing import TMergeDispositionDict
from dlt.destinations.adapters import clickhouse_adapter
from dlt.extract import DltResource

from omw.pacing import MetaPacer, PacerStop
from omw.sources.ids import id_list
from omw.sources.meta_ads.api import connect, paced_session
from omw.sources.meta_ads.cadences import SyncMode, cadence_today, cadence_window
from omw.sources.meta_ads.decision import AccountFacts, created_day, decision_events, decision_resources
from omw.sources.meta_ads.helpers import DEFAULT_POLLING, JobPolling, export, page_entities, wait_for_job
from omw.sources.meta_ads.leads import LeadFetcher, leads_resource, sdk_lead_fetcher
from omw.sources.meta_ads.settings import (
    ACTION_ATTRIBUTION_WINDOWS,
    AD_STATUSES,
    BREAKDOWNS,
    CAMPAIGN_STATUSES,
    ENTITY_RESOURCES,
    ENTITY_TEXT_DEFAULTS,
    INSIGHT_FIELDS,
    LEVEL_KEYS,
    LEVEL_REPORT,
    InsightsLevel,
    entity_columns,
    insights_columns,
    insights_merge_key,
    insights_sort_key,
)
from omw.sources.search_console.grains import column
from omw.sources.slices import Fetched, clearing_row, replace_slices, sliced_columns
from omw.sources.windows import Window

log = logging.getLogger(__name__)

SOURCE_NAME = "meta_ads"
MERGE_DISPOSITION: TMergeDispositionDict = {"disposition": "merge", "strategy": "delete-insert"}
AD_LEVEL_ADSET_STATUSES = ("ACTIVE",)
"""Ad-level insights are pulled for live ad sets only (DESIGN.md §5)."""


def _paced(pacer: MetaPacer, name: str, items: Iterator[Any]) -> Iterator[Any]:
    """Yield from ``items`` until the pacer stops; then end the resource instead of failing the run."""
    if pacer.stopped is not None:
        log.warning("meta_ads %s skipped: pacer already stopped (%s)", name, pacer.stopped.detail)
        return
    try:
        yield from items
    except PacerStop as stop:
        log.warning("meta_ads %s ended early: %s", name, stop.detail)


def _entity_resource(
    name: str, accounts: Mapping[str, Any], pacer: MetaPacer, page_size: int, states: Sequence[str] | None
) -> DltResource:
    """One entity list, replaced whole per account. Meta's lists leave archived and deleted objects out, so a
    row merged on its id alone would keep the last status it had (``ACTIVE``) for ever after its removal.

    An account's list is yielded only once every page is in: a pacer stop part way leaves the account's
    earlier list as it was. An account that lists nothing has its list cleared: unlike a report window, an
    empty list is an answer (nothing is left), and the list is a snapshot the next run writes again."""
    method_name, fields = ENTITY_RESOURCES[name]
    columns = sliced_columns(entity_columns(name))

    def rows() -> Iterator[list[dict[str, Any]]]:
        for account_id, account in accounts.items():
            listed: list[dict[str, Any]] = []
            for page in page_entities(getattr(account, method_name), fields, states, page_size):
                for row in page:
                    row.setdefault("account_id", account_id)
                    for field in ENTITY_TEXT_DEFAULTS[name]:
                        row[field] = str(row.get(field) or "")
                listed += page
            if not listed:
                log.warning("meta_ads %s: account %s lists none; its list is cleared", name, account_id)
            yield listed or [clearing_row(columns, {"account_id": account_id})]

    resource = dlt.resource(
        lambda: _paced(pacer, name, rows()),
        name=name,
        write_disposition=MERGE_DISPOSITION,
        primary_key="id",
        merge_key="account_id",
        columns=columns,
    )
    # ClickHouse needs the primary key (id, from the merge) to lead the sorting key.
    return clickhouse_adapter(resource, sort=["id"])


def _decimal(value: Any) -> Decimal:
    return Decimal(str(value)) if value not in (None, "") else Decimal(0)


def _int(value: Any) -> int:
    return int(value) if value not in (None, "") else 0


def _float(value: Any) -> float:
    return float(value) if value not in (None, "") else 0.0


def _text(value: Any) -> str:
    """A non-nullable text column: a missing or null value is "", never the string "None"."""
    return "" if value is None else str(value)


def shape_insight(
    level: InsightsLevel,
    account_id: str,
    currency: str,
    item: Mapping[str, Any],
    breakdown: str | None = None,
) -> dict[str, Any]:
    row: dict[str, Any] = {
        "source": SOURCE_NAME,
        "report": breakdown or LEVEL_REPORT[level],
        "level": level,
        "account_id": account_id,
        "currency": currency,
        "date": date.fromisoformat(str(item["date_start"])),
        "campaign_id": _text(item.get("campaign_id")),
        "campaign_name": _text(item.get("campaign_name")),
    }
    if level == "ad":
        for name in ("adset_id", "adset_name", "ad_id", "ad_name"):
            row[name] = _text(item.get(name))
    for name in BREAKDOWNS[breakdown] if breakdown else ():
        row[name] = _text(item.get(name))
    row.update(
        {
            "impressions": _int(item.get("impressions")),
            "clicks": _int(item.get("clicks")),
            "reach": _int(item.get("reach")),
            "spend": _decimal(item.get("spend")),
            "frequency": _float(item.get("frequency")),
            "ctr": _float(item.get("ctr")),
            "cpc": _float(item.get("cpc")),
            "cpm": _float(item.get("cpm")),
            "actions": json.dumps(item.get("actions") or [], separators=(",", ":")),
            "action_values": json.dumps(item.get("action_values") or [], separators=(",", ":")),
        }
    )
    return row


def insights_params(
    level: InsightsLevel, day: date, page_size: int, breakdown: str | None = None
) -> dict[str, Any]:
    params: dict[str, Any] = {
        "level": level,
        "fields": list(INSIGHT_FIELDS),
        "time_range": {"since": day.isoformat(), "until": day.isoformat()},
        "time_increment": 1,
        "action_attribution_windows": list(ACTION_ATTRIBUTION_WINDOWS),
        "limit": page_size,
    }
    if breakdown:
        params["breakdowns"] = list(BREAKDOWNS[breakdown])
    # Every status by name: without one Meta answers for live objects only (settings.CAMPAIGN_STATUSES).
    if level == "ad":
        params["filtering"] = [
            {"field": "adset.effective_status", "operator": "IN", "value": list(AD_LEVEL_ADSET_STATUSES)},
            {"field": "ad.effective_status", "operator": "IN", "value": list(AD_STATUSES)},
        ]
    else:
        params["filtering"] = [
            {"field": "campaign.effective_status", "operator": "IN", "value": list(CAMPAIGN_STATUSES)}
        ]
    return params


def _insights_resource(
    level: InsightsLevel,
    accounts: Mapping[str, Any],
    currencies: Mapping[str, str],
    pacer: MetaPacer,
    window: Window,
    page_size: int,
    polling: JobPolling,
    sleep: Callable[[float], None],
    breakdown: str | None = None,
) -> DltResource:
    name = f"insights_{breakdown or LEVEL_REPORT[level]}"
    merge_key = insights_merge_key(level)
    columns = sliced_columns(insights_columns(level, breakdown))

    def fetches() -> Iterator[Fetched]:
        for account_id, account in accounts.items():
            for day in window:
                # One async job per day; a day is yielded only once fully fetched, so a pacer stop in the
                # middle of a day leaves that day as it was in the warehouse.
                params = insights_params(level, day, page_size, breakdown)
                job = account.get_insights(params=params, is_async=True)
                job = wait_for_job(job, polling, sleep)
                day_rows = [
                    shape_insight(level, account_id, currencies[account_id], export(item), breakdown)
                    for item in job.get_result(params={"limit": page_size})
                ]
                yield Fetched({"account_id": account_id}, (day,), day_rows)

    resource = dlt.resource(
        # A fetched day that came back empty is cleared from its (account, day) slice (omw.sources.slices).
        lambda: replace_slices(_paced(pacer, name, fetches()), merge_key, columns),
        name=name,
        write_disposition=MERGE_DISPOSITION,
        merge_key=list(merge_key),
        columns=columns,
    )
    return clickhouse_adapter(resource, sort=insights_sort_key(level, breakdown))


def _sync_windows_resource(
    account_ids: Sequence[str], window: Window, mode: SyncMode, levels: Sequence[str]
) -> DltResource:
    def rows() -> Iterator[dict[str, Any]]:
        loaded_at = datetime.now(tz=UTC)
        for account_id in account_ids:
            yield {
                "account_id": account_id,
                "mode": mode,
                "levels": ",".join(levels),
                "window_start": window.start,
                "window_end": window.end,
                "loaded_at": loaded_at,
            }

    resource = dlt.resource(
        rows,
        name="sync_windows",
        write_disposition="append",
        columns={
            "account_id": column("text"),
            "mode": column("text"),
            "levels": column("text"),
            "window_start": column("date"),
            "window_end": column("date"),
            "loaded_at": column("timestamp"),
        },
    )
    return clickhouse_adapter(resource, sort=["account_id", "window_start"])


def account_timezone(name: Any) -> tzinfo:
    """The ad account's reporting time zone from its ``timezone_name`` (IANA); UTC when Meta sends none."""
    if not name:
        return UTC
    try:
        return ZoneInfo(str(name))
    except (ZoneInfoNotFoundError, ValueError) as error:
        raise ValueError(f"meta_ads: unknown ad account timezone_name {name!r}") from error


def account_settings(account: Any, with_timezone: bool = False) -> tuple[str, tzinfo]:
    """The account's currency and, with ``with_timezone`` (leads), its time zone: from the object if it
    carries them, else one small API call. Meta reports insights in the account's day already; leads
    come as UTC instants and are dated in that same day. Without ``with_timezone`` the zone is UTC."""
    fields = ["currency", "timezone_name"] if with_timezone else ["currency"]
    data = (
        export(account)
        if hasattr(account, "export_all_data")
        else dict(account)
        if isinstance(account, dict)
        else {}
    )
    if not all(data.get(field) for field in fields):
        data = {**data, **export(account.api_get(fields=fields))}
    timezone = account_timezone(data.get("timezone_name")) if with_timezone else UTC
    return str(data.get("currency") or ""), timezone


def decision_facts(account: Any) -> AccountFacts:
    """What the decision data needs of an account: one small API call."""
    data = export(account.api_get(fields=["currency", "timezone_name", "created_time"]))
    timezone = account_timezone(data.get("timezone_name"))
    return AccountFacts(
        str(data.get("currency") or ""), timezone, created_day(data.get("created_time"), timezone)
    )


@dlt.source(name=SOURCE_NAME, max_table_nesting=0)
def meta_ads(
    account_ids: Sequence[str] = dlt.config.value,
    access_token: str | None = dlt.secrets.value,
    mode: SyncMode = "daily",
    window: Window | None = None,
    levels: Sequence[InsightsLevel] = ("campaign",),
    breakdowns: Sequence[str] = (),
    entities: Sequence[str] = tuple(ENTITY_RESOURCES),
    entity_states: Sequence[str] | None = None,
    pacer: MetaPacer | None = None,
    api_version: str | None = None,
    page_size: int = 100,
    polling: JobPolling = DEFAULT_POLLING,
    sleep: Callable[[float], None] | None = None,
    accounts: Mapping[str, Any] | None = None,
    today: date | None = None,
    leads: bool = False,
    lead_fetcher: LeadFetcher = sdk_lead_fetcher,
    session: requests.Session | None = None,
    events: Mapping[str, str] | None = None,
    decision_days: Mapping[str, Sequence[date]] | None = None,
) -> Iterator[DltResource]:
    """Meta Ads entities and insights for ``window`` (default: the cadence's trailing window).

    ``account_ids`` without the ``act_`` prefix. ``levels``: ``campaign`` (default) and/or ``ad`` (live ad
    sets only). ``breakdowns``: campaign-level presets (``age_gender``, ``countries``, ``placements``), each
    its own table. ``leads`` also pulls the lead-ads submissions per ad (needs ``leads_retrieval``).
    ``accounts`` injects SDK-like account objects for tests; otherwise each account is connected through
    a session wrapped by ``pacer``. ``session`` replaces the HTTP session under the SDK (fixture mode): it
    is paced once and shared by every account. ``events`` (account id -> one action type) adds the decision
    data (``decision.py``) of those accounts for the window, or for the ``decision_days`` of each account.
    """
    import time

    pacer = pacer or MetaPacer()
    sleep = sleep or time.sleep
    account_ids = id_list(account_ids)
    if not account_ids:
        raise ValueError("meta_ads needs at least one account id (sources.meta_ads.account_ids)")
    unknown_levels = set(levels) - set(LEVEL_KEYS)
    if unknown_levels:
        raise ValueError(
            f"unknown insights levels {sorted(unknown_levels)}; choose from {sorted(LEVEL_KEYS)}"
        )
    unknown_breakdowns = set(breakdowns) - set(BREAKDOWNS)
    if unknown_breakdowns:
        raise ValueError(f"unknown breakdowns {sorted(unknown_breakdowns)}; choose from {sorted(BREAKDOWNS)}")
    unknown_entities = set(entities) - set(ENTITY_RESOURCES)
    if unknown_entities:
        raise ValueError(
            f"unknown entities {sorted(unknown_entities)}; choose from {sorted(ENTITY_RESOURCES)}"
        )
    # A level or breakdown repeated on the command line (``--level campaign --level campaign``) must be
    # pulled once, not yielded as two dlt resources of the same name (dlt rejects that at build time).
    levels = list(dict.fromkeys(levels))
    breakdowns = list(dict.fromkeys(breakdowns))
    if accounts is None:
        if not access_token:
            raise ValueError("meta_ads needs access_token (sources.meta_ads.access_token)")
        paced = paced_session(pacer, access_token, session=session) if session is not None else None
        accounts = {
            account_id.removeprefix("act_"): connect(
                account_id, access_token, pacer, api_version, session=paced
            )
            for account_id in account_ids
        }
    window = window or cadence_window(mode, today or cadence_today(mode))
    settings = {account_id: account_settings(account, leads) for account_id, account in accounts.items()}
    currencies = {account_id: currency for account_id, (currency, _) in settings.items()}
    timezones = {account_id: timezone for account_id, (_, timezone) in settings.items()}

    for name in entities:
        yield _entity_resource(name, accounts, pacer, page_size, entity_states)
    for level in levels:
        yield _insights_resource(level, accounts, currencies, pacer, window, page_size, polling, sleep)
    for breakdown in breakdowns:
        yield _insights_resource(
            "campaign", accounts, currencies, pacer, window, page_size, polling, sleep, breakdown
        )
    if leads:
        yield leads_resource(
            accounts, page_size, lambda name, items: _paced(pacer, name, items), lead_fetcher, timezones
        )
    chosen = decision_events(events, account_ids)
    if chosen:
        yield from decision_resources(
            accounts,
            {account_id: decision_facts(accounts[account_id]) for account_id in chosen},
            chosen,
            window if decision_days is None else decision_days,
            pacer,
            page_size,
            polling,
            sleep,
        )
    logged = [*levels, *breakdowns, *(["leads"] if leads else []), *(["decision"] if chosen else [])]
    yield _sync_windows_resource(list(accounts), window, mode, logged)
