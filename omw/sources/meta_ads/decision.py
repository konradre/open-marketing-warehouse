"""Decision data for Meta: per day, one pull of the account's own total, every campaign and every ad, for
one chosen conversion event (docs/design/ads-decision-data.md).

The reports in ``source.py`` answer questions. This data decides whether an ad is paused, so a missing row
must never read as zero:

- one *pull* per (account, day) reads the three grains one after the other and stamps every row with its
  ``pull_id``;
- the day's record holds the account's total and how many rows each grain returned, so the views recompute
  from the stored rows whether the day is whole (``sql/20_meta_ads_marts_decision.sql``);
- a day that is not over in the account's time zone is not pulled;
- an answer that cannot be read exactly (a fractional conversion, an attribution window Meta did not send)
  is recorded as the day's ``problem`` and none of its rows is used.
"""

from __future__ import annotations

import logging
from collections.abc import Callable, Iterable, Iterator, Mapping
from dataclasses import dataclass, field
from datetime import UTC, date, datetime, timedelta, tzinfo
from decimal import Decimal, InvalidOperation
from typing import Any, Literal
from uuid import uuid4

import dlt
from dlt.common.schema.typing import TColumnSchema, TMergeDispositionDict
from dlt.destinations.adapters import clickhouse_adapter
from dlt.extract import DltResource

from omw.pacing import MetaPacer, PacerStop
from omw.sources.meta_ads.helpers import JobPolling, export, wait_for_job
from omw.sources.meta_ads.settings import AD_STATUSES, CAMPAIGN_STATUSES
from omw.sources.search_console.grains import column
from omw.sources.slices import Fetched, replace_slices, sliced_columns
from omw.sources.windows import Window

log = logging.getLogger(__name__)


def _utc_now() -> datetime:
    return datetime.now(tz=UTC)


Grain = Literal["account", "campaign", "ad"]
GRAINS: tuple[Grain, ...] = ("account", "campaign", "ad")
DECISION_RESOURCES = ("decision_campaigns", "decision_ads", "decision_days")
MERGE_KEY = ("account_id", "date")
MERGE: TMergeDispositionDict = {"disposition": "merge", "strategy": "delete-insert"}

CLICK_WINDOW, VIEW_WINDOW = "7d_click", "1d_view"
"""Asked for and read by name. ``value`` follows each ad set's own attribution setting, so it is not one
measure across an account. Meta gives a conversion to the click or to the view, never to both, so the two
add up."""

MEASURES = ("spend", "impressions", "link_clicks", "conversions_click", "conversions_view")
FIELDS: dict[Grain, tuple[str, ...]] = {
    "account": (),
    "campaign": ("campaign_id",),
    "ad": ("campaign_id", "adset_id", "ad_id"),
}


class UnreadableAnswerError(ValueError):
    """Meta's answer for a day cannot be read as whole, exact numbers."""


def decision_params(grain: Grain, day: date, page_size: int) -> dict[str, Any]:
    """One day at one grain. Every status is named at the two lower grains, whatever the parent's status: an
    ad of a paused ad set has spent money too. ``action_report_time`` is left out because Meta ignores it
    since 2025-06-10: a click on Meta counts on the day of the impression, a conversion elsewhere on the day
    it happened."""
    params: dict[str, Any] = {
        "level": grain,
        "fields": [
            "account_id",
            *FIELDS[grain],
            "date_start",
            "spend",
            "impressions",
            "inline_link_clicks",
            "actions",
        ],
        "time_range": {"since": day.isoformat(), "until": day.isoformat()},
        "time_increment": 1,
        "action_attribution_windows": [CLICK_WINDOW, VIEW_WINDOW],
        "limit": page_size,
    }
    statuses = {"campaign": CAMPAIGN_STATUSES, "ad": AD_STATUSES}
    if grain in statuses:
        params["filtering"] = [
            {"field": f"{grain}.effective_status", "operator": "IN", "value": list(statuses[grain])}
        ]
    return params


def _number(item: Mapping[str, Any], name: str) -> Decimal:
    value = item.get(name)
    if value in (None, ""):
        return Decimal(0)
    try:
        number = Decimal(str(value))
    except InvalidOperation:
        raise UnreadableAnswerError(f"{name} is {value!r}") from None
    if not number.is_finite() or number < 0:
        raise UnreadableAnswerError(f"{name} is {value!r}")
    return number


def _count(item: Mapping[str, Any], name: str) -> int:
    number = _number(item, name)
    if number != number.to_integral_value():
        raise UnreadableAnswerError(f"{name} is {number}, not a whole number")
    return int(number)


def conversions(item: Mapping[str, Any], event: str) -> tuple[int, int]:
    """The chosen event's conversions after a click (7 days) and after a view (1 day). One event is counted,
    never a sum of several: two rules on one page would count each lead twice."""
    found = [a for a in item.get("actions") or [] if a.get("action_type") == event]
    if not found:
        return 0, 0
    if len(found) > 1:
        raise UnreadableAnswerError(f"{event} is listed {len(found)} times")
    (action,) = found
    if CLICK_WINDOW not in action and VIEW_WINDOW not in action and _number(action, "value") > 0:
        raise UnreadableAnswerError(f"{event} came without its {CLICK_WINDOW} and {VIEW_WINDOW} parts")
    return _count(action, CLICK_WINDOW), _count(action, VIEW_WINDOW)


def measures(item: Mapping[str, Any], event: str) -> dict[str, Any]:
    clicked, viewed = conversions(item, event)
    return {
        "spend": _number(item, "spend"),
        "impressions": _count(item, "impressions"),
        "link_clicks": _count(item, "inline_link_clicks"),
        "conversions_click": clicked,
        "conversions_view": viewed,
    }


@dataclass(frozen=True)
class AccountFacts:
    currency: str
    timezone: tzinfo
    created: date | None
    """The day the account was made, in its own zone. Every day before it is known to hold nothing."""


def last_whole_day(timezone: tzinfo, now: datetime) -> date:
    return now.astimezone(timezone).date() - timedelta(days=1)


@dataclass
class DayPull:
    account_id: str
    day: date
    record: dict[str, Any]
    campaigns: list[dict[str, Any]] = field(default_factory=list)
    ads: list[dict[str, Any]] = field(default_factory=list)


def pull_day(
    account: Any,
    account_id: str,
    facts: AccountFacts,
    event: str,
    day: date,
    page_size: int,
    polling: JobPolling,
    sleep: Callable[[float], None],
    now: Callable[[], datetime] = _utc_now,
) -> DayPull:
    pull_id, started = uuid4().hex, now()
    stamp = {"pull_id": pull_id, "account_id": account_id, "currency": facts.currency, "date": day}
    rows: dict[Grain, list[dict[str, Any]]] = {}
    problem = ""
    for grain in GRAINS:
        job = account.get_insights(params=decision_params(grain, day, page_size), is_async=True)
        job = wait_for_job(job, polling, sleep)
        answer = [export(item) for item in job.get_result(params={"limit": page_size})]
        try:
            rows[grain] = [_row(grain, stamp, item, event) for item in answer]
        except UnreadableAnswerError as error:
            problem = f"{grain}: {error}"
            break
    totals = rows.get("account", [])
    if not problem and len(totals) > 1:
        problem = f"account: {len(totals)} rows for one day"
    if problem:
        log.error("meta_ads decision data for %s on %s is not usable: %s", account_id, day, problem)
        rows, totals = {}, []
    total = totals[0] if totals else {}
    record = {
        **stamp,
        "event": event,
        "pulled_at": started,
        "account_created": facts.created or date(1970, 1, 1),
        "problem": problem,
        "campaign_rows": len(rows.get("campaign", [])),
        "ad_rows": len(rows.get("ad", [])),
        **{name: total.get(name, Decimal(0) if name == "spend" else 0) for name in MEASURES},
    }
    return DayPull(account_id, day, record, rows.get("campaign", []), rows.get("ad", []))


def _row(grain: Grain, stamp: Mapping[str, Any], item: Mapping[str, Any], event: str) -> dict[str, Any]:
    if str(item.get("date_start")) != stamp["date"].isoformat():
        raise UnreadableAnswerError(f"a row is dated {item.get('date_start')!r}")
    ids = {name: str(item.get(name) or "") for name in FIELDS[grain]}
    if not all(ids.values()):
        raise UnreadableAnswerError("a row has no id")
    return {**stamp, **ids, **measures(item, event)}


class Pulls:
    """The window's pulls, fetched once and read by the three resources in whatever order dlt asks for them. A
    pacer stop ends the sequence for all three, so a day is loaded with all of its rows or not at all."""

    def __init__(self, fetch: Iterable[DayPull], pacer: MetaPacer) -> None:
        self._fetch, self._pacer = iter(fetch), pacer
        self._done: list[DayPull] = []
        self._ended = False

    def __iter__(self) -> Iterator[DayPull]:
        at = 0
        while True:
            if at == len(self._done) and not self._advance():
                return
            yield self._done[at]
            at += 1

    def _advance(self) -> bool:
        if self._ended or self._pacer.stopped is not None:
            return False
        try:
            self._done.append(next(self._fetch))
            return True
        except StopIteration:
            self._ended = True
        except PacerStop as stop:
            log.warning("meta_ads decision data ended early: %s", stop.detail)
            self._ended = True
        return False


def _measure_columns() -> dict[str, TColumnSchema]:
    return {name: column("decimal" if name == "spend" else "bigint") for name in MEASURES}


def grain_columns(grain: Grain) -> dict[str, TColumnSchema]:
    ids = ("pull_id", "account_id", "currency", *FIELDS[grain])
    return sliced_columns({**{n: column("text") for n in ids}, "date": column("date"), **_measure_columns()})


def day_columns() -> dict[str, TColumnSchema]:
    return {
        **{name: column("text") for name in ("pull_id", "account_id", "currency", "event", "problem")},
        "date": column("date"),
        "pulled_at": column("timestamp"),
        "account_created": column("date"),
        "campaign_rows": column("bigint"),
        "ad_rows": column("bigint"),
        **_measure_columns(),
    }


def decision_resources(
    accounts: Mapping[str, Any],
    facts: Mapping[str, AccountFacts],
    events: Mapping[str, str],
    days: Mapping[str, Iterable[date]] | Window,
    pacer: MetaPacer,
    page_size: int,
    polling: JobPolling,
    sleep: Callable[[float], None],
    now: Callable[[], datetime] = _utc_now,
) -> Iterator[DltResource]:
    """The three resources, for every account of ``events``. ``days``: one window, or each account's days."""

    def fetch() -> Iterator[DayPull]:
        for account_id, event in events.items():
            wanted = days if isinstance(days, Window) else days.get(account_id, ())
            over = last_whole_day(facts[account_id].timezone, now())
            for day in wanted:
                if day <= over:
                    yield pull_day(
                        accounts[account_id],
                        account_id,
                        facts[account_id],
                        event,
                        day,
                        page_size,
                        polling,
                        sleep,
                        now,
                    )

    pulls = Pulls(fetch(), pacer)

    def sliced(grain: Grain) -> DltResource:
        columns = grain_columns(grain)

        def parts() -> Iterator[Fetched]:
            for pull in pulls:
                yield Fetched(
                    {"account_id": pull.account_id},
                    (pull.day,),
                    pull.ads if grain == "ad" else pull.campaigns,
                )

        def rows() -> Iterator[Any]:
            # An account that has not delivered yet has no rows: its tables, and so the views, must exist all
            # the same, because its whole days of zero are what a first launch is decided on.
            yield dlt.mark.materialize_table_schema()
            yield from replace_slices(parts(), MERGE_KEY, columns)

        resource = dlt.resource(
            rows,
            name=f"decision_{grain}s",
            write_disposition=MERGE,
            merge_key=list(MERGE_KEY),
            columns=columns,
        )
        return clickhouse_adapter(resource, sort=[*MERGE_KEY, *FIELDS[grain]])

    yield sliced("campaign")
    yield sliced("ad")
    yield clickhouse_adapter(
        dlt.resource(
            lambda: (pull.record for pull in pulls),
            name="decision_days",
            write_disposition=MERGE,
            merge_key=list(MERGE_KEY),
            columns=day_columns(),
        ),
        sort=list(MERGE_KEY),
    )


def created_day(value: Any, timezone: tzinfo) -> date | None:
    """The day in ``timezone`` of an account's ``created_time``; ``None`` when Meta sent nothing readable."""
    if not value:
        return None
    try:
        made = value if isinstance(value, datetime) else datetime.fromisoformat(str(value))
    except ValueError:
        return None
    return (made if made.utcoffset() is not None else made.replace(tzinfo=UTC)).astimezone(timezone).date()


def decision_events(configured: Any, account_ids: Iterable[str]) -> dict[str, str]:
    """``[sources.meta_ads.decision_events]``: account id -> the one action type counted as its conversion."""
    if not configured:
        return {}
    if not isinstance(configured, Mapping):
        raise ValueError("sources.meta_ads.decision_events must map an account id to one action type")
    events = {str(key).removeprefix("act_"): value for key, value in configured.items()}
    unknown = set(events) - {str(a).removeprefix("act_") for a in account_ids}
    if unknown:
        raise ValueError(f"decision_events names accounts that are not synced: {sorted(unknown)}")
    for account_id, event in events.items():
        if not isinstance(event, str) or not event.strip():
            raise ValueError(f"decision_events.{account_id} must be one action type")
    return {account_id: event.strip() for account_id, event in events.items()}
