"""Decision data for Meta: one row per account and day that holds the whole pull of that day: the account's
total, every campaign and every ad, for one chosen conversion event (docs/design/ads-decision-data.md).

The reports in ``source.py`` answer questions. This data decides whether an ad is paused, so what is missing
must never read as zero:

- everything one pull returned is one row, so a day is stored whole or not at all;
- the pull is checked here, before it is written: every number readable, no ad twice, and the ads, the
  campaigns and the account's own total in agreement;
- a pull that fails any of it, or that breaks off once it has read an answer, writes its row too, with
  ``whole`` false and no numbers: it takes the place of an earlier pull that may no longer be true.
"""

from __future__ import annotations

import json
import logging
from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta, tzinfo
from decimal import Decimal, InvalidOperation
from typing import Any, Literal
from uuid import uuid4

import dlt
from dlt.common.schema.typing import TColumnSchema
from facebook_business.exceptions import FacebookRequestError

from omw.pacing import PacerStop
from omw.sources.ids import id_list
from omw.sources.meta_ads.helpers import InsightsJobError, JobPolling, export, wait_for_job
from omw.sources.meta_ads.settings import AD_STATUSES, CAMPAIGN_STATUSES
from omw.sources.search_console.grains import column

log = logging.getLogger(__name__)

Grain = Literal["account", "campaign", "ad"]
GRAINS: tuple[Grain, ...] = ("account", "campaign", "ad")
DECISION_TABLE = "decision_days"
SOURCE = "meta_ads"

CLICK_WINDOW, VIEW_WINDOW = "7d_click", "1d_view"
"""Asked for and read by name. ``value`` follows each ad set's own attribution setting, so it is not one
measure across an account."""

IDS: dict[Grain, tuple[str, ...]] = {
    "account": (),
    "campaign": ("campaign_id",),
    "ad": ("campaign_id", "adset_id", "ad_id"),
}
SPEND_DECIMALS = 9
"""The scale of ``spend`` in the warehouse (dlt's default decimal)."""
MAX_PAGES, MAX_ROWS = 2_000, 200_000
"""Of one report. No account has that many ads on a day; an answer that goes on is not one."""


class UnreadableAnswerError(ValueError):
    """Meta's answer for a day cannot be read as whole, exact numbers."""


@dataclass(frozen=True)
class Measures:
    spend: Decimal = Decimal(0)
    impressions: int = 0
    link_clicks: int = 0
    conversions_click: int = 0
    conversions_view: int = 0

    def __add__(self, other: Measures) -> Measures:
        return Measures(*(getattr(self, name) + getattr(other, name) for name in MEASURES))


MEASURES = ("spend", "impressions", "link_clicks", "conversions_click", "conversions_view")


@dataclass(frozen=True)
class DecisionAccount:
    """An account as Meta describes it, and the one action type counted as its conversion."""

    account_id: str
    event: str
    api: Any
    """The SDK's ``AdAccount``."""
    currency: str
    timezone: tzinfo
    timezone_name: str
    created: date | None
    """The day the account was made, in its own zone. Every day before it is known to hold nothing."""

    def last_whole_day(self, now: datetime) -> date:
        return last_whole_day(self.timezone, now)


def last_whole_day(timezone: tzinfo, now: datetime) -> date:
    """The newest day that is over in ``timezone``."""
    return now.astimezone(timezone).date() - timedelta(days=1)


def decision_params(grain: Grain, day: date, page_size: int) -> dict[str, Any]:
    """One day at one grain. Every status is named at the two lower grains, whatever the parent's status: an
    ad of a paused ad set has spent money too. ``action_report_time`` is left out because Meta ignores it
    since 2025-06-10: a click on Meta counts on the day of the impression, a conversion elsewhere on the day
    it happened."""
    params: dict[str, Any] = {
        "level": grain,
        "fields": [
            "account_id",
            *IDS[grain],
            "date_start",
            "date_stop",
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


def report_rows(
    api: Any, run_id: str, page_size: int, received: Callable[[list[dict[str, Any]]], None]
) -> list[dict[str, Any]]:
    """Every row of a finished report. The SDK's own cursor ends at an empty page even when Meta says that
    more follows (which it may: https://developers.facebook.com/docs/graph-api/results/), so the pages are
    followed here until none is announced. ``received`` is told of every page as it comes: what it says is
    known even if the next one never arrives."""
    rows: list[dict[str, Any]] = []
    after, seen = "", set[str]()
    for _ in range(MAX_PAGES):
        params = {"limit": page_size, **({"after": after} if after else {})}
        body = api.call("GET", (run_id, "insights"), params=params).json()
        page = body.get("data") if isinstance(body, dict) else None
        if not isinstance(page, list) or not all(isinstance(row, dict) for row in page):
            raise UnreadableAnswerError("a page has no list of rows")
        received(page)
        rows += page
        if len(rows) > MAX_ROWS:
            break
        paging = body.get("paging") or {}
        if not paging.get("next"):
            return rows
        after = str((paging.get("cursors") or {}).get("after") or "")
        if not after or after in seen:
            raise UnreadableAnswerError("the next page cannot be asked for")
        seen.add(after)
    raise UnreadableAnswerError(f"the report does not end within {MAX_PAGES} pages and {MAX_ROWS} rows")


def shows_delivery(rows: Iterable[Mapping[str, Any]]) -> bool:
    """Something was shown or paid for, as far as these rows can be read at all."""
    for row in rows:
        for name in ("spend", "impressions"):
            try:
                if _number(row, name) > 0:
                    return True
            except UnreadableAnswerError:
                continue
    return False


def _number(item: Mapping[str, Any], name: str) -> Decimal:
    """A number that is there. A blank one is no zero."""
    value = item.get(name)
    if isinstance(value, bool) or not isinstance(value, (str, int, float, Decimal)):
        raise UnreadableAnswerError(f"{name} is {value!r}")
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


def _spend(item: Mapping[str, Any]) -> Decimal:
    number = _number(item, "spend")
    if number != round(number, SPEND_DECIMALS):
        raise UnreadableAnswerError(f"spend is {number}, finer than the warehouse can hold")
    return number


def _action(item: Mapping[str, Any], kind: str) -> Mapping[str, Any] | None:
    actions = item.get("actions", [])
    if not isinstance(actions, list) or not all(isinstance(a, Mapping) for a in actions):
        raise UnreadableAnswerError("actions is not a list")
    if not all(isinstance(a.get("action_type"), str) and a["action_type"].strip() for a in actions):
        raise UnreadableAnswerError("an action does not say what it is")
    found = [a for a in actions if a.get("action_type") == kind]
    if len(found) > 1:
        raise UnreadableAnswerError(f"{kind} is listed {len(found)} times")
    return found[0] if found else None


def conversions(item: Mapping[str, Any], event: str) -> tuple[int, int]:
    """The chosen event's conversions after a click (7 days) and after a view (1 day). One event is counted,
    never a sum of several: two rules on one page would count each lead twice. A window Meta leaves out
    beside the other one had none; an action with neither says nothing that can be used."""
    action = _action(item, event)
    if action is None:
        return 0, 0
    if CLICK_WINDOW not in action and VIEW_WINDOW not in action:
        raise UnreadableAnswerError(f"{event} came without its {CLICK_WINDOW} and {VIEW_WINDOW} parts")
    clicked, viewed = (_count(action, w) if w in action else 0 for w in (CLICK_WINDOW, VIEW_WINDOW))
    return clicked, viewed


def read_measures(item: Mapping[str, Any], event: str) -> Measures:
    """Spend and impressions are in every row. ``inline_link_clicks`` is left out when there are none, and it
    may also have got lost: then the ``link_click`` action of the same row says how many there were. Too few
    clicks would stop a good ad as a dead one."""
    if "inline_link_clicks" in item:
        clicks = _count(item, "inline_link_clicks")
    else:
        clicks = max(conversions(item, "link_click")) if _action(item, "link_click") else 0
    return Measures(_spend(item), _count(item, "impressions"), clicks, *conversions(item, event))


def _actions_are_there(rows: Sequence[Mapping[str, Any]], measures: Iterable[Measures]) -> None:
    """Link clicks are among the actions too. A report with link clicks and without that action has lost the
    field ``actions``, and the conversions with it. In a single row the two may differ, because their windows
    do; a single row that lost its conversions does not add up to its campaign."""
    if any(m.link_clicks for m in measures) and not any(_action(item, "link_click") for item in rows):
        raise UnreadableAnswerError("the report has link clicks and no actions")


def _read(
    grain: Grain, account_id: str, day: date, event: str, rows: Sequence[Mapping[str, Any]]
) -> dict[tuple[str, ...], Measures]:
    """The rows of one report by their ids, each one checked to be of this account and this day."""
    found: dict[tuple[str, ...], Measures] = {}
    names: set[str] = set()
    for item in rows:
        if str(item.get("account_id") or "") != account_id:
            raise UnreadableAnswerError(f"a row is of account {item.get('account_id')!r}")
        dates = item.get("date_start"), item.get("date_stop")
        if dates != (day.isoformat(), day.isoformat()):
            raise UnreadableAnswerError(f"a row is dated {dates[0]!r} to {dates[1]!r}")
        ids = tuple(str(item.get(name) or "") for name in IDS[grain])
        if not all(ids):
            raise UnreadableAnswerError("a row has no id")
        own = ids[-1] if ids else account_id
        if own in names:  # over the whole pull: one ad in two campaigns is one ad twice
            raise UnreadableAnswerError(f"{own} has two rows")
        names.add(own)
        found[ids] = read_measures(item, event)
    _actions_are_there(rows, found.values())
    return found


def _agree(total: Measures, parts: Measures) -> bool:
    """Spend, impressions and link clicks within 1% or one unit; both kinds of conversions exactly, each on
    its own, because one lost after a view and one gained after a click would cancel out."""
    return (
        total.conversions_click == parts.conversions_click
        and total.conversions_view == parts.conversions_view
        and all(
            abs(getattr(total, n) - getattr(parts, n)) <= max(Decimal(1), Decimal(getattr(total, n)) / 100)
            for n in ("spend", "impressions", "link_clicks")
        )
    )


def _sum(rows: Iterable[Measures]) -> Measures:
    return sum(rows, Measures())


@dataclass(frozen=True)
class WholeDay:
    total: Measures
    campaigns: Mapping[tuple[str, ...], Measures]
    ads: Mapping[tuple[str, ...], Measures]

    @property
    def delivered(self) -> bool:
        return self.total != Measures()


def whole_day(
    account_id: str, day: date, event: str, answers: Mapping[Grain, Sequence[Mapping[str, Any]]]
) -> WholeDay:
    """The three reports of one day as one, or ``UnreadableAnswerError`` with what is wrong with them."""
    read: dict[Grain, dict[tuple[str, ...], Measures]] = {}
    for grain in GRAINS:
        try:
            read[grain] = _read(grain, account_id, day, event, answers[grain])
        except UnreadableAnswerError as error:
            raise UnreadableAnswerError(f"{grain}: {error}") from None
    total = _sum(read["account"].values())
    campaigns, ads = read["campaign"], read["ad"]
    # What is below needs what is above it, however small: the tolerances compare numbers, not their absence.
    if campaigns and not read["account"]:
        raise UnreadableAnswerError("there are campaigns and no account total")
    stray = sorted({ids[0] for ids in ads} - {ids[0] for ids in campaigns})
    if stray:
        raise UnreadableAnswerError(f"there are ads of campaign {stray[0]} and no campaign {stray[0]}")
    if not _agree(total, _sum(campaigns.values())):
        raise UnreadableAnswerError("the campaigns do not add up to the account")
    for (campaign,), own in sorted(campaigns.items()):
        if not _agree(own, _sum(m for ids, m in ads.items() if ids[0] == campaign)):
            raise UnreadableAnswerError(f"the ads of campaign {campaign} do not add up to it")
    return WholeDay(total, campaigns, ads)


def _failure(error: Exception) -> str:
    """What broke a pull, without the text of the exception: a connection error quotes the request's address,
    and the access token is in it."""
    if isinstance(error, FacebookRequestError):
        return f"Meta refused with error {error.api_error_code()} (HTTP {error.http_status()})"
    if isinstance(error, InsightsJobError):
        return str(error)
    return f"the pull broke off with {type(error).__name__}"


@dataclass(frozen=True)
class Known:
    """What was known of a day before a pull, and is stored with it again."""

    delivered: bool = False
    """A pull, a broken one included, or the campaigns report has shown impressions or spend."""
    empty_accepted: bool = False
    """Somebody looked at Meta and found the day empty now all the same. Delivery seen later ends it."""


@dataclass(frozen=True)
class DayPull:
    record: dict[str, Any]
    account_failed: bool = False
    """The failure was not about this day: the account's other days would fail the same way."""

    @property
    def key(self) -> tuple[str, date]:
        return self.record["account_id"], self.record["date"]


def pull_day(
    account: DecisionAccount,
    day: date,
    known: Known,
    page_size: int,
    polling: JobPolling,
    sleep: Callable[[float], None],
    now: Callable[[], datetime],
) -> DayPull | None:
    """One pull of one day as the row to store. A day that is known to have delivered is not believed to be
    empty. ``None``: the pacer stopped the pull before it had read anything, so nothing is known that was not
    known before."""
    started = now()
    answers: dict[Grain, list[dict[str, Any]]] = {}
    found: WholeDay | None = None
    problem, account_failed = "", False
    delivered: list[bool] = []

    def received(page: list[dict[str, Any]]) -> None:
        delivered.append(shows_delivery(page))

    try:
        for grain in GRAINS:
            job = account.api.get_insights(params=decision_params(grain, day, page_size), is_async=True)
            job = wait_for_job(job, polling, sleep)
            answers[grain] = report_rows(account.api.get_api(), job["id"], page_size, received)
        found = whole_day(account.account_id, day, account.event, answers)
        if known.delivered and not known.empty_accepted and not found.delivered:
            found, problem = None, "Meta answers that nothing was delivered, and it was reported before"
    except PacerStop as stop:
        if not delivered:
            return None
        problem = f"the pull was stopped: {stop.detail}"
    except UnreadableAnswerError as error:
        problem = str(error)
    except Exception as error:  # noqa: BLE001 - whatever broke the pull, the day must not keep an older answer
        problem, account_failed = _failure(error), not isinstance(error, InsightsJobError)
    if problem:
        log.error("meta_ads decision data for %s on %s: %s", account.account_id, day, problem)
    seen = Known(known.delivered or any(delivered), known.empty_accepted and not any(delivered))
    return DayPull(_record(account, day, started, found, problem, seen), account_failed)


def _packed(rows: Mapping[tuple[str, ...], Measures]) -> str:
    """The rows as one JSON text the views unfold: ids, then the measures in the order of ``MEASURES``."""
    return json.dumps(
        [
            [*ids, format(m.spend, "f"), *(getattr(m, name) for name in MEASURES[1:])]
            for ids, m in sorted(rows.items())
        ],
        separators=(",", ":"),
    )


def _record(
    account: DecisionAccount,
    day: date,
    started: datetime,
    found: WholeDay | None,
    problem: str,
    known: Known,
) -> dict[str, Any]:
    held = found or WholeDay(Measures(), {}, {})
    return {
        "source": SOURCE,
        "report": DECISION_TABLE,
        "account_id": account.account_id,
        "date": day,
        "event": account.event,
        "currency": account.currency,
        "timezone": account.timezone_name,
        "account_created": account.created or date(1970, 1, 1),
        "pull_id": uuid4().hex,
        "pulled_at": started,
        "whole": found is not None,
        "problem": problem,
        "delivery_seen": known.delivered,
        "empty_accepted": known.empty_accepted,
        **{name: getattr(held.total, name) for name in MEASURES},
        "campaign_rows": len(held.campaigns),
        "ad_rows": len(held.ads),
        "campaigns": _packed(held.campaigns),
        "ads": _packed(held.ads),
    }


def day_columns() -> dict[str, TColumnSchema]:
    text = ("source", "report", "account_id", "event", "currency", "timezone", "pull_id", "problem")
    return {
        **{name: column("text") for name in (*text, "campaigns", "ads")},
        "date": column("date"),
        "account_created": column("date"),
        "pulled_at": column("timestamp"),
        "whole": column("bool"),
        "delivery_seen": column("bool"),
        "empty_accepted": column("bool"),
        **{name: column("decimal" if name == "spend" else "bigint") for name in MEASURES},
        "campaign_rows": column("bigint"),
        "ad_rows": column("bigint"),
    }


def created_day(value: Any, timezone: tzinfo) -> date | None:
    """The day in ``timezone`` of an account's ``created_time``; ``None`` when Meta sent nothing readable."""
    if not value:
        return None
    try:
        made = value if isinstance(value, datetime) else datetime.fromisoformat(str(value))
    except ValueError:
        return None
    return (made if made.utcoffset() is not None else made.replace(tzinfo=UTC)).astimezone(timezone).date()


def describe_account(
    account_id: str, event: str, api: Any, timezone_of: Callable[[Any], tzinfo]
) -> DecisionAccount:
    """What the decision data needs of an account: one small API call. Without its own time zone nobody can
    say which of its days are over, and without its currency what a number is worth, so both must be there."""
    data = export(api.api_get(fields=["account_id", "currency", "timezone_name", "created_time"]))
    if str(data.get("account_id") or "") != account_id:
        raise ValueError(f"meta_ads: asked for account {account_id}, got {data.get('account_id')!r}")
    for name in ("currency", "timezone_name"):
        if not data.get(name):
            raise ValueError(f"meta_ads: account {account_id} came without its {name}")
    timezone = timezone_of(data["timezone_name"])
    return DecisionAccount(
        account_id,
        event,
        api,
        str(data["currency"]),
        timezone,
        str(data["timezone_name"]),
        created_day(data.get("created_time"), timezone),
    )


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


def configured_events() -> dict[str, str]:
    """``decision_events`` from the configuration, for the loader and the check alike."""
    events = dlt.config.get("sources.meta_ads.decision_events", dict)
    return decision_events(events, id_list(dlt.config["sources.meta_ads.account_ids"])) if events else {}
