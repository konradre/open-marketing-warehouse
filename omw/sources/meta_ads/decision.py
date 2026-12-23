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
import re
from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass
from datetime import date, datetime
from decimal import Decimal, InvalidOperation
from typing import Any, Literal
from uuid import uuid4

from dlt.common.schema.typing import TColumnSchema
from facebook_business.exceptions import FacebookRequestError

from omw.pacing import AnsweredStop, PacerStop
from omw.sources.meta_ads.decision_accounts import DecisionAccount
from omw.sources.meta_ads.helpers import FAILED_STATUSES, InsightsJobError, JobPolling, wait_for_job
from omw.sources.meta_ads.settings import AD_STATUSES, CAMPAIGN_STATUSES
from omw.sources.search_console.grains import column

log = logging.getLogger(__name__)

Grain = Literal["account", "campaign", "ad"]
GRAINS: tuple[Grain, ...] = ("account", "campaign", "ad")
DECISION_TABLE = "decision_days"
SOURCE = "meta_ads"

CLICK_WINDOW, VIEW_WINDOW = "7d_click", "1d_view"
LINK_WINDOW = "1d_click"
"""Asked for and read by name. ``value`` follows each ad set's own attribution setting, so it is not one
measure across an account. ``LINK_WINDOW`` is the window of ``inline_link_clicks``, asked for as its
witness."""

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
        "action_attribution_windows": [LINK_WINDOW, CLICK_WINDOW, VIEW_WINDOW],
        "limit": page_size,
    }
    statuses = {"campaign": CAMPAIGN_STATUSES, "ad": AD_STATUSES}
    if grain in statuses:
        params["filtering"] = [
            {"field": f"{grain}.effective_status", "operator": "IN", "value": list(statuses[grain])}
        ]
    return params


def report_rows(
    api: Any, run_id: str, page_size: int, received: Callable[[Sequence[Mapping[str, Any]]], None]
) -> list[dict[str, Any]]:
    """Every row of a finished report. The SDK's own cursor ends at an empty page even when Meta says that
    more follows (which it may: https://developers.facebook.com/docs/graph-api/results/), so the pages are
    followed here until none is announced. ``received`` is told of every page as it comes: what it says is
    known even if the next one never arrives."""
    rows: list[dict[str, Any]] = []
    after, seen = "", set[str]()
    for _ in range(MAX_PAGES):
        params = {"limit": page_size, **({"after": after} if after else {})}
        try:
            body = api.call("GET", (run_id, "insights"), params=params).json()
        except AnsweredStop as stop:
            # The answer was fine and the limit is close: what it says is known, and nothing more is asked.
            received(_answered(stop))
            raise
        page = body.get("data") if isinstance(body, dict) else None
        if not isinstance(page, list) or not all(isinstance(row, dict) for row in page):
            # What its readable rows say is known all the same: one may be the only word of a conversion.
            received([row for row in page if isinstance(row, dict)] if isinstance(page, list) else [])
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


def _answered(stop: AnsweredStop) -> list[Mapping[str, Any]]:
    try:
        body = stop.response.json()
    except ValueError:
        return []
    page = body.get("data") if isinstance(body, dict) else None
    return [row for row in page if isinstance(row, Mapping)] if isinstance(page, list) else []


def shows_delivery(rows: Iterable[Mapping[str, Any]], account_id: str, day: date, event: str) -> bool:
    """Something was shown, paid for, clicked or converted, as far as these rows are of this account and day.
    A row that is about something else says nothing about it.

    This looks for any one number above zero, and needs nothing else of the row to make sense: an answer that
    cannot be read as an exact count (an event with one of its windows missing, or with windows that
    contradict each other) still says that there was something. So a day is never called empty after an
    answer that named a conversion."""

    return any(
        _is_of(row, account_id, day)
        and (
            any(_above_zero(row.get(name)) for name in ("spend", "impressions", "inline_link_clicks"))
            or counted_action(row.get("actions"), event)
        )
        for row in rows
    )


def _above_zero(value: Any) -> bool:
    if isinstance(value, bool) or not isinstance(value, (str, int, float, Decimal)):
        return False
    try:
        number = Decimal(str(value))
    except InvalidOperation:
        return False
    return number.is_finite() and number > 0


def counted_action(actions: Any, event: str) -> bool:
    """One of these actions is the account's event or a link click, and one of its counts is above zero. An
    action's counts are ``value`` and its attribution windows (``is_count``); every other field says what the
    action was of (its type, its target, its device, an id) and counts nothing, whatever number it holds
    (developers.facebook.com/docs/marketing-api/reference/ads-action-stats). One rule for what a decision pull
    read and for what the report of the campaigns shows."""
    return any(
        isinstance(action, Mapping)
        and action.get("action_type") in (event, "link_click")
        and any(_above_zero(value) for name, value in action.items() if is_count(name))
        for action in (actions if isinstance(actions, list) else ())
    )


COUNT_FIELDS = frozenset({"value", "dda", "inline", "custom"})
_WINDOW = re.compile(
    r"\d+d_(click|view|ev)(_all_conversions|_first_conversion)?|\d+d_sequenced"
    r"|incrementality(_all_conversions|_first_conversion)?|skan_(click|view)(_(second|third)_postback)?"
)


def is_count(name: Any) -> bool:
    """The field of an action holds a count. Every numeric field of Meta's action statistics, as its reference
    lists them (Graph API v27.0): ``value``, ``dda``, ``inline``, ``custom``, the windows ``<n>d_click``,
    ``<n>d_view`` and ``<n>d_ev`` with their ``_all_conversions`` and ``_first_conversion`` forms,
    ``<n>d_sequenced`` and ``incrementality`` with the same two forms; and the SKAdNetwork windows of older
    versions. Named one by one: a field Meta adds counts nothing here until somebody says that it does, and
    the pulls of this source ask for three windows by name."""
    return isinstance(name, str) and (name in COUNT_FIELDS or _WINDOW.fullmatch(name) is not None)


def _is_of(row: Mapping[str, Any], account_id: str, day: date) -> bool:
    dates = row.get("date_start"), row.get("date_stop")
    return str(row.get("account_id") or "") == account_id and dates == (day.isoformat(), day.isoformat())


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
    if LINK_WINDOW in action and _count(action, LINK_WINDOW) > clicked:
        raise UnreadableAnswerError(f"{event} has more conversions within a day of a click than within seven")
    return clicked, viewed


def _link_clicks(item: Mapping[str, Any]) -> int:
    """``inline_link_clicks`` is left out when there are none, and it may also have got lost: then the
    ``link_click`` action of the same row, in the same window, says how many there were. Too few clicks would
    stop a good ad as a dead one."""
    if "inline_link_clicks" in item:
        return _count(item, "inline_link_clicks")
    action = _action(item, "link_click")
    if action is None:
        return 0
    if LINK_WINDOW not in action:
        raise UnreadableAnswerError(f"link clicks came without a number for their window ({LINK_WINDOW})")
    return _count(action, LINK_WINDOW)


def read_measures(item: Mapping[str, Any], event: str) -> Measures:
    """Spend and impressions are in every row."""
    return Measures(_spend(item), _count(item, "impressions"), _link_clicks(item), *conversions(item, event))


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
        if not _is_of(item, account_id, day):
            raise UnreadableAnswerError(
                f"a row is dated {item.get('date_start')!r} to {item.get('date_stop')!r}"
            )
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
        """At any of the three grains: ``whole_day`` refuses a total of nothing above parts that show
        something."""
        return any(m != Measures() for m in (self.total, *self.campaigns.values(), *self.ads.values()))

    @property
    def exact(self) -> bool:
        """Every total equals the rows below it to the unit: the account its campaigns, each campaign its
        ads. ``whole_day`` lets spend, impressions and link clicks differ a little (``_agree``); whoever
        decides on exact totals reads this, and such a day can be asked for again by name."""
        return self.total == _sum(self.campaigns.values()) and all(
            own == _sum(m for ids, m in self.ads.items() if ids[0] == campaign)
            for (campaign,), own in self.campaigns.items()
        )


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
    if total == Measures() and any(m != Measures() for m in campaigns.values()):
        raise UnreadableAnswerError("the account's total is nothing and a campaign shows delivery")
    for (campaign,), own in sorted(campaigns.items()):
        below = [m for ids, m in ads.items() if ids[0] == campaign]
        if not _agree(own, _sum(below)):
            raise UnreadableAnswerError(f"the ads of campaign {campaign} do not add up to it")
        if own == Measures() and any(m != Measures() for m in below):
            raise UnreadableAnswerError(
                f"campaign {campaign} shows nothing and one of its ads shows delivery"
            )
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
    page_size: int,
    polling: JobPolling,
    sleep: Callable[[float], None],
    now: Callable[[], datetime],
    confirmed: bool = False,
) -> DayPull | None:
    """One pull of one day as the row to store. ``None``: the pacer stopped the pull before it had read
    anything, so nothing is known that was not known before. A report that Meta says has failed is something
    read, also when that answer is the one the pacer stopped on.

    ``confirmed``: somebody looked at Meta and found the day empty; then an empty answer is believed,
    whatever was seen before. Whether an empty answer is believed otherwise is not decided here: the view
    holds it against every pull of the day and against what the report of the campaigns showed
    (``witness_record``)."""
    started = now()
    answers: dict[Grain, list[dict[str, Any]]] = {}
    found: WholeDay | None = None
    problem, account_failed = "", False
    delivered: list[bool] = []

    def received(page: Sequence[Mapping[str, Any]]) -> None:
        delivered.append(shows_delivery(page, account.account_id, day, account.event))

    try:
        for grain in GRAINS:
            job = account.api.get_insights(params=decision_params(grain, day, page_size), is_async=True)
            job = wait_for_job(job, polling, sleep)
            answers[grain] = report_rows(account.api.get_api(), job["id"], page_size, received)
        found = whole_day(account.account_id, day, account.event, answers)
        if not found.delivered and any(delivered):
            found, problem = None, "the answer adds up to nothing and one of its rows shows delivery"
    except PacerStop as stop:
        failed = _failed_report(stop)
        if not delivered and not failed:
            return None
        problem = failed or f"the pull was stopped: {stop.detail}"
    except UnreadableAnswerError as error:
        problem = str(error)
    except Exception as error:  # noqa: BLE001 - whatever broke the pull, the day must not keep an older answer
        problem, account_failed = _failure(error), not isinstance(error, InsightsJobError)
    if problem:
        log.error("meta_ads decision data for %s on %s: %s", account.account_id, day, problem)
    record = _record(account, day, found, problem, any(delivered))
    record |= {"pulled_at": started, "finished_at": now()}
    record["confirmed_empty"] = confirmed and found is not None and not found.delivered and not any(delivered)
    return DayPull(record, account_failed)


def _failed_report(stop: PacerStop) -> str:
    """The pacer stopped on an answer, and the answer is that a report has failed: then the day's last pull
    is known to have failed, like one that was not stopped."""
    if not isinstance(stop, AnsweredStop):
        return ""
    try:
        body = stop.response.json()
    except ValueError:
        return ""
    status = body.get("async_status") if isinstance(body, dict) else None
    return (
        f"a report ended with status {status!r}, and the pull was stopped"
        if status in FAILED_STATUSES
        else ""
    )


def witness_record(account_id: str, day: date, event: str, at: datetime) -> dict[str, Any]:
    """A row that is no pull: the ordinary report of the campaigns showed activity on this day. It is stored
    before that report is replaced, so the word of it is never lost. It never is the day's newest pull;
    it stands against every empty answer for the day that nobody confirmed. Once somebody looked at the day
    and a pull agreed, only a later pull that shows delivery speaks against that: a witness says what a report
    showed some time before it was written down, and nobody can tell from it what Meta says now."""
    return {
        "source": SOURCE,
        "report": DECISION_TABLE,
        "account_id": account_id,
        "date": day,
        "event": event,
        "currency": "",
        "timezone": "",
        "account_created": date(1970, 1, 1),
        "pull_id": uuid4().hex,
        "whole": False,
        "exact": False,
        "witness": True,
        "problem": "the report of the campaigns shows activity",
        "delivery_seen": True,
        "confirmed_empty": False,
        "pulled_at": at,
        "finished_at": at,
        **{name: Decimal(0) if name == "spend" else 0 for name in MEASURES},
        "campaign_rows": 0,
        "ad_rows": 0,
        "campaigns": "[]",
        "ads": "[]",
    }


ASKED_AGAIN = "asked again, and not answered yet"


def asked_again_record(account: DecisionAccount, day: date, at: datetime) -> dict[str, Any]:
    """The row that says somebody doubts what is held of this day and has asked Meta again. It has the shape
    of a pull that failed, so it is the day's newest pull until the answer is stored, and the day is unknown
    and is pulled again by every run until then. It says nothing of delivery."""
    record = _record(account, day, None, ASKED_AGAIN, False)
    return record | {"pulled_at": at, "finished_at": at, "confirmed_empty": False}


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
    found: WholeDay | None,
    problem: str,
    delivered: bool,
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
        "whole": found is not None,
        "exact": found is not None and found.exact,
        "witness": False,
        "problem": problem,
        "delivery_seen": delivered,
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
        "finished_at": column("timestamp"),
        "whole": column("bool"),
        "exact": column("bool"),
        "witness": column("bool"),
        "delivery_seen": column("bool"),
        "confirmed_empty": column("bool"),
        **{name: column("decimal" if name == "spend" else "bigint") for name in MEASURES},
        "campaign_rows": column("bigint"),
        "ad_rows": column("bigint"),
    }
