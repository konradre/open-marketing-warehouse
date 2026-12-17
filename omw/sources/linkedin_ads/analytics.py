"""Daily ``adAnalytics`` at one pivot, read in requests that stay under LinkedIn's response cap.

``adAnalytics`` does not paginate, and a response is limited to 15 000 elements (LinkedIn's reporting
documentation, "Restrictions"). A request that would return more comes back cut off, with nothing in the
response to say so. Daily rows multiply quickly: one row per campaign or creative and day, so a 7-day
re-pull of an account with 2 200 active creatives is already past the cap.

So the paging here is on the request side. A response that reaches the cap is never trusted:

1. a window of several days is split in two and each half is asked again;
2. a single day is asked per batch of campaigns (the campaigns with activity that day, from the campaign
   pivot of the same day), and a batch that still reaches the cap is halved down to one campaign;
3. one campaign on one day at the cap cannot be split further and fails the run, rather than loading a
   slice that is silently short; so does a day at the cap whose campaign pivot finds no campaign to split by.

A day split by campaign is loaded only when its batches add up (``check_split_day``, option A in
``docs/design/slices-options.md``). The campaign pivot that chose the batches cannot vouch for them: a
campaign it leaves out (LinkedIn settles the pivots apart) is neither asked for nor missed. So the batches
are held against references that did not choose them:

- the cut-off response: the batches answer at least as many rows, and every creative it named;
- the account's own total for the day (``pivot=ACCOUNT``, one more request per split day): the batches sum to
  the same impressions, clicks and cost;
- no creative is answered twice.

A day that fails any of these raises ``SplitDayError``. The batches of a day are all read and checked before
any of their rows is handed on, so such a day loads nothing and deletes nothing. The daily pipeline syncs each
account in its own run, so the error fails that account alone (slices ruling Q3): it loads nothing and writes
no sync log row, the other accounts load, and the run still fails at the end.

A window (or a campaign batch) split in two is held to the cut-off response it replaces: its halves must
answer every (day, pivot value) that response named, or the run fails the same way. That check runs after
the halves are handed on: raising fails the extract, and dlt drops the package of a failed extract.

Every list of elements comes with the window its request asked for (``Answer``). The slice it feeds
(``omw.sources.slices``) claims only the days of a request that asked for the whole account: a campaign batch
asks for part of a day and claims none, so a day that no whole-account request answered is never cleared.
"""

from __future__ import annotations

import logging
from collections import Counter
from collections.abc import Callable, Iterator, Sequence
from dataclasses import dataclass
from datetime import date, timedelta
from decimal import Decimal, InvalidOperation
from typing import Any

import dlt
from dlt.common.schema.typing import TMergeDispositionDict
from dlt.destinations.adapters import clickhouse_adapter
from dlt.extract import DltResource
from dlt.sources.helpers.rest_client.client import RESTClient

from omw.sources.linkedin_ads.shapes import (
    ANALYTICS_FIELDS,
    PIVOT_REPORT,
    analytics_columns,
    range_date,
    shape_analytics,
    urn_id,
)
from omw.sources.slices import Fetched, replace_slices, sliced_columns
from omw.sources.windows import Window

log = logging.getLogger(__name__)

RESPONSE_CAP = 15_000
"""Elements one ``adAnalytics`` response can hold. A response this long may have been cut off."""
CAMPAIGN_BATCH = 50
"""Campaign urns per request when one day has to be split; keeps the URL well under the length limit."""
MERGE_DISPOSITION: TMergeDispositionDict = {"disposition": "merge", "strategy": "delete-insert"}
ANALYTICS_MERGE_KEY = ("account_id", "date")

Elements = list[dict[str, Any]]
Fetch = Callable[[str], Elements]
"""A request path in, every element of the response out."""


class AnalyticsCapError(RuntimeError):
    """A request that cannot be made any smaller still reached the response cap."""


class AnalyticsDuplicateError(RuntimeError):
    """One account's answers name the same pivot value twice on one day. ``delete-insert`` would store both
    copies and count that row twice."""


class SplitDayError(AnalyticsCapError):
    """The campaign batches of a capped day do not add up to what the day is known to hold."""


class SplitDayTotalsError(SplitDayError):
    """Every row of a split day came back once, but the batches' sums differ from the account's total: what a
    day LinkedIn is still revising looks like, as opposed to a short, empty or repeated batch."""


SPLIT_TOTALS = ("impressions", "clicks", "costInLocalCurrency")
"""The metrics a split day's batches must sum to, against the account's own total for the day."""
COST_TOLERANCE = Decimal("0.01")
"""Largest cost difference (account currency) read as rounding, not as a missing row."""


@dataclass(frozen=True)
class Answer:
    """The elements of one request that came back under the cap, and the days that request asked for."""

    window: Window
    elements: Elements
    complete: bool = True
    """Whether the request asked for every row of the account in ``window``. A campaign batch asks for some
    campaigns of one day: an empty batch says nothing about the rest of the day, so it never clears it."""


def restli_date_range(window: Window) -> str:
    s, e = window.start, window.end
    return (
        f"(start:(year:{s.year},month:{s.month},day:{s.day}),end:(year:{e.year},month:{e.month},day:{e.day}))"
    )


def analytics_path(
    account_id: str, window: Window, pivot: str = "CAMPAIGN", campaign_ids: Sequence[str] = ()
) -> str:
    """The Rest.li query string, built by hand: parentheses must stay literal and URN colons encoded.

    ``campaign_ids`` narrows the request to those campaigns of the account (the ``campaigns`` facet)."""
    campaigns = ",".join(f"urn%3Ali%3AsponsoredCampaign%3A{campaign_id}" for campaign_id in campaign_ids)
    return (
        f"adAnalytics?q=analytics&pivot={pivot}&timeGranularity=DAILY"
        f"&accounts=List(urn%3Ali%3AsponsoredAccount%3A{account_id})"
        + (f"&campaigns=List({campaigns})" if campaigns else "")
        + f"&dateRange={restli_date_range(window)}&fields={','.join(ANALYTICS_FIELDS)}"
    )


def _halves(window: Window) -> tuple[Window, Window]:
    middle = window.start + timedelta(days=window.days // 2 - 1)
    return Window(window.start, middle), Window(middle + timedelta(days=1), window.end)


def fetch_answers(
    fetch: Fetch,
    account_id: str,
    window: Window,
    pivot: str = "CAMPAIGN",
    cap: int = RESPONSE_CAP,
    campaign_ids: Sequence[str] | None = None,
    settling: date | None = None,
    withheld: set[date] | None = None,
) -> Iterator[Answer]:
    """Every element of ``window`` at ``pivot``: one ``Answer`` per request that came back under ``cap``,
    with the window that request asked for.

    ``settling`` is the run's last day, which LinkedIn may still be revising while the batches and the account
    total of a split day are read (slices ruling Q3). When only that day's totals differ
    (``SplitDayTotalsError``; every row came back once) it is withheld instead of failing: none of its rows
    are handed on (its slice keeps the earlier rows), the day is added to ``withheld``, and the next run
    re-pulls it settled. A short, empty or repeated batch on any day, and a totals mismatch on an earlier day,
    still raise ``SplitDayError``."""
    elements = fetch(analytics_path(account_id, window, pivot, campaign_ids or ()))
    if len(elements) < cap:
        yield Answer(window, elements, complete=campaign_ids is None)
        return
    scope = f"account {account_id}, {window}, pivot {pivot}"
    if window.days > 1:
        log.warning("adAnalytics reached the %d element cap (%s): splitting the window", cap, scope)
        answered: set[tuple[Any, str]] = set()
        for half in _halves(window):
            for answer in fetch_answers(
                fetch, account_id, half, pivot, cap, campaign_ids, settling, withheld
            ):
                answered.update(_row_key(item) for item in answer.elements)
                yield answer
        # Checked after the halves are handed on: raising fails the extract, and dlt drops its package.
        _check_named(elements, answered, scope, excused=withheld)
        return
    if campaign_ids is None:
        if pivot == "CAMPAIGN":
            raise AnalyticsCapError(
                f"adAnalytics returned {len(elements)} campaign rows for one day ({scope}); the response "
                f"cap is {cap} and a day of the campaign pivot cannot be split further"
            )
        log.warning("adAnalytics reached the %d element cap (%s): splitting by campaign", cap, scope)
        active: set[str] = set()
        for page in fetch_analytics(fetch, account_id, window, "CAMPAIGN", cap):
            active.update(urn_id((item.get("pivotValues") or [""])[0]) for item in page)
        campaigns = sorted(active - {""})
        if not campaigns:
            # The pivots are settled apart: loading nothing for the day would leave its slice silently short.
            raise AnalyticsCapError(
                f"adAnalytics returned {len(elements)} rows for one day ({scope}), at the response cap "
                f"{cap}, but the campaign pivot of that day named no campaign to split by"
            )
        # Held back until every batch is in: a row of the day replaces its whole (account, day) slice.
        answers = [
            answer
            for start in range(0, len(campaigns), CAMPAIGN_BATCH)
            for answer in fetch_answers(
                fetch,
                account_id,
                window,
                pivot,
                cap,
                campaigns[start : start + CAMPAIGN_BATCH],
                settling,
                withheld,
            )
        ]
        try:
            check_split_day(fetch, account_id, window, elements, answers, scope)
        except SplitDayTotalsError as error:
            if settling is None or withheld is None or window.start != settling:
                raise
            log.warning(
                "the run's last day is still settling, withheld until the next run (%s): %s", scope, error
            )
            withheld.add(window.start)
            return
        yield from answers
        return
    if len(campaign_ids) > 1:
        middle = len(campaign_ids) // 2
        named: set[tuple[Any, str]] = set()
        for part in (campaign_ids[:middle], campaign_ids[middle:]):
            for answer in fetch_answers(fetch, account_id, window, pivot, cap, part, settling, withheld):
                named.update(_row_key(item) for item in answer.elements)
                yield answer
        _check_named(elements, named, scope, excused=withheld)
        return
    raise AnalyticsCapError(
        f"adAnalytics returned {len(elements)} rows for campaign {campaign_ids[0]} on one day ({scope}); "
        f"the response cap is {cap} and the request cannot be made smaller"
    )


def _number(value: Any) -> Decimal:
    try:
        return Decimal(str(value)) if value not in (None, "") else Decimal(0)
    except InvalidOperation:
        return Decimal(0)


def split_totals(elements: Sequence[dict[str, Any]]) -> dict[str, Decimal]:
    """``SPLIT_TOTALS`` summed over ``elements``."""
    return {name: sum((_number(item.get(name)) for item in elements), Decimal(0)) for name in SPLIT_TOTALS}


def _pivot_id(item: dict[str, Any]) -> str:
    return urn_id((item.get("pivotValues") or [""])[0] or "")


def _row_key(item: dict[str, Any]) -> tuple[Any, str]:
    return range_date((item.get("dateRange") or {}).get("start")), _pivot_id(item)


def _check_named(
    capped: Elements, answered: set[tuple[Any, str]], scope: str, excused: set[date] | None = None
) -> None:
    """Raise ``SplitDayError`` unless the parts of a split request answered every row its cut-off response
    named: that response proves those rows exist, and a part that left one out came back short. Rows of an
    ``excused`` day (a settling day withheld whole) are not expected."""
    missing = sorted(
        key for key in {_row_key(item) for item in capped} - answered if key[0] not in (excused or ())
    )
    if missing:
        shown = ", ".join(f"{pivot_id} on {day}" for day, pivot_id in missing[:5])
        raise SplitDayError(
            f"the parts of a split request ({scope}) left out {len(missing)} row(s) its cut-off response "
            f"named, such as {shown}: a part came back short"
        )


def check_split_day(
    fetch: Fetch,
    account_id: str,
    day: Window,
    capped: Elements,
    answers: Sequence[Answer],
    scope: str,
) -> None:
    """Raise ``SplitDayError`` unless the campaign batches of a capped ``day`` add up (module docstring)."""
    rows = [item for answer in answers for item in answer.elements]
    ids = [_pivot_id(item) for item in rows]
    twice = sorted(pivot_id for pivot_id, n in Counter(ids).items() if n > 1 and pivot_id)
    if twice:
        raise SplitDayError(
            f"the campaign batches of one day ({scope}) answered {', '.join(twice[:5])} twice"
        )
    if len(rows) < len(capped):
        # The cut-off response proves the day holds at least that many rows: batches that answer fewer
        # (one empty, one short, a campaign the campaign pivot left out) leave its slice silently short.
        raise SplitDayError(
            f"adAnalytics returned {len(capped)} rows for one day ({scope}), the response cap, and the "
            f"requests for its campaigns from the campaign pivot returned only {len(rows)}"
        )
    missing = sorted({_pivot_id(item) for item in capped} - set(ids) - {""})
    if missing:
        raise SplitDayError(
            f"the campaign batches of one day ({scope}) left out {len(missing)} row(s) the capped response "
            f"named, such as {', '.join(missing[:5])}: the campaign pivot missed their campaign"
        )
    account = split_totals(fetch(analytics_path(account_id, day, "ACCOUNT")))
    found = split_totals(rows)
    differs = [
        f"{name} {found[name]} of {account[name]}"
        for name in SPLIT_TOTALS
        if abs(found[name] - account[name]) > (COST_TOLERANCE if name == "costInLocalCurrency" else 0)
    ]
    if differs:
        raise SplitDayTotalsError(
            f"the campaign batches of one day ({scope}) do not add up to the account's total for the day: "
            f"{'; '.join(differs)}"
        )


def fetch_analytics(
    fetch: Fetch,
    account_id: str,
    window: Window,
    pivot: str = "CAMPAIGN",
    cap: int = RESPONSE_CAP,
    campaign_ids: Sequence[str] | None = None,
) -> Iterator[Elements]:
    """Every element of ``window`` at ``pivot``, one list per request that came back under ``cap``."""
    for answer in fetch_answers(fetch, account_id, window, pivot, cap, campaign_ids):
        yield answer.elements


def analytics_resource(
    client: RESTClient,
    account_ids: Sequence[str],
    window: Window,
    pivot: str = "CAMPAIGN",
    cap: int = RESPONSE_CAP,
) -> DltResource:
    """Daily analytics at one pivot: ``CAMPAIGN`` (the ``ad_analytics`` table) or ``CREATIVE``
    (``ad_analytics_creatives``), each replacing its (account, day) slice."""
    pivot_id = "creative_id" if pivot == "CREATIVE" else "campaign_id"

    def fetch(path: str) -> Elements:
        # adAnalytics answers in one response; paginate still raises on an HTTP error and would follow a
        # page token if LinkedIn ever sent one.
        return [item for page in client.paginate(path, data_selector="elements") for item in page]

    columns = sliced_columns(analytics_columns(pivot))

    def fetches() -> Iterator[Fetched]:
        for account_id in account_ids:
            response = client.get(f"adAccounts/{account_id}")
            response.raise_for_status()  # RESTClient.get does not raise; paginate does
            currency = str(response.json().get("currency") or "")
            # Each request claims only the days it asked for the whole account: a day no such request
            # answered, or one answered only by campaign batches, is never cleared.
            seen: set[tuple[Any, str]] = set()
            withheld: set[date] = set()
            for answer in fetch_answers(
                fetch, account_id, window, pivot, cap, settling=window.end, withheld=withheld
            ):
                rows = [shape_analytics(account_id, currency, item, pivot) for item in answer.elements]
                for row in rows:
                    key = (row["date"], row[pivot_id])
                    if key in seen:
                        raise AnalyticsDuplicateError(
                            f"adAnalytics answered {pivot_id} {key[1]} twice for account {account_id} on "
                            f"{key[0]} (pivot {pivot}); loading both would count it twice"
                        )
                    seen.add(key)
                yield Fetched({"account_id": account_id}, answer.window if answer.complete else (), rows)

    resource = dlt.resource(
        # A day of the window with no row left is cleared from its (account, day) slice (omw.sources.slices).
        lambda: replace_slices(fetches(), ANALYTICS_MERGE_KEY, columns),
        name="ad_analytics" if pivot == "CAMPAIGN" else f"ad_analytics_{PIVOT_REPORT[pivot]}",
        write_disposition=MERGE_DISPOSITION,
        merge_key=list(ANALYTICS_MERGE_KEY),
        columns=columns,
    )
    return clickhouse_adapter(resource, sort=[*ANALYTICS_MERGE_KEY, pivot_id])
