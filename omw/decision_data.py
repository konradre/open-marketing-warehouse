"""Reading the Meta decision data without mistaking a cut-short read for a zero
(docs/design/ads-decision-data.md, "Reading it safely"). For a program that decides on ads."""

from __future__ import annotations

from collections import Counter
from collections.abc import Sequence
from dataclasses import dataclass, field
from datetime import date, datetime
from decimal import Decimal
from typing import Any

from omw.checks.results import Warehouse
from omw.sources.meta_ads.finality import is_final

DAYS, CAMPAIGNS, ADS = (f"marts.meta_ads_decision_{name}" for name in ("days", "campaigns", "ads"))
PAGE_ROWS = 5_000
MOST_PAGE_ROWS = 9_999
"""Under the row limit of the ``agent`` profile, which cuts a longer result off without an error."""
MOST_QUERIES = 200
"""Of one read. The ``agent`` user has 1,000 an hour for everything it does: a longer history is read in
parts."""
MEASURES = "spend, impressions, link_clicks, conversions"


class ChangedWhileReadError(RuntimeError):
    """A new pull arrived, or rows are missing. Read again from the start."""


@dataclass(frozen=True)
class Measured:
    spend: Decimal
    impressions: int
    link_clicks: int
    conversions: int


@dataclass
class DecisionData:
    account_id: str
    event: str
    currency: str = ""
    timezone: str = ""
    account_created: date | None = None
    """Every day before it is known to be empty. ``None``: no pull of the account ever knew it. It is the
    account's, not the range's: any pull that knows it is enough, whichever day it was of."""
    since: date | None = None
    until: date | None = None
    """The range that was read."""
    final: set[date] = field(default_factory=set)
    """The usable days whose pull came after Meta had stopped changing them. Any other usable day can still
    be restated: look at ``pulled_at``."""
    days: dict[date, Measured] = field(default_factory=dict)
    """The account's total on every usable day. Any other day since ``account_created`` is unknown."""
    pulls: dict[date, str] = field(default_factory=dict)
    """What every day that was pulled was judged from, and how: its newest pull, how many rows there are of
    the day, whether it is usable, and the day the account was made. The last two also follow from what is
    the account's and no day's: a new pull of ANY day can change them. Two reads that name the same saw the
    same. Whoever reads several ranges calls ``verify_parts`` at the end, and stores this with what it
    decides."""
    row_counts: dict[date, tuple[int, int]] = field(default_factory=dict)
    """How many campaigns and how many ads each usable day was stored with. The read has checked that it got
    them all; whoever stores the rows elsewhere can check it again."""
    pulled_at: dict[date, datetime] = field(default_factory=dict)
    unknown: dict[date, str] = field(default_factory=dict)
    """Days that were pulled and cannot be used, and why. A day in neither was never pulled."""
    campaigns: dict[tuple[date, str], Measured] = field(default_factory=dict)
    ads: dict[tuple[date, str], tuple[str, str, Measured]] = field(default_factory=dict)
    """(day, ad) -> campaign, ad set, measures. On a usable day an ad without a row delivered nothing."""


def _text(value: str) -> str:
    return "'" + value.replace("\\", "\\\\").replace("'", "\\'") + "'"


class _Queries:
    """Counts what one read asks, so that it ends before it has used up what everybody else needs."""

    def __init__(self, client: Warehouse) -> None:
        self.client, self.left = client, MOST_QUERIES

    def need(self, queries: int, what: str) -> None:
        if queries > self.left:
            raise ValueError(f"{what} takes more than {MOST_QUERIES} queries: read it in shorter ranges")

    def query(self, sql: str) -> Any:
        self.need(1, "this read")
        self.left -= 1
        return self.client.query(sql)


def _pages(client: _Queries, sql: str, order: str, page_rows: int) -> list[tuple[Any, ...]]:
    found: list[tuple[Any, ...]] = []
    while True:
        page = client.query(f"{sql} ORDER BY {order} LIMIT {page_rows} OFFSET {len(found)}").result_rows
        found += [tuple(row) for row in page]
        if len(page) < page_rows:
            return found


def _manifest(pull: str, pulls: int, whole: Any, created: date, reason: str) -> str:
    return f"{pull}:{pulls}:{int(bool(whole))}:{created}:{reason}"


def read_pulls(client: Warehouse | _Queries, account_id: str, since: date, until: date) -> dict[date, str]:
    """What ``DecisionData.pulls`` would say now, for any range, in one query for every ``PAGE_ROWS`` days of
    it."""
    queries = client if isinstance(client, _Queries) else _Queries(client)
    where = f"WHERE account_id = {_text(account_id)} AND date BETWEEN '{since}' AND '{until}'"
    listing = f"SELECT date, pull_id, pulls, whole, account_created, reason FROM {DAYS} {where}"
    return {day: _manifest(*rest) for day, *rest in _pages(queries, listing, "date", PAGE_ROWS)}


def read_decision_data(
    warehouse: Warehouse, account_id: str, event: str, since: date, until: date, page_rows: int = PAGE_ROWS
) -> DecisionData:
    """Everything of one account for the days ``since``..``until``, all of it from the pulls that were the
    newest before and after the read, or ``ChangedWhileReadError``. A pull that is on its way changes nothing:
    each is one immutable row, so this is the data before it or the data after it."""
    if not isinstance(page_rows, int) or not 0 < page_rows <= MOST_PAGE_ROWS:
        raise ValueError(f"page_rows must be between 1 and {MOST_PAGE_ROWS}")
    client = _Queries(warehouse)
    where = f"WHERE account_id = {_text(account_id)} AND date BETWEEN '{since}' AND '{until}'"
    listing = (
        f"SELECT date, pull_id, whole, event, reason, campaign_rows, ad_rows, pulled_at, account_created, "
        f"currency, timezone, pulls, "
        f"{MEASURES} FROM {DAYS} {where}"
    )
    before = _pages(client, listing, "date", page_rows)
    rows_to_come = (len(before), *(sum(row[at] for row in before if row[2]) for at in (5, 6)))
    client.need(sum(rows // page_rows + 1 for rows in rows_to_come), f"{since} to {until}")
    # What is the account's and not a day's the view says alike on every row: the earliest day of creation any
    # pull ever named, the currency and time zone of its newest pull. A day pulled under another is not whole.
    created = {row[8] for row in before if row[8].year > 1970}
    if len({row[9:11] for row in before}) > 1 or len(created) > 1:
        raise ChangedWhileReadError("the account's currency, time zone or day of creation changed")
    campaigns = _pages(
        client,
        f"SELECT date, pull_id, campaign_id, {MEASURES} FROM {CAMPAIGNS} {where}",
        "date, campaign_id",
        page_rows,
    )
    ads = _pages(
        client,
        f"SELECT date, pull_id, ad_id, campaign_id, adset_id, {MEASURES} FROM {ADS} {where}",
        "date, ad_id",
        page_rows,
    )
    if _pages(client, listing, "date", page_rows) != before:
        raise ChangedWhileReadError("a new pull arrived")
    pulls = {row[0]: row[1] for row in before}
    if len(pulls) != len(before):
        raise ChangedWhileReadError("a day is listed twice")
    for name, rows, at in (("campaigns", campaigns, 5), ("ads", ads, 6)):
        if len({row[:3] for row in rows}) != len(rows) or any(pulls.get(row[0]) != row[1] for row in rows):
            raise ChangedWhileReadError(f"the {name} hold a row twice, or one of another pull")
        held = Counter(row[0] for row in rows)
        short = [day[0] for day in before if day[2] and held[day[0]] != day[at]]
        if short:
            raise ChangedWhileReadError(f"{short[0]} has not all of its {name}")
    data = DecisionData(
        account_id, event, account_created=next(iter(created), None), since=since, until=until
    )
    for day, pull, whole, counted, reason, of_campaigns, of_ads, *rest in before:
        pulled_at, made, currency, zone, count, *measures = rest
        data.currency, data.timezone, data.pulls[day] = (
            currency,
            zone,
            _manifest(pull, count, whole, made, reason),
        )
        if whole and counted == event:
            data.days[day], data.pulled_at[day] = Measured(*measures), pulled_at
            data.row_counts[day] = (of_campaigns, of_ads)
            if is_final(day, pulled_at, zone):
                data.final.add(day)
        else:
            data.unknown[day] = reason or f"counted for {counted}"
    data.campaigns = {(r[0], r[2]): Measured(*r[3:]) for r in campaigns if r[0] in data.days}
    data.ads = {(r[0], r[2]): (r[3], r[4], Measured(*r[5:])) for r in ads if r[0] in data.days}
    return data


def verify_parts(warehouse: Warehouse, parts: Sequence[DecisionData]) -> None:
    """After a long history was read in parts: the parts are of one account and event, they agree on its
    currency, time zone and day of creation, and every range still holds exactly what its part was read from:
    the same pulls, judged alike. ``ChangedWhileReadError``: something came in between; read again. Whoever
    decides from several ranges calls this last, and stores the ``pulls`` of the parts with what it decides.

    It asks once for the whole span of the parts (a query for every ``PAGE_ROWS`` days, under one allowance
    of ``MOST_QUERIES``, however many parts there are) and compares each range with its part here."""
    read = [part for part in parts if part.since is not None and part.until is not None]
    if len(read) != len(parts) or len({(part.account_id, part.event) for part in parts}) > 1:
        raise ValueError("the parts are not ranges of one account and event, read by read_decision_data")
    of_account = {(p.currency, p.timezone, p.account_created) for p in parts if p.pulls}
    if len(of_account) > 1:
        raise ChangedWhileReadError(
            "the parts do not agree on the account's currency, time zone or day of creation"
        )
    if not read:
        return
    spans = [(part.since, part.until) for part in read if part.since and part.until]
    now = read_pulls(
        _Queries(warehouse), read[0].account_id, min(a for a, _ in spans), max(b for _, b in spans)
    )
    for part, (since, until) in zip(read, spans, strict=True):
        if {day: m for day, m in now.items() if since <= day <= until} != part.pulls:
            raise ChangedWhileReadError(f"a pull arrived in {since} to {until}, or its days are judged anew")
