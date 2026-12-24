"""A small Meta account for the decision data, answered as the Graph API does: the real SDK runs against it,
so its requests, its report runs and the pages are the ones production makes. A field, an attribution window
or a status nobody asked for is not in the answer."""

from __future__ import annotations

import json
from collections.abc import Iterator, Mapping, Sequence
from dataclasses import dataclass, field, replace
from datetime import date
from typing import Any
from urllib.parse import parse_qs

from omw.demo.replay.transport import Answer, Call, FixtureAdapter, fixture_session
from omw.pacing import MetaPacer
from omw.sources.meta_ads.api import connect_all

EVENT = "offsite_conversion.custom.700000000000001"
TWIN = "offsite_conversion.custom.700000000000002"
"""A second rule on the same page: it fires with EVENT, so adding both would count every lead twice."""
ACCOUNT_ID = "300000000000001"
TOTALS = ("spend", "impressions", "inline_link_clicks", "clicked", "viewed")
RATE_LIMIT = (400, {"error": {"code": 17, "message": "User request limit reached", "type": "OAuthException"}})
REFUSED = (400, {"error": {"code": 100, "message": "Invalid parameter", "type": "OAuthException"}})


@dataclass(frozen=True)
class AdDay:
    day: date
    campaign: str
    adset: str
    ad: str
    spend: float
    impressions: int
    inline_link_clicks: int
    clicked: int = 0
    viewed: int = 0
    adset_status: str = "ACTIVE"
    ad_status: str = "ACTIVE"
    campaign_status: str = "ACTIVE"


@dataclass
class Graph:
    """One ad account behind graph.facebook.com. Every knob is a way an answer goes wrong."""

    rows: Sequence[AdDay]
    account_id: str = ACCOUNT_ID
    facts: Mapping[str, Any] = field(default_factory=dict)
    """Replaces what the account says of itself; ``None`` leaves a field out."""
    lose: Sequence[str] = ()
    """Ads that are missing from the ad report only."""
    twice: Mapping[str, str] = field(default_factory=dict)
    """Ad -> the campaign its row is listed under once more."""
    limited_on: tuple[date, str] | None = None
    """(day, grain) whose report run Meta refuses with a rate-limit error."""
    refused_on: tuple[date, str] | None = None
    failed_on: tuple[date, str] | None = None
    """(day, grain) whose report run ends as failed."""
    silent: Sequence[date] = ()
    """Days all three reports say nothing about, as if nothing had delivered."""
    patch: Mapping[tuple[str, str], Mapping[str, Any]] = field(default_factory=dict)
    """(grain, day) -> fields that replace those of the first row of that answer; ``None`` removes one."""
    page_rows: int = 0
    """Rows per page whatever the request's limit; 0 keeps to the limit."""
    empty_page_at: int | None = None
    """The page that comes empty although it announces a next one."""
    same_cursor: bool = False
    endless: bool = False
    """Every page is empty and announces another, each with a cursor of its own."""
    near_limit: tuple[date, str] | None = None
    """(day, grain) whose first page is answered well, with headers that say the limit is all but reached."""
    limited_page: int | None = None
    """The page of any report whose request Meta refuses with a rate-limit error."""
    calls: list[tuple[str, str]] = field(default_factory=list)
    requests: list[dict[str, Any]] = field(default_factory=list)
    runs: dict[str, tuple[str, str, list[dict[str, Any]]]] = field(default_factory=dict)

    def __call__(self, call: Call) -> Answer:
        node, _, edge = call.path.strip("/").partition("/")[2].partition("/")
        params = _params(call)
        if node == f"act_{self.account_id}" and edge == "":
            return 200, self._facts(str(params["fields"]).split(","))
        if node == f"act_{self.account_id}" and edge == "insights" and call.method == "POST":
            return self._start(params)
        if node in self.runs and edge == "":
            grain, day, _rows = self.runs[node]
            failed = self.failed_on == (date.fromisoformat(day), grain)
            status = "Job Failed" if failed else "Job Completed"
            return 200, {"id": node, "async_status": status, "async_percent_completion": 100}
        if node in self.runs and edge == "insights":
            if str(params.get("after") or "0:0").startswith(f"{self.limited_page}:"):
                return RATE_LIMIT
            page = self._page(self.runs[node][2], params)
            if self.near_limit == (date.fromisoformat(self.runs[node][1]), self.runs[node][0]):
                return 200, page, {"x-app-usage": json.dumps({"call_count": 97, "total_time": 97})}
            return 200, page
        return 404, {"error": {"code": 803, "message": f"unknown {call.path}"}}

    def _facts(self, fields: Sequence[str]) -> dict[str, Any]:
        known = {
            "account_id": self.account_id,
            "currency": "USD",
            "timezone_name": "America/New_York",
            "created_time": "2026-09-28T09:00:00-0400",
            **self.facts,
        }
        return {"id": f"act_{self.account_id}"} | {f: known[f] for f in fields if known.get(f) is not None}

    def _start(self, params: dict[str, Any]) -> Answer:
        grain, day = params["level"], params["time_range"]["since"]
        assert params["time_range"] == {"since": day, "until": day}
        self.calls.append((grain, day))
        self.requests.append(params)
        at = (date.fromisoformat(day), grain)
        if self.limited_on == at:
            return RATE_LIMIT
        if self.refused_on == at:
            return REFUSED
        run = f"99{self.account_id[-3:]}{len(self.runs):010d}"
        self.runs[run] = (grain, day, list(self._answer(params)))
        return 200, {"report_run_id": run}

    def _page(self, rows: list[dict[str, Any]], params: dict[str, Any]) -> dict[str, Any]:
        size = self.page_rows or int(params["limit"])
        number, start = (int(n) for n in str(params.get("after") or "0:0").split(":"))
        page = [] if number == self.empty_page_at or self.endless else rows[start : start + size]
        more = start + len(page) < len(rows) or self.endless
        after = "0:0" if self.same_cursor else f"{number + 1}:{start + len(page)}"
        paging = {"cursors": {"after": after}} | ({"next": "https://graph.facebook.com/next"} if more else {})
        return {"data": page, "paging": paging}

    def _answer(self, params: dict[str, Any]) -> Iterator[dict[str, Any]]:
        grain, day = params["level"], params["time_range"]["since"]
        allowed = {f["field"]: set(f["value"]) for f in params.get("filtering", [])}
        rows = [r for r in self.rows if r.day.isoformat() == day and r.day not in self.silent]
        if grain == "ad":
            rows = [r for r in rows if r.ad not in self.lose]
        if grain != "account":  # below the account Meta answers for live objects unless every status is named
            for name in ("campaign", "adset", "ad"):
                wanted = allowed.get(f"{name}.effective_status")
                if wanted is None and name == grain:
                    wanted = {"ACTIVE", "PAUSED"}
                if wanted is not None:
                    rows = [r for r in rows if getattr(r, f"{name}_status") in wanted]
        keys = {"account": (), "campaign": ("campaign",), "ad": ("campaign", "adset", "ad")}[grain]
        groups: dict[tuple[str, ...], list[AdDay]] = {}
        for row in rows:
            groups.setdefault(tuple(getattr(row, k) for k in keys), []).append(row)
        for n, (ids, members) in enumerate(groups.items()):
            found = self._row(params, dict(zip(keys, ids, strict=True)), members)
            for name, value in (self.patch.get((grain, day), {}) if n == 0 else {}).items():
                found[name] = value
                if value is None:
                    del found[name]
            yield found
            if grain == "ad" and ids[-1] in self.twice:
                yield {**found, "campaign_id": self.twice[ids[-1]]}

    def _row(self, params: dict[str, Any], ids: dict[str, str], members: list[AdDay]) -> dict[str, Any]:
        total = {name: sum(getattr(m, name) for m in members) for name in TOTALS}
        actions = []
        if total["inline_link_clicks"]:
            clicks = str(total["inline_link_clicks"])
            actions.append(
                {"action_type": "link_click", "value": clicks, "1d_click": clicks, "7d_click": clicks}
            )
        if total["clicked"] or total["viewed"]:
            parts = {"7d_click": total["clicked"], "1d_view": total["viewed"]}
            asked = params.get("action_attribution_windows", [])
            action = {name: str(value) for name, value in parts.items() if value and name in asked}
            # ``value`` follows each ad set's own setting: made different on purpose.
            actions += [
                {"action_type": kind, "value": str(total["clicked"]), **action} for kind in (EVENT, TWIN)
            ]
        known = {
            "account_id": self.account_id,
            **{f"{name}_id": value for name, value in ids.items()},
            "spend": f"{total['spend']:.2f}",
            "impressions": str(total["impressions"]),
            "inline_link_clicks": str(total["inline_link_clicks"]) if total["inline_link_clicks"] else None,
            "actions": actions or None,  # Meta leaves out what there was none of
        }
        fields = params["fields"].split(",") if isinstance(params["fields"], str) else params["fields"]
        day = params["time_range"]["since"]
        known |= {"date_start": day, "date_stop": day}
        return {name: known[name] for name in fields if known.get(name) is not None}

    def connect(self, pacer: MetaPacer) -> dict[str, Any]:
        return connected(pacer, self)


def connected(pacer: MetaPacer, *graphs: Graph) -> dict[str, Any]:
    """The SDK's ad accounts, on a session that ends in ``graphs``."""

    def route(call: Call) -> Answer:
        node = call.path.strip("/").split("/")[1]
        for graph in graphs:
            if node == f"act_{graph.account_id}" or node in graph.runs:
                return graph(call)
        return 404, {"error": {"code": 803, "message": "unknown node"}}

    session = fixture_session(FixtureAdapter({"graph.facebook.com": route}))
    return connect_all([g.account_id for g in graphs], "token", pacer, session=session)


def _params(call: Call) -> dict[str, Any]:
    raw = dict(call.query)
    if isinstance(call.body, str):
        raw |= {key: values[0] for key, values in parse_qs(call.body).items()}
    return {k: json.loads(v) if v[:1] in ("[", "{") else v for k, v in raw.items()}


D1, D2, D3 = date(2026, 10, 1), date(2026, 10, 2), date(2026, 10, 3)
WORLD: tuple[AdDay, ...] = (
    AdDay(D1, "c1", "s1", "a1", 100.0, 5000, 60, clicked=2, viewed=1),
    AdDay(D1, "c1", "s1", "a2", 50.5, 4000, 1),
    AdDay(D1, "c1", "s2", "a3", 25.0, 1500, 12, adset_status="PAUSED", ad_status="ADSET_PAUSED"),
    AdDay(D1, "c2", "s3", "a4", 10.0, 800, 0, campaign_status="ARCHIVED", ad_status="ARCHIVED"),
    AdDay(D2, "c1", "s1", "a1", 200.0, 9000, 90, clicked=1),
)
"""D3 is a day without delivery."""


def changed(ad: str, day: date, **fields: Any) -> tuple[AdDay, ...]:
    return tuple(replace(r, **fields) if (r.ad, r.day) == (ad, day) else r for r in WORLD)
