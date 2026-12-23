"""A small Meta account for the decision data: what each ad did per day, answered per grain as Meta does."""

from __future__ import annotations

from collections.abc import Iterator, Sequence
from dataclasses import dataclass, field, replace
from datetime import date
from typing import Any

from omw.pacing import Decision, MetaPacer, StopReason
from tests.unit.meta_ads.conftest import FakeJob

EVENT = "offsite_conversion.custom.700000000000001"
TWIN = "offsite_conversion.custom.700000000000002"
"""A second rule on the same page: it fires with EVENT, so adding both would count every lead twice."""
ACCOUNT_ID = "300000000000001"
MEASURES = ("spend", "impressions", "inline_link_clicks", "clicked", "viewed")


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
class DecisionAccount:
    """``lose`` drops an ad's rows from the ad grain only: a page Meta (or we) lost."""

    rows: Sequence[AdDay]
    pacer: MetaPacer | None = None
    account_id: str = ACCOUNT_ID
    timezone: str = "America/New_York"
    created: str | None = "2026-09-28T09:00:00-0400"
    lose: Sequence[str] = ()
    twice: Sequence[str] = ()
    """Ads whose row comes twice in the ad report, as a page boundary can do."""
    stop_on: tuple[date, str] | None = None
    patch: dict[tuple[str, str], dict[str, Any]] = field(default_factory=dict)
    """(grain, day) -> fields that replace those of the first row of that answer."""
    calls: list[tuple[str, str]] = field(default_factory=list)

    def api_get(self, fields: Sequence[str]) -> dict[str, Any]:
        known = {"currency": "USD", "timezone_name": self.timezone, "created_time": self.created}
        return {name: known[name] for name in fields if known.get(name)}

    def get_insights(self, params: dict[str, Any], is_async: bool = False) -> FakeJob:
        grain, day = params["level"], params["time_range"]["since"]
        self.calls.append((grain, day))
        if self.stop_on == (date.fromisoformat(day), grain):
            assert self.pacer is not None
            self.pacer.apply(Decision(96.0, "x", 0.0, StopReason.UTILISATION, "simulated"))
        return FakeJob(list(self._answer(grain, day, params.get("filtering", []))))

    def _answer(self, grain: str, day: str, filtering: list[dict[str, Any]]) -> Iterator[dict[str, Any]]:
        allowed = {f["field"]: set(f["value"]) for f in filtering}
        rows = [r for r in self.rows if r.day.isoformat() == day and (grain != "ad" or r.ad not in self.lose)]
        if grain != "account":  # below the account Meta answers for live objects unless every status is named
            for name, status in (
                ("campaign", "campaign_status"),
                ("adset", "adset_status"),
                ("ad", "ad_status"),
            ):
                wanted = allowed.get(f"{name}.effective_status")
                if wanted is not None:
                    rows = [r for r in rows if getattr(r, status) in wanted]
        keys = {"account": (), "campaign": ("campaign",), "ad": ("campaign", "adset", "ad")}[grain]
        groups: dict[tuple[str, ...], list[AdDay]] = {}
        for row in rows:
            groups.setdefault(tuple(getattr(row, k) for k in keys), []).append(row)
        for n, (ids, members) in enumerate(groups.items()):
            total = {name: sum(getattr(m, name) for m in members) for name in MEASURES}
            found = {
                "account_id": self.account_id,
                **{f"{k}_id": value for k, value in zip(keys, ids, strict=True)},
                "date_start": day,
                "spend": f"{total['spend']:.2f}",
                "impressions": str(total["impressions"]),
                "actions": [{"action_type": "link_click", "value": str(total["inline_link_clicks"])}],
            }
            if total["inline_link_clicks"]:  # Meta leaves a zero measure out
                found["inline_link_clicks"] = str(total["inline_link_clicks"])
            if total["clicked"] or total["viewed"]:
                parts = {"7d_click": total["clicked"], "1d_view": total["viewed"]}
                action = {name: str(value) for name, value in parts.items() if value}
                # ``value`` follows each ad set's own setting: made different on purpose.
                found["actions"] += [
                    {"action_type": kind, "value": str(total["clicked"]), **action} for kind in (EVENT, TWIN)
                ]
            answer = {**found, **(self.patch.get((grain, day), {}) if n == 0 else {})}
            yield answer
            if grain == "ad" and ids[-1] in self.twice:
                yield answer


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
