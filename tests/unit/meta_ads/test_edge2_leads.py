"""Round 2: lead dates at the edges of the ad account's day (the round-1 time-zone fix), the account lookup
it added, and the per-ad cursor across runs: a repeat run, and a run that fails part-way.

SEMANTICS.md: ``date`` is the day in the source's time zone (the ad account); a lead counts on the day its
spend is reported on. dlt's dummy destination keeps the resource state between runs; nothing leaves the box.
"""

from __future__ import annotations

import json
from collections.abc import Iterator
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

import dlt
import pytest
from dlt.pipeline.exceptions import PipelineStepFailed

from omw.pacing import MetaPacer
from omw.sources.meta_ads import meta_ads
from omw.sources.meta_ads.leads import (
    CURSOR_OVERLAP,
    INITIAL_CREATED_TIME,
    STATE_KEY,
    leads_resource,
    shape_lead,
)
from omw.sources.meta_ads.source import account_settings
from omw.sources.windows import Window
from tests.unit.meta_ads.conftest import ACCOUNT, FakeAccount, fixture_rows

WINDOW = Window(date(2026, 10, 1), date(2026, 10, 3))
LA = ZoneInfo("America/Los_Angeles")


def _day(created: str, zone: str) -> date:
    row: date = shape_lead(ACCOUNT, {"id": "1", "created_time": created}, ZoneInfo(zone))["date"]
    return row


# ---- the account's day at its edges ------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("created", "day"),
    [
        # 1 November 2026: Pacific daylight time ends at 09:00 UTC (02:00 PDT -> 01:00 PST).
        ("2026-11-01T08:30:00+0000", date(2026, 11, 1)),  # 01:30 PDT
        ("2026-11-01T09:30:00+0000", date(2026, 11, 1)),  # 01:30 PST, the repeated hour
        ("2026-11-02T07:59:59+0000", date(2026, 11, 1)),  # 23:59:59 PST, the 25-hour day's last second
        ("2026-11-02T08:00:00+0000", date(2026, 11, 2)),
        # 8 March 2026: daylight time starts at 10:00 UTC (02:00 PST -> 03:00 PDT).
        ("2026-03-08T07:59:59+0000", date(2026, 3, 7)),  # 23:59:59 PST
        ("2026-03-08T08:00:00+0000", date(2026, 3, 8)),
        ("2026-03-09T06:59:59+0000", date(2026, 3, 8)),  # 23:59:59 PDT, the 23-hour day's last second
        ("2026-03-09T07:00:00+0000", date(2026, 3, 9)),
        # A leap day and a year end, reckoned in the account's day.
        ("2028-03-01T07:30:00+0000", date(2028, 2, 29)),
        ("2027-01-01T07:59:59+0000", date(2026, 12, 31)),
    ],
)
def test_a_lead_near_a_pacific_day_or_dst_edge_counts_on_the_account_day(created: str, day: date) -> None:
    assert _day(created, "America/Los_Angeles") == day


def test_zones_far_from_utc_and_half_hour_offsets_move_the_day_both_ways() -> None:
    assert _day("2026-12-31T10:00:00+0000", "Pacific/Kiritimati") == date(2027, 1, 1)  # UTC+14
    assert _day("2027-01-01T10:00:00+0000", "Pacific/Pago_Pago") == date(2026, 12, 31)  # UTC-11
    assert _day("2026-10-01T18:29:59+0000", "Asia/Kolkata") == date(2026, 10, 1)  # UTC+5:30
    assert _day("2026-10-01T18:30:00+0000", "Asia/Kolkata") == date(2026, 10, 2)
    assert _day("2026-10-01T23:59:59+0000", "UTC") == date(2026, 10, 1)


def test_an_offset_written_with_a_colon_is_the_same_instant() -> None:
    row = shape_lead(ACCOUNT, {"id": "1", "created_time": "2026-10-02T01:30:00+08:00"}, LA)
    assert row["created_time"] == datetime(2026, 10, 1, 17, 30, tzinfo=UTC)
    assert row["date"] == date(2026, 10, 1)


# ---- several accounts, several zones ---------------------------------------------------------------------


class Zoned(FakeAccount):
    def __init__(self, zone: str | None, **kwargs: Any) -> None:
        super().__init__(**kwargs)
        self.zone = zone
        self.asked_fields: list[list[str]] = []

    def api_get(self, fields: Any) -> dict[str, Any]:
        self.asked_fields.append(list(fields))
        data = super().api_get(fields)
        return {**data, "timezone_name": self.zone} if self.zone is not None else data


def test_each_account_dates_its_leads_in_its_own_zone(pacer: MetaPacer) -> None:
    """One UTC instant, two accounts: 03:00 UTC on 2 October is 1 October in Los Angeles and 2 October in
    Tokyo. A zone must not leak from one account to the next."""
    tokyo = "100000000000002"
    first_ad = fixture_rows("ads")[0]["id"]

    def fetch(account: Any, ad_id: str, params: dict[str, Any]) -> Iterator[dict[str, Any]]:
        if ad_id == first_ad:
            yield {
                "id": f"lead-{account.account_id}",
                "ad_id": ad_id,
                "created_time": "2026-10-02T03:00:00+0000",
            }

    accounts = {
        ACCOUNT: Zoned("America/Los_Angeles", pacer=pacer),
        tokyo: Zoned("Asia/Tokyo", account_id=tokyo, pacer=pacer),
    }
    source = meta_ads(
        account_ids=list(accounts),
        accounts=accounts,
        pacer=pacer,
        window=WINDOW,
        entities=[],
        levels=[],
        leads=True,
        lead_fetcher=fetch,
    )
    days = {row["account_id"]: row["date"] for row in source.resources["leads"]}
    assert days == {ACCOUNT: date(2026, 10, 1), tokyo: date(2026, 10, 2)}


# ---- the account lookup the time zone added --------------------------------------------------------------


def test_without_leads_only_the_currency_is_asked_and_the_zone_is_never_read(pacer: MetaPacer) -> None:
    """A hostile or unknown zone must not fail a run that does not pull leads: it is not asked for."""
    account = Zoned("Not/AZone", pacer=pacer)
    assert account_settings(account) == ("USD", UTC)
    assert account.asked_fields == [["currency"]]


def test_with_leads_the_currency_and_zone_are_asked_in_one_call(pacer: MetaPacer) -> None:
    account = Zoned("America/Los_Angeles", pacer=pacer)
    currency, zone = account_settings(account, with_timezone=True)
    assert (currency, zone) == ("USD", LA)
    assert account.asked_fields == [["currency", "timezone_name"]]


def test_an_account_that_carries_both_is_not_asked_again() -> None:
    class Carrying:
        def export_all_data(self) -> dict[str, Any]:
            return {"currency": "EUR", "timezone_name": "Europe/Berlin"}

        def api_get(self, fields: Any) -> Any:
            raise AssertionError("no lookup needed")

    assert account_settings(Carrying(), with_timezone=True) == ("EUR", ZoneInfo("Europe/Berlin"))


def test_a_zone_meta_does_not_send_is_utc_and_the_currency_is_kept(pacer: MetaPacer) -> None:
    assert account_settings(Zoned(None, pacer=pacer), with_timezone=True) == ("USD", UTC)
    assert account_settings({"currency": "JPY", "timezone_name": ""}, False) == ("JPY", UTC)


@pytest.mark.parametrize(
    "zone", ["../../etc/passwd", "/etc/localtime", " America/Los_Angeles", "Mars/Olympus"]
)
def test_a_hostile_or_unknown_zone_fails_the_leads_run_before_any_fetch(pacer: MetaPacer, zone: str) -> None:
    account = Zoned(zone, pacer=pacer)
    with pytest.raises(ValueError, match="unknown ad account timezone_name"):
        meta_ads(account_ids=[ACCOUNT], accounts={ACCOUNT: account}, pacer=pacer, window=WINDOW, leads=True)
    assert account.insight_params == [] and account.entity_calls == [] and account.lead_calls == []


# ---- the per-ad cursor across runs ------------------------------------------------------------------------


def _pipeline(tmp_path: Path, name: str = "meta_leads_edge2") -> dlt.Pipeline:
    return dlt.pipeline(
        pipeline_name=name,
        destination=dlt.destinations.dummy(completed_prob=1.0),
        dataset_name="meta_ads",
        pipelines_dir=str(tmp_path),
    )


class Recorder:
    """A lead fetcher over fixed leads per ad that honours ``time_created`` and records what it was asked."""

    def __init__(self, leads: dict[str, list[tuple[str, str]]], fail_on: str | None = None) -> None:
        self.leads = leads
        self.fail_on = fail_on
        self.asked: dict[str, int] = {}

    def __call__(self, account: Any, ad_id: str, params: dict[str, Any]) -> Iterator[dict[str, Any]]:
        since = int(params["filtering"][0]["value"])
        self.asked[ad_id] = since
        if ad_id == self.fail_on:
            raise RuntimeError("Graph API error 100: invalid parameter")
        for lead_id, created in self.leads.get(ad_id, []):
            if int(datetime.strptime(created, "%Y-%m-%dT%H:%M:%S%z").timestamp()) > since:
                yield {"id": lead_id, "ad_id": ad_id, "created_time": created}


def _resource(fetch: Recorder) -> Any:
    accounts = {ACCOUNT: FakeAccount()}
    return leads_resource(accounts, 100, lambda _name, items: items, fetch, {ACCOUNT: LA})


def test_a_second_identical_run_asks_each_ad_from_its_own_newest_lead_less_the_overlap(
    tmp_path: Path,
) -> None:
    first_ad, second_ad, third_ad = (a["id"] for a in fixture_rows("ads"))
    leads = {
        first_ad: [("L1", "2026-10-02T01:30:00+0800"), ("L2", "2026-10-03T08:00:00+0000")],
        second_ad: [("L3", "2026-10-01T09:00:00+0000")],
    }
    pipeline = _pipeline(tmp_path)
    pipeline.run(_resource(Recorder(leads)))
    assert pipeline.last_trace.last_normalize_info.row_counts["leads"] == 3

    again = Recorder(leads)
    pipeline.run(_resource(again))

    def epoch(text: str) -> int:
        return int((datetime.strptime(text, "%Y-%m-%dT%H:%M:%S%z") - CURSOR_OVERLAP).timestamp())

    assert again.asked == {
        first_ad: epoch("2026-10-03T08:00:00+0000"),
        second_ad: epoch("2026-10-01T09:00:00+0000"),
        third_ad: int(INITIAL_CREATED_TIME.timestamp()),  # no lead yet: still from the beginning
    }
    # Only the newest lead of each ad is inside its own overlap: fetched again, merged on the id.
    assert pipeline.last_trace.last_normalize_info.row_counts["leads"] == 2
    (source_state,) = pipeline.state["sources"].values()  # a standalone resource: named by dlt
    asked = source_state["resources"]["leads"][STATE_KEY]
    assert set(asked) == {first_ad, second_ad}
    assert datetime.fromisoformat(asked[first_ad]) == datetime(2026, 10, 3, 8, tzinfo=UTC)


def test_a_run_that_fails_part_way_keeps_no_cursor_and_the_next_asks_every_ad_again(tmp_path: Path) -> None:
    """Not a pacer stop but an error on the second ad: nothing loads, so no cursor may move either, or the
    first ad's leads would be skipped for good."""
    first_ad, second_ad, _ = (a["id"] for a in fixture_rows("ads"))
    leads = {first_ad: [("L1", "2026-10-02T10:00:00+0000")], second_ad: [("L2", "2026-10-02T11:00:00+0000")]}
    pipeline = _pipeline(tmp_path, "meta_leads_fail")
    with pytest.raises(PipelineStepFailed):
        pipeline.run(_resource(Recorder(leads, fail_on=second_ad)))
    assert not pipeline.has_pending_data

    retry = Recorder(leads)
    pipeline.run(_resource(retry))
    assert set(retry.asked.values()) == {int(INITIAL_CREATED_TIME.timestamp())}
    assert pipeline.last_trace.last_normalize_info.row_counts["leads"] == 2


def test_a_lead_created_in_a_non_utc_offset_moves_the_cursor_by_its_utc_instant(tmp_path: Path) -> None:
    first_ad = fixture_rows("ads")[0]["id"]
    pipeline = _pipeline(tmp_path, "meta_leads_offset")
    pipeline.run(_resource(Recorder({first_ad: [("L1", "2026-10-02T01:30:00+0800")]})))
    again = Recorder({})
    pipeline.run(_resource(again))
    expected = datetime(2026, 10, 1, 17, 30, tzinfo=UTC) - timedelta(hours=1)
    assert again.asked[first_ad] == int(expected.timestamp())


def test_hostile_answers_round_trip_as_json_and_are_counted() -> None:
    answers = [
        {"name": "full_name", "values": ['Zoë "Q" O\'Brien \\ 😀']},
        {"name": "notes", "values": ["line1\nline2", "</script><script>alert(1)</script>"]},
        {"name": "empty", "values": []},
    ]
    row = shape_lead(ACCOUNT, {"id": "1", "created_time": "2026-10-01T00:00:00+0000", "field_data": answers})
    assert json.loads(row["field_data"]) == answers and row["field_count"] == 3
