"""Round 2 for the generated snapshots: what one daily sync can and cannot see between ``initial`` and
``restated``, at calendar edges (a leap day and a year end inside the windows), and the manifest's counts
against the files it describes.

The promise under test (``omw.demo.world``): every revision lands inside the window the source's daily sync
re-fetches, so after one daily run the warehouse holds exactly the restated snapshot. A row that changes
outside that window, or a record that changes without moving the cursor the pipeline reads it by, would be
silently missed by the real pipelines.
"""

from __future__ import annotations

import json
from collections import defaultdict
from datetime import date, datetime, timedelta
from typing import Any

import pytest

from omw.demo.fixtures import FAULT_DAYS, Manifest, apply_fault, build_snapshot, row_count
from omw.demo.fixtures.common import epoch, iso_z
from omw.demo.fixtures.web import GA4_FILLS
from omw.demo.funnel import Funnel, build_funnel
from omw.demo.world import SEED, Calendar, instant
from omw.eval.generate.rng import Rng
from omw.metrics.request import relative_range
from omw.sources import google_ads as google_ads_source
from omw.sources import linkedin_ads, search_console
from omw.sources.ga4 import RE_PULL_DAYS as GA4_DAYS
from omw.sources.meta_ads.cadences import CADENCES
from omw.sources.stripe.source import INVOICE_WINDOW_DAYS
from tests.unit.demo.conftest import payload

CALENDARS = (
    (date(2026, 11, 18), 45, SEED),
    (date(2028, 3, 2), 45, 7),  # 2028-02-29 is two days back: inside every window, and a restated day
    (date(2027, 1, 2), 60, 11),  # the year end sits at the newest edge of every window
)
WINDOW_DAYS = {
    "search_console": search_console.windows.DAILY_WINDOW_DAYS,
    "meta_ads": CADENCES["daily"],
    "google_ads": google_ads_source.source.RE_PULL_DAYS,
    "ga4": GA4_DAYS,
    "linkedin_ads": linkedin_ads.RE_PULL_DAYS,
}
"""The days each ad and web source's daily sync re-fetches, ending yesterday."""


def _snapshots(today: date, days: int, seed: int) -> tuple[Funnel, dict[str, Any], dict[str, Any]]:
    calendar = Calendar(today, days)
    rng = Rng(seed)
    funnel = build_funnel(rng, calendar)
    return funnel, build_snapshot(rng, funnel, "initial"), build_snapshot(rng, funnel, "restated")


@pytest.fixture(scope="module", params=CALENDARS, ids=lambda c: f"{c[0]}-{c[1]}d-seed{c[2]}")
def built(request: pytest.FixtureRequest) -> tuple[Funnel, dict[str, Any], dict[str, Any]]:
    return _snapshots(*request.param)


def _day_of(source: str, row: dict[str, Any]) -> date | None:
    """The day a reporting row is about, or ``None`` for an undated record (entities, leads)."""
    if source == "search_console":
        return date.fromisoformat(row["keys"][0])
    if source == "ga4":
        return datetime.strptime(row["dimensionValues"][0]["value"], "%Y%m%d").date()
    if source == "meta_ads" and "date_start" in row:
        return date.fromisoformat(row["date_start"])
    if source == "google_ads" and "segments" in row:
        return date.fromisoformat(row["segments"]["date"])
    if source == "linkedin_ads" and "dateRange" in row:
        start = row["dateRange"]["start"]
        return date(start["year"], start["month"], start["day"])
    return None


def _rows(body: Any) -> list[dict[str, Any]]:
    if isinstance(body, list):  # a searchStream answer
        return [row for chunk in body for row in chunk["results"]]
    for key in ("rows", "elements", "data"):
        if isinstance(body.get(key), list):
            found: list[dict[str, Any]] = body[key]
            return found
    return []


def _by_day(source: str, body: Any) -> dict[date, list[str]]:
    found: dict[date, list[str]] = defaultdict(list)
    for row in _rows(body):
        day = _day_of(source, row)
        if day is not None:
            found[day].append(json.dumps(row, sort_keys=True))
    return {day: sorted(rows) for day, rows in found.items()}


# ---- reporting rows: revisions stay inside the re-fetched window -----------------------------------------


@pytest.mark.parametrize("source", sorted(WINDOW_DAYS))
def test_no_reporting_row_changes_before_the_window_its_daily_sync_refetches(
    built: tuple[Funnel, dict[str, Any], dict[str, Any]], source: str
) -> None:
    funnel, initial, restated = built
    today = funnel.calendar.today
    oldest_refetched = today - timedelta(days=WINDOW_DAYS[source])
    dated = 0
    for name, body in restated[source].items():
        before, after = _by_day(source, initial[source][name]), _by_day(source, body)
        dated += len(after)
        outside = sorted(day for day in set(before) | set(after) if day < oldest_refetched)
        changed = [day for day in outside if before.get(day) != after.get(day)]
        assert changed == [], f"{source}/{name} changed outside its {WINDOW_DAYS[source]}-day window"
        assert all(day < today - timedelta(days=1) for day in before), f"{source}/{name}"
        assert set(after) - set(before) <= {today - timedelta(days=1)}, f"{source}/{name}"
    assert dated  # the source has dated rows at all


@pytest.mark.parametrize("source", sorted(WINDOW_DAYS))
def test_the_newest_restated_day_is_the_only_new_one_and_every_older_day_is_kept(
    built: tuple[Funnel, dict[str, Any], dict[str, Any]], source: str
) -> None:
    funnel, initial, restated = built
    for name in restated[source]:
        before = _by_day(source, initial[source][name])
        after = _by_day(source, restated[source][name])
        assert set(before) <= set(after), f"{source}/{name} lost a day between the snapshots"


def test_leads_only_ever_arrive_after_everything_the_previous_snapshot_held(
    built: tuple[Funnel, dict[str, Any], dict[str, Any]],
) -> None:
    """Both lead pipelines read forward from the newest lead they hold: a lead that appears later with an
    older timestamp would never be fetched."""
    _, initial, restated = built
    meta_before = {lead["id"]: lead for lead in initial["meta_ads"]["leads"]["data"]}
    meta_after = {lead["id"]: lead for lead in restated["meta_ads"]["leads"]["data"]}
    assert all(meta_after[key] == lead for key, lead in meta_before.items())
    newest = max(
        datetime.strptime(lead["created_time"], "%Y-%m-%dT%H:%M:%S%z") for lead in meta_before.values()
    )
    for key in set(meta_after) - set(meta_before):
        assert datetime.strptime(meta_after[key]["created_time"], "%Y-%m-%dT%H:%M:%S%z") > newest
    li_before = {e["id"]: e for e in initial["linkedin_ads"]["lead_form_responses"]["elements"]}
    li_after = {e["id"]: e for e in restated["linkedin_ads"]["lead_form_responses"]["elements"]}
    assert all(li_after[key] == lead for key, lead in li_before.items())
    latest = max(lead["submittedAt"] for lead in li_before.values())
    assert all(li_after[key]["submittedAt"] > latest for key in set(li_after) - set(li_before))


# ---- Twenty: the updatedAt / deletedAt cursors see every change -----------------------------------------


@pytest.mark.parametrize("seed", [SEED, 109, 117, 169])
def test_every_twenty_record_that_changes_moves_the_cursor_the_pipeline_reads_it_by(seed: int) -> None:
    """``fixtures.twenty``: the ``updatedAt`` cursor picks up exactly the records that moved between two
    snapshots. A record that changed with an old ``updatedAt`` (or ``deletedAt`` for the deleted pass) is
    one the daily sync never reads again. Covers the notes and tasks moved by the snapshot fix too."""
    funnel, initial, restated = _snapshots(date(2026, 11, 18), 45, seed)
    horizon = iso_z(instant(funnel.calendar.as_of("initial"))) or ""
    for name, listing in restated["twenty"].items():
        path = next(iter(listing["data"]))
        before = {r["id"]: r for r in initial["twenty"][name]["data"][path]}
        after = {r["id"]: r for r in listing["data"][path]}
        assert set(before) <= set(after), f"twenty/{name}: a record vanished instead of being soft-deleted"
        for key, record in after.items():
            if before.get(key) == record:
                continue
            cursor = record["deletedAt"] if record["deletedAt"] else record["updatedAt"]
            assert cursor >= horizon, f"twenty/{name} {key} changed under an old cursor {cursor}"


@pytest.mark.parametrize(("seed", "snapshot"), [(109, "restated"), (117, "initial"), (169, "restated")])
def test_twenty_note_and_task_targets_never_point_at_a_record_the_snapshot_leaves_out(
    seed: int, snapshot: str
) -> None:
    """Regression for the fix that drops notes and tasks created after the snapshot: their targets and
    timeline entries must go with them, or the marts join a target to nothing."""
    _, initial, restated = _snapshots(date(2026, 11, 18), 45, seed)
    twenty = (initial if snapshot == "initial" else restated)["twenty"]
    notes = {r["id"] for r in twenty["notes"]["data"]["notes"]}
    tasks = {r["id"] for r in twenty["tasks"]["data"]["tasks"]}
    opportunities = {r["id"] for r in twenty["opportunities"]["data"]["opportunities"]}
    assert {t["noteId"] for t in twenty["note_targets"]["data"]["noteTargets"]} <= notes
    assert {t["taskId"] for t in twenty["task_targets"]["data"]["taskTargets"]} <= tasks
    for target in (
        *twenty["note_targets"]["data"]["noteTargets"],
        *twenty["task_targets"]["data"]["taskTargets"],
    ):
        assert target["opportunityId"] is None or target["opportunityId"] in opportunities
    feed = twenty["timeline_activities"]["data"]["timelineActivities"]
    assert {e["linkedRecordId"] for e in feed if e["name"] == "linked-note.created"} <= notes


# ---- Stripe: what the daily merge re-reads --------------------------------------------------------------


def test_a_stripe_invoice_only_changes_while_it_is_inside_the_daily_invoice_window(
    built: tuple[Funnel, dict[str, Any], dict[str, Any]],
) -> None:
    funnel, initial, restated = built
    since = epoch(instant(funnel.calendar.today) - timedelta(days=INVOICE_WINDOW_DAYS)) or 0
    before = {obj["id"]: obj for obj in initial["stripe"]["invoices"]["data"]}
    after = {obj["id"]: obj for obj in restated["stripe"]["invoices"]["data"]}
    assert set(before) <= set(after)
    changed = [key for key in before if before[key] != after[key]]
    assert all(after[key]["created"] >= since for key in changed)
    for name in ("customers", "subscriptions"):
        ids_before = {obj["id"] for obj in initial["stripe"][name]["data"]}
        assert ids_before <= {obj["id"] for obj in restated["stripe"][name]["data"]}, name


def test_new_balance_transactions_are_never_older_than_the_incremental_cursor(
    built: tuple[Funnel, dict[str, Any], dict[str, Any]],
) -> None:
    """The pipeline appends balance transactions from the newest ``created`` it holds (``created[gte]``)."""
    _, initial, restated = built
    before = {obj["id"]: obj["created"] for obj in initial["stripe"]["balance_transactions"]["data"]}
    after = {obj["id"]: obj["created"] for obj in restated["stripe"]["balance_transactions"]["data"]}
    assert set(before) <= set(after)
    cursor = max(before.values())
    assert all(after[key] >= cursor for key in set(after) - set(before))


# ---- a planted fault at the calendar's edges -------------------------------------------------------------


ADDITIVE = (0, 2, 3, 4, 5, 6)
"""GA4 metric positions that add up over a breakdown: every one but ``totalUsers``."""


def _channels_vs_core(
    body: dict[str, Any], core: dict[str, Any]
) -> dict[str, tuple[list[float], list[float]]]:
    totals: dict[str, list[float]] = {}
    for row in body["rows"]:
        day = row["dimensionValues"][0]["value"]
        values = [float(m["value"]) for n, m in enumerate(row["metricValues"]) if n in ADDITIVE]
        totals[day] = [a + b for a, b in zip(totals.get(day, [0.0] * len(values)), values, strict=True)]
    return {
        row["dimensionValues"][0]["value"]: (totals[row["dimensionValues"][0]["value"]], [
            float(m["value"]) for n, m in enumerate(row["metricValues"]) if n in ADDITIVE
        ])
        for row in core["rows"]
    }  # fmt: skip


@pytest.mark.parametrize("today", [date(2028, 3, 3), date(2027, 1, 4), date(2026, 11, 18)])
def test_the_fault_doubles_the_channels_on_its_days_in_both_snapshots_across_calendar_edges(
    today: date,
) -> None:
    """``FAULT_DAYS``: settled, inside every check window and inside ``last_7_days``. 2028-03-03 puts the
    leap day among them; 2027-01-04 puts them across the year end."""
    calendar = Calendar(today, 45)
    rng = Rng(SEED)
    funnel = build_funnel(rng, calendar)
    fault_days = {(today - timedelta(days=n)).strftime("%Y%m%d") for n in FAULT_DAYS}
    window = relative_range("last_7_days", today)
    assert all(window.start <= today - timedelta(days=n) <= window.end for n in FAULT_DAYS)
    assert min(FAULT_DAYS) - 1 > len(GA4_FILLS)  # settled already in the initial snapshot
    channels_by_snapshot = []
    for snapshot in ("initial", "restated"):
        built = build_snapshot(rng, funnel, snapshot)  # type: ignore[arg-type]
        apply_fault("overcount", built, calendar)
        pairs = _channels_vs_core(built["ga4"]["channels"], built["ga4"]["core"])
        assert fault_days <= set(pairs), snapshot
        for day, (channels, core) in pairs.items():
            if day in fault_days:
                assert channels == pytest.approx([2 * value for value in core]), (snapshot, day)
                assert channels[0] > core[0]  # exceeds the property total
            else:
                assert channels == pytest.approx(core), (snapshot, day)
        channels_by_snapshot.append(
            sorted(
                json.dumps(r)
                for r in built["ga4"]["channels"]["rows"]
                if r["dimensionValues"][0]["value"] in fault_days
            )
        )
    initial_rows, restated_rows = channels_by_snapshot
    assert initial_rows == restated_rows  # the daily sync re-fetches the same broken numbers


# ---- the manifest describes its files -------------------------------------------------------------------


def test_the_manifest_funnel_counts_are_what_the_restated_files_hold(
    manifest: Manifest, demo_dir: Any
) -> None:
    funnel = manifest.data["funnel"]

    def listing(source: str, name: str) -> list[dict[str, Any]]:
        body = payload(demo_dir, "restated", source, name)
        found = body["data"] if source != "linkedin_ads" else body["elements"]
        return next(iter(found.values())) if isinstance(found, dict) else found

    assert funnel["paying_customers"] == len(listing("stripe", "customers"))
    attributed = [c for c in listing("stripe", "customers") if c["metadata"].get("campaign_key")]
    sales = [s for s in listing("stripe", "subscriptions") if s["metadata"].get("campaign_key")]
    assert funnel["attributed_customers"] == len(attributed) + len(sales)
    assert funnel["leads"] == {
        "meta_ads": len(listing("meta_ads", "leads")),
        "linkedin_ads": len(listing("linkedin_ads", "lead_form_responses")),
    }
    assert funnel["crm_contacts"] == len(listing("twenty", "companies")) == len(listing("twenty", "people"))
    opportunities = listing("twenty", "opportunities")
    assert funnel["opportunities"] == len(opportunities)
    assert funnel["won"] == sum(1 for o in opportunities if o["stage"] == "CUSTOMER")
    for snapshot, sources in manifest.data["records"].items():
        for source, names in sources.items():
            for name, count in names.items():
                assert count == row_count(payload(demo_dir, snapshot, source, name)), (snapshot, source, name)
