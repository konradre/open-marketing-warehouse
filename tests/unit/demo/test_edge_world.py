"""Edge cases of the synthetic company and its fixture files: calendar bounds, money in minor units and
micros, UTC instants, snapshots that never show the future, and a generator that rewrites its output."""

from __future__ import annotations

import hashlib
import re
from datetime import UTC, date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import pytest

from omw.demo.fixtures import (
    FAULTS,
    Manifest,
    _twice,
    apply_fault,
    build_snapshot,
    generate,
    row_count,
)
from omw.demo.fixtures.common import epoch, epoch_ms, iso_offset, iso_z, money, parts, uuid
from omw.demo.fixtures.web import Traffic, _conversions
from omw.demo.funnel import Funnel, Signup, build_funnel
from omw.demo.world import (
    CAMPAIGNS,
    EUR_USD,
    MIN_DAYS,
    Calendar,
    Day,
    delivery,
    instant,
    reported,
    settled,
)
from omw.eval.generate.rng import Rng
from tests.unit.demo.conftest import TODAY, payload

TWO_DECIMALS = re.compile(r"^\d+\.\d{2}$")


def _digest(directory: Path) -> dict[str, str]:
    return {
        str(path.relative_to(directory)): hashlib.sha256(path.read_bytes()).hexdigest()
        for path in sorted(directory.rglob("*.json"))
    }


# ---- the calendar ---------------------------------------------------------------------------------------


def test_the_shortest_history_is_accepted_and_one_day_less_refused() -> None:
    calendar = Calendar(TODAY, MIN_DAYS)
    assert len(calendar.span("restated")) == MIN_DAYS
    with pytest.raises(ValueError, match=str(MIN_DAYS)):
        Calendar(TODAY, MIN_DAYS - 1)


def test_each_snapshot_ends_the_day_before_it_was_taken_oldest_first() -> None:
    calendar = Calendar(TODAY, 60)
    initial, restated = calendar.span("initial"), calendar.span("restated")
    assert initial[0] == restated[0] == calendar.start == TODAY - timedelta(days=60)
    assert initial[-1] == TODAY - timedelta(days=2) and restated[-1] == TODAY - timedelta(days=1)
    assert restated == sorted(restated) and len(set(restated)) == len(restated) == 60
    assert restated[:-1] == initial  # the restated snapshot adds exactly one day
    assert (calendar.day_at(0), calendar.day_at(1)) == (calendar.start, TODAY)


def test_the_calendar_crosses_a_year_end_and_a_leap_day() -> None:
    calendar = Calendar(date(2028, 3, 1), 70)
    days = calendar.span()
    assert date(2027, 12, 31) in days and date(2028, 1, 1) in days and date(2028, 2, 29) in days
    assert all((b - a).days == 1 for a, b in zip(days, days[1:], strict=False))


# ---- time and money helpers -----------------------------------------------------------------------------


def test_instants_are_utc_midnight_plus_seconds() -> None:
    moment = instant(date(2026, 3, 29), 3600 + 5)  # a European DST change day: UTC has none
    assert moment.tzinfo == UTC and moment == datetime(2026, 3, 29, 1, 0, 5, tzinfo=UTC)
    assert int(instant(date(2026, 3, 29)).timestamp()) % 86_400 == 0
    assert instant(date(2026, 3, 29), -1) == datetime(2026, 3, 28, 23, 59, 59, tzinfo=UTC)


def test_time_formats_convert_other_zones_to_utc_and_pass_none_through() -> None:
    perth = datetime(2026, 11, 18, 8, 30, tzinfo=timezone(timedelta(hours=8)))
    assert iso_z(perth) == "2026-11-18T00:30:00.000Z"
    assert iso_offset(perth) == "2026-11-18T00:30:00+0000"
    assert epoch(perth) == int(datetime(2026, 11, 18, 0, 30, tzinfo=UTC).timestamp())
    assert epoch_ms(perth) == epoch(perth) * 1000  # type: ignore[operator]
    assert iso_z(None) is None and epoch(None) is None


@pytest.mark.parametrize(
    ("cents", "text"), [(0, "0.00"), (5, "0.05"), (99, "0.99"), (100, "1.00"), (123_456, "1234.56")]
)
def test_money_writes_minor_units_as_two_decimals(cents: int, text: str) -> None:
    assert money(cents) == text


def test_uuid_is_stable_shaped_and_key_sensitive() -> None:
    first = uuid("person", 1)
    assert first == uuid("person", 1) != uuid("person", 2)
    assert re.fullmatch(r"[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-8[0-9a-f]{3}-[0-9a-f]{12}", first)


def test_parts_of_an_empty_day_are_empty_and_parts_always_add_up() -> None:
    rng = Rng(1)
    assert parts(rng, Day(0, 0, 0, 0), [0.5, 0.5], "k") == [Day(0, 0, 0, 0), Day(0, 0, 0, 0)]
    total = Day(1001, 37, 4567, 1)
    found = parts(rng, total, [0.7, 0.2, 0.1], "k")
    assert Day(*(sum(getattr(p, f) for p in found) for f in vars(total))) == total


# ---- delivery -------------------------------------------------------------------------------------------


def test_delivery_is_consistent_on_every_campaign_day() -> None:
    rng, calendar = Rng(7), Calendar(TODAY, MIN_DAYS)
    for campaign in CAMPAIGNS:
        for day in calendar.span():
            found = delivery(rng, calendar, campaign, day)
            if found is None:
                assert day < calendar.day_at(campaign.launch)
                continue
            assert 0 <= found.conversions <= found.clicks <= found.impressions
            assert found.cents >= 0


def test_nothing_is_reported_for_the_snapshot_day_itself_or_before_the_launch() -> None:
    rng, calendar = Rng(7), Calendar(TODAY, MIN_DAYS)
    late = next(c for c in CAMPAIGNS if c.launch > 0)
    assert reported(rng, calendar, late, calendar.start, TODAY) is None
    campaign = CAMPAIGNS[0]
    assert reported(rng, calendar, campaign, TODAY, TODAY) is None
    assert reported(rng, calendar, campaign, TODAY + timedelta(days=1), TODAY) is None
    assert reported(rng, calendar, campaign, calendar.start - timedelta(days=1), TODAY) is None


def test_a_reported_day_never_exceeds_its_settled_value_and_settles_monotonically() -> None:
    rng, calendar = Rng(7), Calendar(TODAY, MIN_DAYS)
    day = TODAY - timedelta(days=3)
    for campaign in CAMPAIGNS:
        final = delivery(rng, calendar, campaign, day)
        if final is None:
            continue
        previous = Day(0, 0, 0, 0)
        for age in range(1, 40):
            seen = reported(rng, calendar, campaign, day, day + timedelta(days=age))
            assert seen is not None
            for field in vars(final):
                assert getattr(previous, field) <= getattr(seen, field) <= getattr(final, field)
            previous = seen
        assert previous == final
    for source in ("meta_ads", "google_ads", "linkedin_ads"):
        assert settled(source, 1)[0] < 1.0 and settled(source, 365) == (1.0, 1.0)


# ---- the funnel's money into GA4 ------------------------------------------------------------------------


def _signup(number: int, currency: str, key: str = "", source: str = "") -> Signup:
    return Signup(
        number=number,
        at=instant(TODAY, 3600),
        key=key,
        utm_source=source,
        utm_medium="cpc" if key else "",
        currency=currency,
        plan="team",
        unit_amount=19900,
        quantity=2,
        name=f"Customer {number}",
        via="self_serve",
    )


def test_ga4_revenue_converts_eur_at_the_fixed_rate_and_lands_on_the_right_row() -> None:
    funnel = Funnel(Calendar(TODAY + timedelta(days=1), MIN_DAYS))
    funnel.signups = [
        _signup(1, "EUR"),  # unattributed: falls back to organic or direct
        _signup(2, "USD", "brand_search", "google"),
        _signup(3, "USD", "unknown_key", "google"),  # attributed, but no campaign row that day
    ]
    rows = [
        Traffic("brand_search", "google", "cpc", "Paid Search", 100),
        Traffic("(organic)", "google", "organic", "Organic Search", 100),
        Traffic("(direct)", "(direct)", "(none)", "Direct", 100),
    ]
    _conversions(funnel, TODAY, rows)
    assert rows[0].revenue_cents == 39_800 and rows[0].events == 1
    eur = int(39_800 * EUR_USD)
    assert sum(r.revenue_cents for r in rows[1:]) == eur + 39_800  # both fall back to organic or direct
    assert sum(r.events for r in rows[1:]) == 2 and sum(r.events for r in rows) == 3


# ---- the generated files: units and formats -------------------------------------------------------------


def test_google_ads_cost_is_in_micros_and_zero_conversions_are_left_out(demo_dir: Path) -> None:
    for chunk in payload(demo_dir, "restated", "google_ads", "campaigns_stream"):
        for row in chunk["results"]:
            metrics = row["metrics"]
            micros = metrics["costMicros"]
            assert isinstance(micros, str) and int(micros) % 10_000 == 0  # whole cents
            if "conversions" in metrics:
                assert metrics["conversions"] > 0
                assert metrics["conversionsValue"] == round(metrics["conversions"] * 139.0, 2)


def test_meta_and_linkedin_money_is_two_decimal_text(demo_dir: Path) -> None:
    for row in payload(demo_dir, "restated", "meta_ads", "insights_campaigns")["data"]:
        assert TWO_DECIMALS.match(row["spend"])
        assert ("cpc" in row) == (row["clicks"] != "0")
        assert ("ctr" in row) == (row["impressions"] != "0")
    for element in payload(demo_dir, "restated", "linkedin_ads", "ad_analytics")["elements"]:
        assert TWO_DECIMALS.match(element["costInLocalCurrency"])
        assert element["impressions"] > 0  # LinkedIn returns no element for an empty day


def test_stripe_amounts_are_whole_minor_units_that_balance(demo_dir: Path) -> None:
    for invoice in payload(demo_dir, "restated", "stripe", "invoices")["data"]:
        due, paid, left = invoice["amount_due"], invoice["amount_paid"], invoice["amount_remaining"]
        assert all(isinstance(value, int) for value in (due, paid, left))
        assert paid + left == due and invoice["currency"] in ("usd", "eur")
        assert (invoice["status"] == "paid") == (paid == due > 0)
        assert (invoice["status_transitions"]["paid_at"] is not None) == (invoice["status"] == "paid")
    for txn in payload(demo_dir, "restated", "stripe", "balance_transactions")["data"]:
        assert txn["net"] == txn["amount"] - txn["fee"]
        if txn["type"] == "refund":
            assert txn["amount"] < 0 and txn["fee"] == 0
        else:
            assert txn["fee"] == round(txn["amount"] * 0.029) + 30


def test_a_demo_subscription_is_canceled_exactly_when_it_has_ended(demo_dir: Path) -> None:
    """Stripe's semantics: ``ended_at`` is set once a subscription has ended, and only then is it
    ``canceled``; a ``canceled_at`` without an end would be a cancellation still scheduled."""
    subscriptions = payload(demo_dir, "restated", "stripe", "subscriptions")["data"]
    assert any(sub["status"] == "canceled" for sub in subscriptions)
    for sub in subscriptions:
        ended = sub["status"] == "canceled"
        assert (sub["ended_at"] is not None) == ended and (sub["canceled_at"] is not None) == ended
        if ended:
            assert sub["canceled_at"] <= sub["ended_at"]
        assert sub["cancel_at"] is None and sub["cancel_at_period_end"] is False


def test_twenty_amounts_are_whole_micros_in_an_upper_case_currency(demo_dir: Path) -> None:
    data = payload(demo_dir, "restated", "twenty", "opportunities")["data"]["opportunities"]
    for opportunity in data:
        amount = opportunity["amount"]
        assert amount["amountMicros"] % 1_000_000 == 0 and amount["currencyCode"] in ("USD", "EUR")
    companies = payload(demo_dir, "restated", "twenty", "companies")["data"]["companies"]
    assert any(c["annualRecurringRevenue"]["amountMicros"] is None for c in companies)


def test_timestamps_use_each_api_s_utc_spelling(demo_dir: Path) -> None:
    for name in ("companies", "people", "opportunities", "timeline_activities"):
        records = next(iter(payload(demo_dir, "restated", "twenty", name)["data"].values()))
        for record in records:
            for key in ("createdAt", "updatedAt"):
                assert re.fullmatch(r"\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d\.000Z", record[key])
    for lead in payload(demo_dir, "restated", "meta_ads", "leads")["data"]:
        assert lead["created_time"].endswith("+0000")


# ---- snapshots never show the future --------------------------------------------------------------------


def _snapshot(seed: int, snapshot: str) -> tuple[dict[str, Any], datetime]:
    calendar = Calendar(TODAY, MIN_DAYS)
    rng = Rng(seed)
    built = build_snapshot(rng, build_funnel(rng, calendar), snapshot)  # type: ignore[arg-type]
    return built, instant(calendar.as_of(snapshot))  # type: ignore[arg-type]


def _future_twenty(built: dict[str, Any], horizon: datetime) -> list[tuple[str, str, str]]:
    limit = iso_z(horizon) or ""
    found = []
    for listing in built["twenty"].values():
        for path, records in listing["data"].items():
            for record in records:
                for key in ("createdAt", "updatedAt", "deletedAt", "happensAt"):
                    value = record.get(key)
                    if value and value >= limit:
                        found.append((path, key, value))
    return found


SEEDS_WITH_LATE_ACTIVITY = ((109, "restated"), (117, "initial"), (169, "restated"))
"""Seeds whose last day before the snapshot has a stage move late in the evening (45 days to TODAY)."""


@pytest.mark.parametrize(("seed", "snapshot"), SEEDS_WITH_LATE_ACTIVITY)
def test_stripe_meta_and_linkedin_never_show_a_record_from_after_the_snapshot(
    seed: int, snapshot: str
) -> None:
    built, horizon = _snapshot(seed, snapshot)
    stamp = int(horizon.timestamp())
    for name in ("customers", "subscriptions", "invoices", "balance_transactions"):
        for obj in built["stripe"][name]["data"]:
            assert obj["created"] < stamp
            assert (obj.get("canceled_at") or 0) < stamp
            assert ((obj.get("status_transitions") or {}).get("paid_at") or 0) < stamp
    for lead in built["meta_ads"]["leads"]["data"]:
        assert lead["created_time"] < iso_offset(horizon)
    for lead in built["linkedin_ads"]["lead_form_responses"]["elements"]:
        assert lead["submittedAt"] < epoch_ms(horizon)


@pytest.mark.parametrize(("seed", "snapshot"), SEEDS_WITH_LATE_ACTIVITY)
def test_twenty_never_shows_a_record_from_after_the_snapshot(seed: int, snapshot: str) -> None:
    """A snapshot is every record in the state it had on the morning it was taken (module docstring of
    ``fixtures.twenty``): nothing created, updated or deleted at or after that instant."""
    built, horizon = _snapshot(seed, snapshot)
    assert _future_twenty(built, horizon) == []


# ---- generate: rewriting, refusing, faults --------------------------------------------------------------


def test_regenerating_without_the_fault_restores_the_clean_files(tmp_path: Path) -> None:
    clean, reused = tmp_path / "clean", tmp_path / "reused"
    generate(clean, TODAY, MIN_DAYS)
    generate(reused, TODAY, MIN_DAYS, fault="overcount")
    assert _digest(reused) != _digest(clean)
    generate(reused, TODAY, MIN_DAYS)
    assert _digest(reused) == _digest(clean)
    assert Manifest.read(reused).fault is None and Manifest.read(reused).expected_failures == set()


def test_a_history_too_short_writes_nothing(tmp_path: Path) -> None:
    out = tmp_path / "short"
    with pytest.raises(ValueError):
        generate(out, TODAY, MIN_DAYS - 1)
    assert not out.exists()


def test_an_unknown_fault_is_refused_before_anything_changes(demo_dir: Path) -> None:
    calendar = Calendar(TODAY, MIN_DAYS)
    payloads = {"ga4": {"channels": payload(demo_dir, "restated", "ga4", "channels")}}
    before = repr(payloads)
    with pytest.raises(ValueError, match="unknown fault"):
        apply_fault("nope", payloads, calendar)
    assert repr(payloads) == before
    assert "nope" not in FAULTS


@pytest.mark.parametrize(("value", "doubled"), [("0", "0"), ("12", "24"), ("1.25", "2.5"), ("0.0", "0.0")])
def test_a_fault_doubles_integer_and_decimal_metric_text(value: str, doubled: str) -> None:
    assert _twice(value) == doubled


@pytest.mark.parametrize(
    ("body", "count"),
    [
        ([], 0),
        ([{"results": []}, {}], 0),
        ([{"results": [1, 2]}, {"results": [3]}], 3),
        ({"rows": []}, 0),
        ({"elements": [1]}, 1),
        ({"data": {"companies": []}}, 0),
        ({"data": {}}, 0),
        ({"id": "act_1", "currency": "USD"}, 1),  # a single object
    ],
)
def test_row_count_reads_every_envelope(body: Any, count: int) -> None:
    assert row_count(body) == count


def test_a_manifest_without_a_fault_expects_no_failure(manifest: Manifest) -> None:
    assert manifest.fault is None and manifest.expected_failures == set()
    assert manifest.calendar == Calendar(TODAY, manifest.days)
