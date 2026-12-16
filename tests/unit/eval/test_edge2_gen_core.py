"""Round-2 edge cases of the keyed generator, the whole-number split, the campaign day and its breakdowns,
the calendar, and the Twenty stamps: large totals, non-numbers, the September and end-date boundaries, a
timestamp filtered by a period, the sync instant as an edge, and worlds built at the same time. Also guards
the round-1 fixes (``rng.split`` on a negative weight, ``Period`` on a ``datetime``, ``crm._stamps``)."""

from __future__ import annotations

import math
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from datetime import date, datetime, timedelta

import pytest

from omw.eval.generate import build_world
from omw.eval.generate.campaigns import CAMPAIGNS, SEPTEMBER, Day, delivery, parts
from omw.eval.generate.crm import _moved, _stamps
from omw.eval.generate.rng import Rng, split
from omw.eval.generate.stripe import EPOCH
from omw.eval.world import END, NOW, SEP, Period, World

MEASURES = ("impressions", "clicks", "cents", "conversions")

# --- the whole-number split -----------------------------------------------------------------------------


@pytest.mark.xfail(
    strict=True,
    reason="BUG: split shares out in float arithmetic, so a total above 2**53 loses whole units: "
    "split(10**17 + 1, [1, 1, 1]) adds up to 10**17 - 1, not to the total",
)
@pytest.mark.parametrize("weights", [[1, 1, 1], [0.1, 0.2, 0.7]])
def test_split_of_a_total_beyond_float_precision_still_adds_up_exactly(weights: list[float]) -> None:
    """The docstring promises whole numbers "that add up to it exactly"; a Python int has no ceiling."""
    for total in (10**17 + 1, 2**60 + 3):
        assert sum(split(total, weights)) == total, total


@pytest.mark.parametrize("weights", [[math.nan, 1.0], [1.0, math.nan], [math.inf, 1.0]])
def test_split_refuses_a_weight_that_is_not_a_number(weights: list[float]) -> None:
    with pytest.raises(ValueError):
        split(5, weights)


def test_split_takes_a_negative_zero_weight_as_zero_after_the_negative_weight_fix() -> None:
    """Round 1 made a negative weight an error; ``-0.0`` is not below zero and must still share out."""
    assert split(4, [-0.0, 1.0]) == [0, 4]
    assert split(0, [-0.0, 2.0, 1.0]) == [0, 0, 0]


# --- the keyed generator --------------------------------------------------------------------------------


@pytest.mark.xfail(
    strict=True,
    reason="BUG: Rng joins its keys with '|' unescaped, so the keys ('a|b',) and ('a', 'b') draw the "
    "same number; a key holding '|' (a campaign name like 'Widgets | Prospecting') aliases another",
)
def test_two_different_key_tuples_never_draw_the_same_number() -> None:
    """A draw "depends on *what* it is" (``rng.py``): two different keys are two different things."""
    rng = Rng(20260601)
    assert rng.unit("Widgets | Prospecting", "clicks") != rng.unit("Widgets ", " Prospecting", "clicks")
    assert rng.unit("a|b") != rng.unit("a", "b")


# --- a campaign day and its breakdowns ------------------------------------------------------------------


def test_parts_add_up_to_their_day_on_every_measure_whatever_the_keys() -> None:
    rng = Rng(3)
    for n in range(120):
        day = Day(1000 + n, 37 + n, 12345 + 7 * n, n % 9)
        members = parts(rng, day, [0.5, 0.3, 0.2], "k", n)
        summed = Day(*(sum(getattr(member, name) for member in members) for name in MEASURES))
        assert summed == day, n
        assert all(getattr(member, name) >= 0 for member in members for name in MEASURES)


@pytest.mark.xfail(
    strict=True,
    reason="BUG: parts splits impressions and clicks with separate jitter, so on a day whose clicks are "
    "close to its impressions a breakdown member gets more clicks than impressions",
)
def test_a_breakdown_member_never_gets_more_clicks_than_impressions() -> None:
    """``Day(4, 4, ...)`` is a valid campaign day (every impression clicked); a creative of it that was
    clicked more often than it was shown is not."""
    day = Day(4, 4, 100, 1)
    impossible = [
        (n, member)
        for n in range(200)
        for member in parts(Rng(20260601), day, [0.57, 0.43], "creatives", n)
        if member.clicks > member.impressions
    ]
    assert impossible == []


def test_the_september_budget_change_starts_on_the_first_and_not_a_day_before() -> None:
    rng = Rng(20260601)
    campaign = next(c for c in CAMPAIGNS if c.september != 1.0)
    doubled, flat = replace(campaign, september=2.0), replace(campaign, september=1.0)
    eve = SEPTEMBER - timedelta(days=1)
    assert delivery(rng, doubled, eve) == delivery(rng, flat, eve)
    more, same = delivery(rng, doubled, SEPTEMBER), delivery(rng, flat, SEPTEMBER)
    assert more is not None and same is not None
    assert 2 * same.impressions <= more.impressions <= 2 * same.impressions + 1


def test_a_campaign_ending_inside_the_window_delivers_on_its_last_day_and_never_after() -> None:
    rng = Rng(20260601)
    stop = date(2026, 8, 15)
    ending = replace(CAMPAIGNS[0], end=stop)
    assert delivery(rng, ending, stop) == delivery(rng, CAMPAIGNS[0], stop) is not None
    assert delivery(rng, ending, stop + timedelta(days=1)) is None


# --- the calendar ---------------------------------------------------------------------------------------


def test_a_period_after_a_leap_day_reaches_back_over_it() -> None:
    first_of_march = Period(date(2028, 3, 1), date(2028, 3, 1))
    assert first_of_march.previous() == Period(date(2028, 2, 29), date(2028, 2, 29))
    february = Period(date(2028, 2, 1), date(2028, 2, 29))
    assert february.days == 29 and february.previous() == Period(date(2028, 1, 3), date(2028, 1, 31))
    assert date(2028, 2, 29) in february and datetime(2028, 2, 29, 23, 59, 59) in february


def test_rows_filters_a_timestamp_column_by_a_period_at_both_midnights() -> None:
    """Round 1 let ``Period`` answer for a ``datetime``; ``World.rows`` filters through it, so a column of
    timestamps is cut on its days, edges included."""
    world = World(seed=1)
    stamps = (
        datetime(2026, 8, 31, 23, 59, 59, 999999),
        datetime(2026, 9, 1, 0, 0),
        datetime(2026, 9, 30, 23, 59, 59, 999999),
        datetime(2026, 10, 1, 0, 0),
    )
    world.add("t", [{"at": at, "n": n} for n, at in enumerate(stamps)])
    assert [row["n"] for row in world.rows("t", at=SEP)] == [1, 2]
    assert [row["n"] for row in world.rows("t", at=SEP.previous())] == [0]


# --- the Twenty stamps (round-1 fix) --------------------------------------------------------------------


def test_a_deletion_due_exactly_at_the_sync_is_stamped_and_one_a_microsecond_later_is_not() -> None:
    created = NOW - timedelta(days=3)
    assert _stamps(created, deleted=True)["deleted_at"] == NOW
    assert _stamps(created + timedelta(microseconds=1), deleted=True)["deleted_at"] == EPOCH
    assert _stamps(created, deleted=False)["deleted_at"] == EPOCH


def test_a_touch_still_to_come_is_capped_at_the_sync_and_never_before_creation() -> None:
    created = NOW - timedelta(hours=5)
    stamps = _stamps(created)
    assert stamps["updated_at"] == NOW and stamps["created_at"] <= stamps["updated_at"]
    later = _stamps(NOW - timedelta(days=10), last=NOW + timedelta(days=2))
    assert later["updated_at"] == NOW
    pending = _stamps(NOW - timedelta(days=10), deleted=True, last=NOW - timedelta(minutes=30))
    assert pending["deleted_at"] == EPOCH  # an hour after the last change is after the sync


def test_a_last_change_inside_the_first_day_does_not_pull_the_stamps_back() -> None:
    created = datetime(2026, 7, 1, 9, 0)
    early = _stamps(created, deleted=True, last=created + timedelta(hours=2))
    assert early["updated_at"] == created + timedelta(days=1)
    assert early["deleted_at"] == created + timedelta(days=3)
    late = _stamps(created, deleted=True, last=created + timedelta(days=5))
    assert late["updated_at"] == created + timedelta(days=5)
    assert late["deleted_at"] == created + timedelta(days=5, hours=1)
    for stamps in (early, late):
        assert stamps["created_at"] < stamps["updated_at"] < stamps["deleted_at"] <= NOW


@pytest.mark.xfail(
    strict=True,
    reason="BUG: _moved caps the move at 18:00 on the last calendar day, so a deal created on 30 "
    "September at 18:00 or later moves out of NEW at or before the moment it was created",
)
def test_a_deal_created_late_on_the_last_day_moves_after_it_was_created() -> None:
    """Deals are created up to 18:03 on the last day (hour 8-18, minute = slot); the move is "one to thirty
    days after it was created", and in any case after it."""
    for minute in range(4):
        created = datetime(END.year, END.month, END.day, 18, minute)
        for n in range(20):
            assert _moved(Rng(20260601), created, ("opportunity", n)) > created, (minute, n)


# --- the whole world, built twice at once ---------------------------------------------------------------


def test_worlds_built_at_the_same_time_on_threads_are_identical_to_one_built_alone(world: World) -> None:
    """Nothing in the generator is shared mutable state: three builds racing each other give the session's
    world, campaign keys and hand-set mappings included."""
    with ThreadPoolExecutor(max_workers=3) as pool:
        built = list(pool.map(build_world, [world.seed] * 3))
    for other in built:
        assert other.campaign_keys == world.campaign_keys
        assert other.manual_keys == world.manual_keys
        assert other.tables == world.tables and other.raw == world.raw
