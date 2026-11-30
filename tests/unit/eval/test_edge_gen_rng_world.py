"""Edge cases of the keyed generator, the whole-number split, the calendar and the world container, and the
promise that a seed builds the same world wherever and however it is built (``generate/rng.py``,
``world.py``, README "The seed": "adding a campaign does not move the numbers of the others")."""

from __future__ import annotations

import time
from collections import Counter
from dataclasses import replace
from datetime import date, datetime

import pytest

from omw.eval.generate import ads as ads_module
from omw.eval.generate import build_world
from omw.eval.generate import campaigns as campaigns_module
from omw.eval.generate import crm as crm_module
from omw.eval.generate.ads import build_ads
from omw.eval.generate.campaigns import CAMPAIGNS, delivery
from omw.eval.generate.rng import Rng, split
from omw.eval.world import END, JUN, LAST_7, Q3, SEP, START, YESTERDAY, Period, World, days

# --- the keyed generator --------------------------------------------------------------------------------


def test_integer_stays_inside_its_bounds_and_reaches_both_ends() -> None:
    rng = Rng(11)
    drawn = {rng.integer(1, 4, "k", n) for n in range(400)}
    assert drawn == {1, 2, 3, 4}
    assert {rng.integer(7, 7, "single", n) for n in range(50)} == {7}


def test_pick_reaches_every_option_and_never_leaves_the_sequence() -> None:
    rng = Rng(3)
    options = ("a", "b", "c")
    assert Counter(rng.pick(options, "p", n) for n in range(300)).keys() == set(options)


def test_weighted_never_picks_a_zero_weight_option_and_follows_the_weights() -> None:
    rng = Rng(5)
    options = (("never", 0.0), ("rare", 0.1), ("common", 0.9), ("also_never", 0.0))
    picks = Counter(rng.weighted(options, "w", n) for n in range(4000))
    assert set(picks) == {"rare", "common"}
    assert 0.07 < picks["rare"] / 4000 < 0.13


def test_chance_of_zero_never_fires_and_of_one_always_does() -> None:
    rng = Rng(9)
    assert not any(rng.chance(0.0, "c", n) for n in range(200))
    assert all(rng.chance(1.0, "c", n) for n in range(200))


def test_jitter_moves_each_weight_by_at_most_the_spread_and_zero_spread_keeps_them() -> None:
    rng = Rng(2)
    weights = [0.5, 0.3, 0.2]
    for n in range(50):
        moved = rng.jitter(weights, 0.25, "j", n)
        assert all(w * 0.75 <= m <= w * 1.25 for w, m in zip(weights, moved, strict=True))
    assert rng.jitter(weights, 0.0, "j") == weights


def test_a_draw_is_the_same_for_the_same_keys_on_a_fresh_generator() -> None:
    assert Rng(20260601).unit("meta_ads", "1", date(2026, 9, 1), "clicks") == Rng(20260601).unit(
        "meta_ads", "1", date(2026, 9, 1), "clicks"
    )
    assert Rng(1).between(10.0, 10.0, "x") == 10.0


# --- the whole-number split -----------------------------------------------------------------------------


def test_split_breaks_a_tie_towards_the_first_member() -> None:
    assert split(2, [1, 1, 1]) == [1, 1, 0]
    assert split(1, [1, 1]) == [1, 0]


def test_split_gives_nothing_to_a_zero_weight_member() -> None:
    assert split(3, [0, 0, 1]) == [0, 0, 3]
    assert split(10, [0, 1, 1])[0] == 0


def test_split_of_a_large_total_with_tiny_weights_still_adds_up() -> None:
    parts = split(10**9 + 7, [1e-9, 3e-9, 2e-9])
    assert sum(parts) == 10**9 + 7 and min(parts) >= 0


def test_split_rejects_all_zero_weights() -> None:
    with pytest.raises(ValueError, match="positive"):
        split(4, [0.0, 0.0])


@pytest.mark.xfail(
    strict=True,
    reason="BUG: split() checks only that the weights' sum is positive, so a negative weight yields a "
    "negative part",
)
def test_split_rejects_a_negative_weight_instead_of_returning_a_negative_part() -> None:
    """The error message says "weights must be positive" and the docstring promises whole numbers that a
    breakdown grain can sum to its parent with; a negative impression count is neither."""
    with pytest.raises(ValueError, match="positive"):
        split(5, [-1.0, 2.0])


# --- the calendar ---------------------------------------------------------------------------------------


def test_the_window_has_every_day_once_from_start_to_end() -> None:
    window = days()
    assert window[0] == START and window[-1] == END and len(window) == len(set(window)) == 122
    assert days(YESTERDAY) == [END] and len(days(LAST_7)) == 7


def test_previous_keeps_the_length_across_month_and_quarter_edges() -> None:
    assert YESTERDAY.previous() == Period(date(2026, 9, 29), date(2026, 9, 29))
    assert Q3.previous().days == Q3.days and Q3.previous().end == JUN.end
    assert JUN.previous() == Period(date(2026, 5, 2), date(2026, 5, 31))


def test_a_period_holds_both_of_its_edges_and_not_the_days_beside_them() -> None:
    assert SEP.start in SEP and SEP.end in SEP
    assert date(2026, 8, 31) not in SEP and date(2026, 10, 1) not in SEP
    assert "2026-09-15" not in SEP and None not in SEP and 20260915 not in SEP


@pytest.mark.xfail(
    strict=True,
    reason="BUG: Period.__contains__ compares a datetime (a date subclass) with a date and raises TypeError",
)
def test_a_period_answers_for_a_timestamp_instead_of_raising() -> None:
    """``__contains__`` takes any object and returns a bool; a timestamp on a day of the period is inside
    it, one on the day after is not."""
    assert datetime(2026, 9, 15, 12, 0) in SEP
    assert datetime(2026, 10, 1, 0, 0) not in SEP


def test_period_sql_names_the_column_it_is_given() -> None:
    assert JUN.sql("paid_at") == "paid_at BETWEEN '2026-06-01' AND '2026-06-30'"
    assert JUN.iso() == {"start": "2026-06-01", "end": "2026-06-30"}


# --- the world container --------------------------------------------------------------------------------


def _small_world() -> World:
    world = World(seed=1)
    world.add(
        "t",
        [
            {"source": "a", "date": date(2026, 9, 1), "n": 1},
            {"source": "b", "date": date(2026, 8, 31), "n": 2},
            {"source": "a", "date": date(2026, 9, 30), "n": 3},
        ],
    )
    return world


def test_rows_filters_on_a_value_a_collection_a_period_and_a_predicate_together() -> None:
    world = _small_world()
    assert [r["n"] for r in world.rows("t", source="a")] == [1, 3]
    assert [r["n"] for r in world.rows("t", source={"a", "b"}, date=SEP)] == [1, 3]
    assert [r["n"] for r in world.rows("t", n=lambda v: v > 1, date=SEP)] == [3]
    assert world.rows("t", source="c") == []
    assert len(world.rows("t")) == 3


def test_rows_of_an_unknown_table_is_an_error_not_an_empty_answer() -> None:
    with pytest.raises(KeyError):
        _small_world().rows("not_a_view")


def test_add_appends_to_a_table_and_key_of_falls_back_to_a_qualified_id() -> None:
    world = _small_world()
    world.add("t", [{"source": "c", "date": START, "n": 4}])
    world.add_raw("r", [])
    assert len(world.tables["t"]) == 4 and world.raw["r"] == []
    world.campaign_keys[("meta_ads", "1")] = "widgets"
    assert world.key_of("meta_ads", "1") == "widgets"
    assert world.key_of("meta_ads", "2") == "meta_ads:2"


# --- determinism ----------------------------------------------------------------------------------------


def test_the_ads_of_a_seed_do_not_depend_on_the_host_time_zone(monkeypatch: pytest.MonkeyPatch) -> None:
    """Every number is a hash of the seed, an entity, a day and a field; nothing reads the host clock."""
    built = []
    for zone in ("UTC", "Pacific/Kiritimati", "America/Los_Angeles"):
        monkeypatch.setenv("TZ", zone)
        time.tzset()
        world = World(seed=20260601)
        build_ads(Rng(20260601), world)
        built.append((world.tables, world.raw))
    monkeypatch.undo()
    time.tzset()
    assert built[0] == built[1] == built[2]


def test_building_twice_in_one_process_gives_equal_worlds(world: World) -> None:
    assert build_world(world.seed).tables["stripe_revenue"] == world.tables["stripe_revenue"]


def test_another_seed_moves_every_source_not_only_the_ads(world: World) -> None:
    other = build_world(world.seed + 1)
    for table in (
        "google_ads_campaigns",
        "search_console_core",
        "ga4_core",
        "stripe_revenue",
        "twenty_pipeline",
    ):
        assert other.tables[table] != world.tables[table], table


def test_adding_a_campaign_does_not_move_the_numbers_of_the_others(monkeypatch: pytest.MonkeyPatch) -> None:
    before = World(seed=20260601)
    build_ads(Rng(20260601), before)

    extra = replace(CAMPAIGNS[0], campaign_id="23850000000000099", name="Extra Push", key="extra_push")
    more = (*CAMPAIGNS, extra)
    for module in (campaigns_module, ads_module, crm_module):
        monkeypatch.setattr(module, "CAMPAIGNS", more)
    after = World(seed=20260601)
    build_ads(Rng(20260601), after)

    for table, rows in before.tables.items():
        kept = [row for row in after.tables[table] if row.get("campaign_id") != extra.campaign_id]
        assert kept == rows, table
    assert any(row["campaign_id"] == extra.campaign_id for row in after.tables["meta_ads_campaigns"])


def test_a_campaign_delivers_nothing_outside_its_own_dates() -> None:
    rng = Rng(20260601)
    launch = next(c for c in CAMPAIGNS if c.source == "meta_ads" and c.key == "gadgets_launch")
    assert delivery(rng, launch, date(2026, 7, 12)) is None
    assert delivery(rng, launch, date(2026, 7, 13)) is not None
    assert delivery(rng, CAMPAIGNS[0], date(2026, 5, 31)) is None
    assert delivery(rng, CAMPAIGNS[0], date(2026, 10, 1)) is None
