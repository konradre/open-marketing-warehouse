"""Edge cases of schedule lines, their slots across day, week, year and zone boundaries, and the plan."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta, timezone

import pytest

from omw.scheduler.jobs import (
    SOURCES,
    build_plan,
    checked_sources,
    configured_schedule,
    enabled_sources,
    intraday_budgets,
    read_plan,
)
from omw.scheduler.schedule import WEEKDAYS, Schedule, ScheduleError, parse

SUNDAY = datetime(2026, 11, 22, 3, 15, tzinfo=UTC)
"""A Sunday, exactly at 03:15 UTC."""


@pytest.mark.parametrize(
    "spec",
    ["00:00", "23:59", "*:00", "*:59", "sun 03:15", "mon,thu 06:05", "mon,tue,wed,thu,fri,sat 03:15"],
)
def test_a_schedule_reads_back_from_its_own_rendering(spec: str) -> None:
    schedule = parse(spec)
    assert schedule is not None
    assert parse(str(schedule)) == schedule


def test_weekday_names_are_case_blind_order_free_and_deduplicated() -> None:
    assert parse("THU,Mon,mon 06:05") == Schedule(6, 5, frozenset({0, 3}))
    assert str(parse("thu,mon 06:05")) == "mon,thu 06:05"  # rendered in week order
    every = parse(",".join(WEEKDAYS) + " 03:15")
    assert every == Schedule(3, 15) and every.daily and str(every) == "03:15"


def test_surrounding_space_is_ignored_and_several_spaces_separate_days_from_time() -> None:
    assert parse("  sun    03:15  ") == Schedule(3, 15, frozenset({6}))
    assert parse("\t03:15\n") == Schedule(3, 15)


@pytest.mark.parametrize(
    "bad",
    ["24:00", "23:60", "-1:00", "123:00", "3:5", "03:5", "sun,03:15", "sun, mon 03:15", "sun 24:00", "*:*"],
)
def test_out_of_range_or_malformed_times_are_refused(bad: str) -> None:
    with pytest.raises(ScheduleError, match="cannot read the schedule"):
        parse(bad)


def test_midnight_is_hour_zero_not_every_hour() -> None:
    midnight = parse("00:00")
    assert midnight == Schedule(0, 0) and not midnight.hourly
    noon = datetime(2026, 11, 18, 12, 0, tzinfo=UTC)
    assert midnight.latest(noon) == datetime(2026, 11, 18, 0, 0, tzinfo=UTC)
    assert midnight.next(noon) == datetime(2026, 11, 19, 0, 0, tzinfo=UTC)
    assert midnight.on_calendar() == "*-*-* 00:00:00 UTC"


def test_a_weekly_slot_one_second_early_reaches_back_a_full_week() -> None:
    weekly = parse("sun 03:15")
    assert weekly is not None
    assert weekly.latest(SUNDAY - timedelta(seconds=1)) == SUNDAY - timedelta(days=7)
    assert weekly.latest(SUNDAY) == SUNDAY
    assert weekly.next(SUNDAY) == SUNDAY + timedelta(days=7)  # at the slot, the next one is a week on
    assert weekly.next(SUNDAY - timedelta(seconds=1)) == SUNDAY


def test_slots_cross_month_year_and_leap_day_boundaries() -> None:
    daily = parse("23:30")
    assert daily is not None
    assert daily.latest(datetime(2027, 1, 1, 0, 10, tzinfo=UTC)) == datetime(2026, 12, 31, 23, 30, tzinfo=UTC)
    assert daily.next(datetime(2026, 12, 31, 23, 31, tzinfo=UTC)) == datetime(2027, 1, 1, 23, 30, tzinfo=UTC)
    assert daily.latest(datetime(2028, 3, 1, 1, 0, tzinfo=UTC)) == datetime(2028, 2, 29, 23, 30, tzinfo=UTC)
    hourly = parse("*:50")
    assert hourly is not None
    assert hourly.latest(datetime(2027, 1, 1, 0, 0, tzinfo=UTC)) == datetime(2026, 12, 31, 23, 50, tzinfo=UTC)
    assert hourly.next(datetime(2026, 12, 31, 23, 55, tzinfo=UTC)) == datetime(2027, 1, 1, 0, 50, tzinfo=UTC)


def test_weekdays_are_utc_weekdays_whatever_zone_the_clock_is_in() -> None:
    weekly = parse("sun 03:15")
    assert weekly is not None
    # Monday 01:00 in Tokyo is Sunday 16:00 UTC: Sunday's slot that day has already passed.
    tokyo_monday = datetime(2026, 11, 23, 1, 0, tzinfo=timezone(timedelta(hours=9)))
    assert weekly.latest(tokyo_monday) == SUNDAY
    # Saturday 22:30 in New York is Sunday 03:30 UTC: the slot fired a quarter of an hour ago.
    new_york_saturday = datetime(2026, 11, 21, 22, 30, tzinfo=timezone(timedelta(hours=-5)))
    assert weekly.latest(new_york_saturday) == SUNDAY
    # Saturday 22:00 in New York is Sunday 03:00 UTC: still last week's.
    earlier = datetime(2026, 11, 21, 22, 0, tzinfo=timezone(timedelta(hours=-5)))
    assert weekly.latest(earlier) == SUNDAY - timedelta(days=7) and weekly.next(earlier) == SUNDAY


def test_slots_come_back_in_utc_whatever_zone_went_in() -> None:
    india = timezone(timedelta(hours=5, minutes=30))
    now = datetime(2026, 11, 18, 9, 0, tzinfo=india)  # 03:30 UTC
    for spec in ("03:15", "*:20", "wed 03:15"):
        schedule = parse(spec)
        assert schedule is not None
        assert schedule.latest(now).tzinfo == UTC and schedule.next(now).tzinfo == UTC, spec
    hourly = parse("*:20")
    assert hourly is not None
    # A half-hour zone must not shift an hourly slot by thirty minutes.
    assert hourly.latest(now) == datetime(2026, 11, 18, 3, 20, tzinfo=UTC)
    assert hourly.next(now) == datetime(2026, 11, 18, 4, 20, tzinfo=UTC)


def test_without_removes_days_and_none_is_left_when_every_day_goes() -> None:
    weekly = Schedule(3, 15, frozenset({6}))
    assert weekly.without(frozenset({6})) is None
    assert weekly.without(frozenset()) == weekly
    assert Schedule(3, 15).without(frozenset({0, 6})) == Schedule(3, 15, frozenset({1, 2, 3, 4, 5}))


def test_a_reconcile_on_two_days_takes_both_from_the_daily_re_pull() -> None:
    plan = {p.job.name: p.schedule for p in build_plan({"meta_ads_weekly": "mon,thu 02:00"})}
    assert plan["meta_ads_weekly"].weekdays == frozenset({0, 3})
    assert plan["meta_ads_daily"].weekdays == frozenset({1, 2, 4, 5, 6})
    assert plan["meta_ads_daily"].hour == 3 and plan["meta_ads_daily"].minute == 15  # its own time is kept


def test_a_daily_re_pull_moved_onto_the_reconcile_day_only_is_dropped() -> None:
    names = {p.job.name for p in build_plan({"meta_ads_daily": "sun 05:00"})}
    assert "meta_ads_daily" not in names and "meta_ads_weekly" in names


def test_every_meta_job_off_takes_meta_out_of_the_checks() -> None:
    plan = build_plan({"meta_ads_daily": "off", "meta_ads_weekly": "off", "meta_ads_today": "off"})
    assert "meta_ads" not in enabled_sources(plan)
    budgets, sources = checked_sources({"meta_ads": 30.0, "ga4": 30.0}, plan)
    assert budgets == {"ga4": 30.0} and sources == {"ga4"}


def test_without_budgets_every_enabled_source_is_checked_and_nothing_else() -> None:
    plan = build_plan({"linkedin_ads": "off"})
    budgets, sources = checked_sources(None, plan)
    assert budgets is None and sources == set(SOURCES) - {"linkedin_ads"}
    # A budget for a source the job table does not know stays out of the expiry set too.
    budgets, sources = checked_sources({"ga4": 30.0, "made_up": 1.0}, plan)
    assert budgets == {"ga4": 30.0} and sources == {"ga4"}


def test_every_job_off_leaves_an_empty_plan() -> None:
    off = build_plan({p.job.name: "off" for p in build_plan()})
    assert off == [] and enabled_sources(off) == set()


def test_a_toml_value_that_is_not_a_string_is_an_error_not_a_default() -> None:
    with pytest.raises(ScheduleError, match="cannot read the schedule"):
        build_plan({"ga4": 315})


def test_the_intraday_budgets_follow_the_scheduled_today_jobs() -> None:
    plan = build_plan({"meta_ads_today": "off", "ga4_today": "off"})
    budgets = intraday_budgets(plan)
    assert set(budgets) == {"google_ads", "stripe"}
    assert all(hours == 3.0 for hours in budgets.values())
    every_today_off = build_plan(
        {"meta_ads_today": "off", "google_ads_today": "off", "ga4_today": "off", "stripe_today": "off"}
    )
    assert intraday_budgets(every_today_off) == {}  # Twenty is hourly but has no `today` job


def test_a_job_set_through_the_environment_is_read_when_the_table_lacks_it(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from omw.scheduler import jobs

    real_get = jobs.dlt.config.get

    def without_table(key: str, *args: object) -> object:
        return None if key == "schedule" else real_get(key, *args)

    monkeypatch.setattr(jobs.dlt.config, "get", without_table)
    monkeypatch.setenv("SCHEDULE__LINKEDIN_ADS", "off")
    monkeypatch.setenv("SCHEDULE__TWENTY", "09:30")
    found = configured_schedule()
    assert (found["linkedin_ads"], found["twenty"]) == ("off", "09:30")
    plan = {p.job.name: p.schedule for p in read_plan()}
    assert "linkedin_ads" not in plan and plan["twenty"] == Schedule(9, 30)


@pytest.mark.xfail(
    strict=True,
    reason="BUG: SCHEDULE__<JOB> in the environment is ignored for every job config.toml names",
)
def test_the_environment_overrides_the_committed_schedule_table(monkeypatch: pytest.MonkeyPatch) -> None:
    """dlt reads the environment before config.toml, and the docstring promises ``SCHEDULE__<JOB>``. The
    committed ``.dlt/config.toml`` names every job, so an operator turning LinkedIn off from the environment
    (a container's env file) must see it off, not still synced at 04:45."""
    monkeypatch.setenv("SCHEDULE__LINKEDIN_ADS", "off")
    monkeypatch.setenv("SCHEDULE__GA4", "05:45")
    found = configured_schedule()
    assert found["linkedin_ads"] == "off" and found["ga4"] == "05:45"
    plan = {p.job.name: p.schedule for p in read_plan()}
    assert "linkedin_ads" not in plan and plan["ga4"] == Schedule(5, 45)
