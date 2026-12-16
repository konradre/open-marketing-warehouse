"""Round 2 of the schedule's edge cases: slot invariants over whole weeks, DST clocks, the plan's covering
rule against other features, and the environment overrides added in round 1."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from zoneinfo import ZoneInfo

import pytest

from omw.scheduler import systemd
from omw.scheduler.jobs import build_plan, read_plan
from omw.scheduler.schedule import Schedule, ScheduleError, parse

SPECS = ("03:15", "00:00", "23:59", "sun 03:15", "sat 23:59", "mon,thu 06:05", "*:50", "*:00")
NEW_YORK = ZoneInfo("America/New_York")


def instants(start: datetime, days: int, step_minutes: int = 7) -> list[datetime]:
    count = days * 24 * 60 // step_minutes
    return [start + timedelta(minutes=step_minutes * n, seconds=n % 61) for n in range(count)]


@pytest.mark.parametrize("spec", SPECS)
@pytest.mark.parametrize(
    "start",
    [datetime(2028, 2, 25, tzinfo=UTC), datetime(2026, 12, 28, tzinfo=UTC)],
    ids=["leap-february", "year-end"],
)
def test_latest_and_next_bracket_every_instant_with_no_slot_between(spec: str, start: datetime) -> None:
    """``latest(now) <= now < next(now)``, both on a scheduled weekday, and nothing fires in between: the slot
    after ``latest`` is ``next``. Swept every few minutes across a leap day and across a year end."""
    schedule = parse(spec)
    assert schedule is not None
    for now in instants(start, 9):
        latest, upcoming = schedule.latest(now), schedule.next(now)
        assert latest <= now < upcoming, (spec, now)
        assert latest.weekday() in schedule.weekdays and upcoming.weekday() in schedule.weekdays, (spec, now)
        assert (latest.second, latest.microsecond, upcoming.second, upcoming.microsecond) == (0, 0, 0, 0)
        assert schedule.next(latest) == upcoming, (spec, now)
        assert (
            schedule.latest(upcoming) == upcoming
            and schedule.latest(upcoming - timedelta(microseconds=1)) == latest
        )
        if schedule.hour is not None:
            assert (latest.hour, upcoming.hour) == (schedule.hour, schedule.hour)
        assert (latest.minute, upcoming.minute) == (schedule.minute, schedule.minute)


def test_a_weekly_slot_on_a_leap_day_is_found_from_both_sides() -> None:
    weekly = parse("sun 03:15")
    assert weekly is not None
    leap_sunday = datetime(2032, 2, 29, 3, 15, tzinfo=UTC)
    assert leap_sunday.weekday() == 6
    assert weekly.next(datetime(2032, 2, 28, 23, 0, tzinfo=UTC)) == leap_sunday
    assert weekly.latest(datetime(2032, 3, 1, 1, 0, tzinfo=UTC)) == leap_sunday
    assert weekly.next(leap_sunday) == datetime(2032, 3, 7, 3, 15, tzinfo=UTC)


def test_an_hourly_schedule_read_from_a_clock_that_falls_back_fires_once_per_utc_hour() -> None:
    """New York repeats 01:00-02:00 on 2026-11-01. Two different UTC hours carry the same local time; each has
    its own slot, and neither is lost or doubled."""
    hourly = parse("*:05")
    assert hourly is not None
    first = datetime(2026, 11, 1, 1, 30, tzinfo=NEW_YORK)  # EDT, 05:30 UTC
    second = datetime(2026, 11, 1, 1, 30, fold=1, tzinfo=NEW_YORK)  # EST, 06:30 UTC
    assert hourly.latest(first) == datetime(2026, 11, 1, 5, 5, tzinfo=UTC)
    assert hourly.latest(second) == datetime(2026, 11, 1, 6, 5, tzinfo=UTC)
    assert hourly.next(first) == hourly.latest(second)


def test_a_daily_slot_read_from_a_clock_that_springs_forward_stays_on_utc() -> None:
    """New York skips 02:00-03:00 on 2026-03-08; a 07:15 UTC job is 03:15 EDT that day and 02:15 EST the day
    before. The zone's jump changes the local time it fires at, never the instant."""
    daily = parse("07:15")
    assert daily is not None
    before = datetime(2026, 3, 8, 1, 59, tzinfo=NEW_YORK)  # 06:59 UTC
    after = datetime(2026, 3, 8, 3, 16, tzinfo=NEW_YORK)  # 07:16 UTC
    assert daily.next(before) == datetime(2026, 3, 8, 7, 15, tzinfo=UTC)
    assert daily.latest(after) == datetime(2026, 3, 8, 7, 15, tzinfo=UTC)
    assert daily.latest(before) == datetime(2026, 3, 7, 7, 15, tzinfo=UTC)


@pytest.mark.parametrize(
    "hostile",
    [
        "03:15; rm -rf /",
        "03:15:00",
        "sun 03:15 utc",
        "sun mon 03:15",
        "su 03:15",
        "sunday 03:15",
        "03:15 sun",
        "+3:15",
        "0x3:15",
        "03 :15",
        "*:5",
        "**:05",
        "sun\x0003:15",
        "9" * 400 + ":00",
    ],
)
def test_hostile_schedule_lines_are_refused_with_the_line_quoted(hostile: str) -> None:
    with pytest.raises(ScheduleError, match="cannot read the schedule"):
        parse(hostile)


@pytest.mark.parametrize("value", [True, False, 3.15, 315, ["03:15"], {"at": "03:15"}])
def test_a_toml_value_of_another_type_is_refused_not_defaulted(value: object) -> None:
    with pytest.raises(ScheduleError):
        build_plan({"ga4": value})


def test_the_plan_is_the_same_however_often_it_is_built() -> None:
    config = {"meta_ads_weekly": "mon,thu 02:00", "linkedin_ads": "off", "twenty": "05:00"}
    assert build_plan(config) == build_plan(dict(config)) == build_plan(config)
    assert config == {"meta_ads_weekly": "mon,thu 02:00", "linkedin_ads": "off", "twenty": "05:00"}


def test_a_daily_reconcile_drops_the_daily_re_pull_and_off_gives_it_every_day_back() -> None:
    daily_reconcile = {p.job.name for p in build_plan({"meta_ads_weekly": "02:00"})}
    assert "meta_ads_daily" not in daily_reconcile and "meta_ads_weekly" in daily_reconcile
    no_reconcile = {p.job.name: p.schedule for p in build_plan({"meta_ads_weekly": "off"})}
    assert no_reconcile["meta_ads_daily"] == Schedule(3, 15)


@pytest.mark.parametrize("weekly", ["sun 03:15", "mon,thu 02:00", "sat 23:59"])
def test_the_reconcile_and_the_re_pull_never_fire_on_the_same_utc_day(weekly: str) -> None:
    plan = {p.job.name: p.schedule for p in build_plan({"meta_ads_weekly": weekly})}
    week = datetime(2026, 11, 16, tzinfo=UTC)
    for day in range(14):
        at = week + timedelta(days=day, hours=23, minutes=59, seconds=59)
        fired = {
            name
            for name in ("meta_ads_weekly", "meta_ads_daily")
            if plan[name].latest(at).date() == at.date()
        }
        assert len(fired) == 1, (weekly, at, fired)


@pytest.mark.xfail(
    strict=True,
    reason="BUG: an hourly re-pull covered by the weekly reconcile keeps firing on the reconcile's day in "
    "the loop (Schedule.latest/next ignore weekdays when hour is None), while its systemd timer skips "
    "that day, and its rendering 'mon,...,sat *:15' cannot be parsed back",
)
def test_an_hourly_re_pull_skips_the_reconcile_day_in_the_loop_as_in_its_timer() -> None:
    plan = {p.job.name: p.schedule for p in build_plan({"meta_ads_daily": "*:15"})}
    daily = plan["meta_ads_daily"]
    sunday_noon = datetime(2026, 11, 22, 12, 20, tzinfo=UTC)
    assert "Mon,Tue,Wed,Thu,Fri,Sat " in systemd.timer_unit(
        next(p for p in build_plan({"meta_ads_daily": "*:15"}) if p.job.name == "meta_ads_daily")
    )
    assert daily.latest(sunday_noon) == datetime(2026, 11, 21, 23, 15, tzinfo=UTC)
    assert daily.next(sunday_noon) == datetime(2026, 11, 23, 0, 15, tzinfo=UTC)
    assert parse(str(daily)) == daily


def test_a_reconcile_moved_through_the_environment_takes_its_new_day_from_the_re_pull(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Round 1's fix (``SCHEDULE__<JOB>`` beats the committed table) meets the covering rule: the re-pull
    gives up Saturday, the reconcile's new day, and gets Sunday back."""
    monkeypatch.setenv("SCHEDULE__META_ADS_WEEKLY", "sat 02:00")
    plan = {p.job.name: p.schedule for p in read_plan()}
    assert plan["meta_ads_weekly"] == Schedule(2, 0, frozenset({5}))
    assert plan["meta_ads_daily"].weekdays == frozenset({0, 1, 2, 3, 4, 6})


def test_an_environment_value_is_read_case_blind_and_trimmed(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("SCHEDULE__LINKEDIN_ADS", "  OFF ")
    monkeypatch.setenv("SCHEDULE__GA4", " Sun 05:45 ")
    plan = {p.job.name: p.schedule for p in read_plan()}
    assert "linkedin_ads" not in plan and plan["ga4"] == Schedule(5, 45, frozenset({6}))


def test_a_malformed_environment_value_is_refused_not_ignored(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("SCHEDULE__STRIPE", "every day at four")
    with pytest.raises(ScheduleError, match="every day at four"):
        read_plan()


@pytest.mark.xfail(
    strict=True,
    reason="BUG: a misspelt SCHEDULE__<JOB> in the environment is silently ignored (configured_schedule only "
    "looks up the known job names), while the same typo in [schedule] is refused; LinkedIn stays on",
)
def test_a_misspelt_job_in_the_environment_is_an_error_like_in_the_table(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("SCHEDULE__LINKEDIN", "off")
    with pytest.raises(ScheduleError, match="linkedin"):
        read_plan()
