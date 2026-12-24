"""Unit tests for what guards the Meta decision data between its parts: the hold of the pipeline's folder, the
proof that a load carried its rows, what counts as delivery, when a day's figures are overdue, and the check
of a history that was read in parts. No network, no warehouse."""

from __future__ import annotations

import fcntl
import multiprocessing
import os
import threading
import time
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from omw import decision_data
from omw.decision_data import ChangedWhileReadError, DecisionData, verify_parts
from omw.pipelines import meta_ads
from omw.pipelines.meta_decision import Held, _load, tasks_of
from omw.pipelines.pending import PipelineBusyError, alone, drain, working_folder, writer, writers
from omw.sources.meta_ads.decision import counted_action, shows_delivery, witness_record
from omw.sources.meta_ads.finality import is_overdue, read_by
from tests.unit.meta_ads.decision_world import ACCOUNT_ID, D1, EVENT, WORLD, Graph
from tests.unit.meta_ads.test_decision import _account


def _taken(folder: Path) -> bool:
    """Somebody holds the lock of this folder now (asked through a file description of our own)."""
    with open(folder.parent / f".{folder.name}.lock", "w") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            return True
        fcntl.flock(lock, fcntl.LOCK_UN)
        return False


def test_a_hold_is_of_one_folder_and_inside_it_another_folder_is_still_taken(tmp_path: Path) -> None:
    """Inside the hold of A, the hold of B is a hold of B: it waits for whoever has B, and takes it."""
    a, b = (SimpleNamespace(working_dir=str(tmp_path / name)) for name in "ab")
    seen: list[Any] = []
    go, done = threading.Event(), threading.Event()

    def other() -> None:
        with alone(b):  # type: ignore[arg-type]
            go.set()
            done.wait(5)

    holder = threading.Thread(target=other)
    holder.start()
    assert go.wait(5)
    with alone(a):  # type: ignore[arg-type]
        with pytest.raises(PipelineBusyError), alone(b, wait_seconds=0.2):  # type: ignore[arg-type]
            seen.append("entered b while another run had it")
        with alone(a, wait_seconds=0.2):  # type: ignore[arg-type]
            seen.append(_taken(tmp_path / "a"))
    done.set()
    holder.join()
    with alone(a), alone(b, wait_seconds=0.2):  # type: ignore[arg-type]
        seen.append((_taken(tmp_path / "a"), _taken(tmp_path / "b")))
    assert seen == [True, (True, True)] and not _taken(tmp_path / "a") and not _taken(tmp_path / "b")


def test_a_pipeline_without_a_folder_holds_nothing_and_counts_for_nothing(tmp_path: Path) -> None:
    real = SimpleNamespace(working_dir=str(tmp_path / "real"))
    with alone(SimpleNamespace()):  # type: ignore[arg-type]
        assert not _taken(tmp_path / "real")
        with alone(real):  # type: ignore[arg-type]
            assert _taken(tmp_path / "real")
    assert not _taken(tmp_path / "real")


def test_the_folder_is_held_while_the_pipeline_is_built(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """dlt wipes a folder without state when it builds a pipeline in it: nobody else may be loading then."""
    folder = working_folder(meta_ads.PIPELINE_NAME, str(tmp_path))
    held: list[bool] = []

    def build(**given: Any) -> Any:
        held.append(_taken(folder))
        return SimpleNamespace(working_dir=str(Path(given["pipelines_dir"]) / given["pipeline_name"]))

    monkeypatch.setattr(meta_ads.dlt, "pipeline", build)
    built = meta_ads.build_pipeline(str(tmp_path), destination=object())
    assert held == [True] and not _taken(folder) and Path(built.working_dir).resolve() == folder


@pytest.mark.parametrize("mode", ["today", "daily", "weekly"])
def test_every_run_puts_what_the_reports_show_on_record_before_it_replaces_them_in_one_hold(
    mode: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The hourly run too: an hour later the report may show nothing of yesterday's conversion any more. And
    what the reports show after the load goes on record in the same hold: the hourly run pulls no decision
    data, and what it brought in must stand against a known zero at once. Around the replacement stand the
    two words of the load: it began, and it ended, under the id of the first, once somebody had looked. A
    load that fails is looked at and ended like any other."""
    pipeline = SimpleNamespace(working_dir=str(tmp_path / "meta_ads"))
    order: list[tuple[str, bool]] = []
    monkeypatch.setattr(meta_ads, "_check_token", lambda *_, **__: None)
    monkeypatch.setattr(meta_ads, "drain", lambda _: False)
    monkeypatch.setattr(meta_ads, "meta_ads", lambda **_: object())
    monkeypatch.setattr(meta_ads, "pull_decision", lambda *_, **__: None)
    monkeypatch.setattr(
        meta_ads, "witness_activity", lambda *_: order.append(("record", _taken(tmp_path / "meta_ads")))
    )

    def word(_: Any, events: Any, phase: str, first: date, __: Any, begun: Any = None) -> dict[str, str]:
        order.append((f"{phase} {first} {begun}", _taken(tmp_path / "meta_ads")))
        return dict.fromkeys(events, "load-1")

    monkeypatch.setattr(meta_ads, "report_load", word)
    monkeypatch.setattr(meta_ads, "has_loads", lambda _: False)
    monkeypatch.setattr(
        meta_ads, "begin_load", lambda p, events, first, now, _: word(p, events, "begun", first, now)
    )
    broken: list[bool] = []

    def load(*_: Any, **__: Any) -> Any:
        order.append(("replace", _taken(tmp_path / "meta_ads")))
        if broken:
            raise RuntimeError("the load broke")
        return SimpleNamespace(counts={}, empty=[])

    monkeypatch.setattr(meta_ads, "run_then_log", load)
    run = lambda events: meta_ads.run(  # noqa: E731
        pipeline,  # type: ignore[arg-type]
        mode,  # type: ignore[arg-type]
        ["1"],
        today=date(2026, 10, 4),
        events=events,
        apply_sql=False,
        record_ops=False,
    )
    run({"1": EVENT})
    first = meta_ads.cadence_window(mode, date(2026, 10, 4)).start  # type: ignore[arg-type]
    whole = [
        ("record", True),
        (f"begun {first} None", True),
        ("replace", True),
        ("record", True),
        (f"ended {first} {{'1': 'load-1'}}", True),
    ]
    assert order == whole
    order.clear()
    broken.append(True)
    with pytest.raises(RuntimeError, match="the load broke"):
        run({"1": EVENT})
    assert order == whole
    broken.clear()
    assert not _taken(tmp_path / "meta_ads")
    order.clear()
    run(None)
    assert order == [("replace", True)]


def test_a_working_folder_writes_under_one_name_and_another_folder_under_another(tmp_path: Path) -> None:
    """The name is made once and kept beside the folder's lock: who holds the lock is who writes under it.
    A folder that is given the name of one that is lost writes under that one from then on."""
    here, there = tmp_path / "a" / "meta_ads", tmp_path / "b" / "meta_ads"
    name = writer(here)
    assert writer(here) == name == (here.parent / ".meta_ads.writer").read_text().strip()
    assert writer(SimpleNamespace(working_dir=str(here))) == name  # type: ignore[arg-type]
    assert writer(there) != name and not _taken(here) and not _taken(there)
    own = writer(there)
    with open(
        there.parent / ".meta_ads.writer", "a"
    ) as kept:  # a person adds the name of a folder that is gone
        kept.write(name + "\n")
    assert writers(there) == (own, name) and writer(there) == own
    (there.parent / ".meta_ads.writer").write_text("not a name\n")
    with pytest.raises(ValueError, match="does not hold the name of a working folder"):
        writer(there)
    nowhere = SimpleNamespace(working_dir=None)
    assert writer(nowhere) == writer(nowhere) != name  # type: ignore[arg-type]


def test_a_folder_that_dlt_is_configured_with_is_the_one_that_is_locked_and_built(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Set in dlt's configuration and not given: the lock and dlt must not each find a folder of their own.
    A second caller that names the same directory outright takes the same lock."""
    monkeypatch.setenv("PIPELINES__META_ADS__PIPELINES_DIR", str(tmp_path / "set"))
    folder = working_folder(meta_ads.PIPELINE_NAME, str(tmp_path / "set"))
    seen: list[tuple[str, bool]] = []

    def build(**given: Any) -> Any:
        seen.append((given["pipelines_dir"], _taken(folder)))
        return SimpleNamespace(working_dir=str(Path(given["pipelines_dir"]) / given["pipeline_name"]))

    monkeypatch.setattr(meta_ads.dlt, "pipeline", build)
    meta_ads.build_pipeline(destination=object())
    meta_ads.build_pipeline(str(tmp_path / "set"), destination=object())
    assert seen == [(str(tmp_path / "set"), True)] * 2
    assert working_folder(meta_ads.PIPELINE_NAME) == folder


def _try_to_hold(folder: str) -> None:
    try:
        with alone(folder, wait_seconds=0.3):
            os._exit(0)
    except PipelineBusyError:
        os._exit(3)


def test_a_process_forked_inside_a_hold_holds_nothing(tmp_path: Path) -> None:
    """It inherits the memory of the thread that holds the folder, and not the hold: it waits like any other.
    And when it leaves the block it was born in, the folder is still its parent's."""
    folder = tmp_path / "meta_ads"
    with alone(folder):
        child = multiprocessing.get_context("fork").Process(target=_try_to_hold, args=(str(folder),))
        child.start()
        child.join(30)
        born = os.fork()
        if born:
            os.waitpid(born, 0)
            still = _taken(folder)
    if not born:
        os._exit(0)
    assert child.exitcode == 3 and still and not _taken(folder)


def _build_and_stamp(pipelines_dir: str, out: str) -> None:
    import dlt

    meta_ads.build_pipeline(pipelines_dir, destination=dlt.destinations.dummy())
    Path(out).write_text(str(time.time()))


def test_a_second_process_builds_its_pipeline_only_when_the_first_lets_go(tmp_path: Path) -> None:
    """Two cold starts: the second waits at the folder, also before there is a pipeline in it."""
    out = tmp_path / "stamp"
    with alone(working_folder(meta_ads.PIPELINE_NAME, str(tmp_path))):
        child = multiprocessing.get_context("spawn").Process(
            target=_build_and_stamp, args=(str(tmp_path), str(out))
        )
        child.start()
        time.sleep(1.5)
        waited = not out.exists()
        released = time.time()
    child.join(60)
    assert waited and child.exitcode == 0 and float(out.read_text()) >= released


def test_a_load_with_a_job_that_failed_for_good_is_an_error() -> None:
    class FailedError(Exception):
        pass

    class Pipeline:
        has_pending_data = False

        def run(self, source: Any) -> Any:
            for resource in source.resources.values():
                list(resource)

            def refuse() -> None:
                raise FailedError

            return SimpleNamespace(raise_on_failed_jobs=refuse)

    with pytest.raises(FailedError):
        _load(Pipeline(), [witness_record(ACCOUNT_ID, D1, EVENT, datetime(2026, 10, 4, tzinfo=UTC))])  # type: ignore[arg-type]


def test_a_leftover_package_with_a_job_that_failed_for_good_is_an_error(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """dlt set to go on after such a job: the recovery of an earlier run's package must say so all the same,
    once; the package is finished by then and the next run starts clean."""
    import dlt
    from dlt.common.destination.exceptions import DestinationHasFailedJobs

    monkeypatch.setenv("LOAD__RAISE_ON_FAILED_JOBS", "false")
    lossy = dlt.destinations.dummy(fail_prob=1.0, completed_prob=0.0)
    pipeline = dlt.pipeline("leftover", destination=lossy, dataset_name="x", pipelines_dir=str(tmp_path))
    pipeline.extract(dlt.resource([{"a": 1}], name="t"))
    assert pipeline.has_pending_data
    with pytest.raises(DestinationHasFailedJobs):
        drain(pipeline)
    assert not pipeline.has_pending_data and drain(pipeline) is False


@pytest.mark.parametrize(
    ("action", "counts"),
    [
        ({"action_type": EVENT, "value": "0", "id": "123"}, False),
        ({"action_type": EVENT, "value": "0", "promoted_product_set_result": "5", "x7d_click": "1"}, False),
        ({"action_type": EVENT, "28d_click_first_conversion": "1"}, True),
        ({"action_type": EVENT, "incrementality": "2"}, True),
        ({"action_type": EVENT, "value": "0", "7d_click": "0", "action_target_id": "700000000000001"}, False),
        ({"action_type": EVENT, "value": "0", "action_destination": "9", "action_device": "3"}, False),
        ({"action_type": EVENT, "value": "0", "1d_view": "1"}, True),
        ({"action_type": "link_click", "value": "2"}, True),
        ({"action_type": "post_engagement", "value": "5"}, False),
        ({"action_type": EVENT}, False),
    ],
)
def test_only_a_count_of_the_event_is_delivery_and_no_field_that_says_what_it_was_of(
    action: dict[str, str], counts: bool
) -> None:
    row = {"account_id": ACCOUNT_ID, "date_start": D1.isoformat(), "date_stop": D1.isoformat()}
    assert counted_action([action], EVENT) is counts
    assert shows_delivery([{**row, "actions": [action]}], ACCOUNT_ID, D1, EVENT) is counts


def test_a_day_that_missed_its_daily_reads_does_not_turn_current_by_growing_older() -> None:
    """1 October, last read on the 6th at noon. Hour after hour it stays overdue until somebody reads it."""
    day, read = date(2026, 10, 1), datetime(2026, 10, 6, 12, tzinfo=UTC)
    at = datetime(2026, 10, 8, 23, tzinfo=UTC)
    verdicts, bounds = [], []
    while at < datetime(2026, 10, 20, tzinfo=UTC):
        verdicts.append(is_overdue(day, read, at, "UTC"))
        bounds.append(read_by(day, at, "UTC"))
        at += timedelta(hours=1)
    assert all(verdicts) and bounds == sorted(bounds)
    # read on its last daily turn, the 8th, it is current for the week that follows, and then no longer
    last_daily = datetime(2026, 10, 8, 2, tzinfo=UTC)
    assert not is_overdue(day, last_daily, datetime(2026, 10, 9, tzinfo=UTC), "UTC")
    assert not is_overdue(day, last_daily, datetime(2026, 10, 15, 1, tzinfo=UTC), "UTC")
    assert is_overdue(day, last_daily, datetime(2026, 10, 15, 3, tzinfo=UTC), "UTC")
    # the week turns at the account's own midnight, and after the last word nothing is overdue
    assert read_by(day, datetime(2026, 10, 9, 6, tzinfo=UTC), "America/Los_Angeles") == datetime(
        2026, 10, 8, 6, tzinfo=UTC
    )
    assert not is_overdue(
        day, datetime(2026, 10, 30, 12, tzinfo=UTC), datetime(2027, 1, 1, tzinfo=UTC), "UTC"
    )


@pytest.mark.parametrize(
    ("day", "start"),
    [
        (date(2026, 10, 25), datetime(2026, 10, 30, tzinfo=UTC)),
        (date(2027, 3, 6), datetime(2027, 3, 11, tzinfo=UTC)),
    ],
)
def test_the_limit_never_steps_back_across_a_night_on_which_the_clocks_change(
    day: date, start: datetime
) -> None:
    """New York, where the day's turn from daily to weekly reads falls on the night the clocks change (both
    ways): a calendar day taken off that midnight is 25 or 23 hours, and the limit would jump."""
    bounds = [read_by(day, start + timedelta(minutes=n), "America/New_York") for n in range(0, 8 * 1440, 7)]
    assert bounds == sorted(bounds)
    if day == date(2026, 10, 25):  # read on 1 November 04:30 UTC: overdue a minute before the turn, and after
        read = datetime(2026, 11, 1, 4, 30, tzinfo=UTC)
        before, after = datetime(2026, 11, 2, 4, 59, tzinfo=UTC), datetime(2026, 11, 2, 5, 0, tzinfo=UTC)
        assert is_overdue(day, read, before, "America/New_York")
        assert is_overdue(day, read, after, "America/New_York")


def test_the_command_the_check_names_reads_the_days_whose_figures_are_overdue() -> None:
    """Sixteen days old, usable, last read two weeks ago: ``decision --since`` takes it. Read today: not."""
    account = _account(Graph(WORLD, facts={"created_time": "2026-01-01T00:00:00+0000"}))
    now, last = datetime(2026, 10, 17, 9, tzinfo=UTC), date(2026, 10, 16)
    held = {
        date(2026, 9, 30): Held(True, EVENT, datetime(2026, 10, 3, tzinfo=UTC)),
        date(2026, 10, 1): Held(True, EVENT, datetime(2026, 10, 17, 2, tzinfo=UTC)),
    }
    days = lambda **more: [  # noqa: E731
        t.day for t in tasks_of(account, held, date(2026, 9, 30), date(2026, 10, 1), again=False, **more)
    ]
    assert days(now=now) == [date(2026, 9, 30)] and days() == []
    assert last > date(2026, 10, 1)


def test_the_day_an_account_was_made_is_the_earliest_anybody_ever_said() -> None:
    """Meta says the 2nd now; the warehouse once heard the 1st, and judges by that: the 1st is asked for."""
    account = _account(Graph(WORLD, facts={"created_time": "2026-10-02T12:00:00+0000"}))
    last = date(2026, 10, 6)
    held = {date(2026, 10, 3): Held(True, EVENT, datetime(2026, 10, 4, tzinfo=UTC), "UTC", date(2026, 10, 1))}
    asked = lambda held: min(t.day for t in tasks_of(account, held, date(2026, 9, 1), last, again=False))  # noqa: E731
    assert asked(held) == date(2026, 10, 1) and asked({}) == date(2026, 10, 2)


class _Days:
    """A warehouse that holds nothing but the listing of the days view."""

    def __init__(self, rows: list[tuple[Any, ...]]) -> None:
        self.rows, self.queries = rows, 0

    def query(self, sql: str) -> Any:
        self.queries += 1
        assert "SELECT date, pull_id, pulls, whole, account_created, reason" in sql
        offset = int(sql.rsplit("OFFSET", 1)[1])
        limit = int(sql.rsplit("LIMIT", 1)[1].split()[0])
        return SimpleNamespace(result_rows=self.rows[offset : offset + limit])


def _part(day: date, **over: Any) -> DecisionData:
    made = date(2026, 1, 1)
    part = DecisionData(ACCOUNT_ID, EVENT, "USD", "UTC", made, since=day, until=day)
    part.pulls[day] = decision_data._manifest(f"pull-{day}", 1, True, made, "")
    for name, value in over.items():
        setattr(part, name, value)
    return part


def _history(days: int) -> tuple[list[DecisionData], _Days]:
    first = date(2026, 1, 1)
    parts = [_part(first + timedelta(days=n)) for n in range(days)]
    rows = [(p.since, f"pull-{p.since}", 1, 1, date(2026, 1, 1), "") for p in parts]
    return parts, _Days(rows)


def test_a_history_read_in_many_parts_is_checked_with_a_few_queries() -> None:
    parts, warehouse = _history(1125)  # 37 months of days, each read on its own
    verify_parts(warehouse, parts)  # type: ignore[arg-type]
    assert warehouse.queries == 1


@pytest.mark.parametrize("field", ["currency", "timezone", "account_created"])
def test_parts_that_disagree_on_what_is_the_accounts_are_refused_though_no_pull_changed(field: str) -> None:
    """Every range still holds the pulls its part was read from; one part was read when the account said
    otherwise."""
    parts, warehouse = _history(3)
    other = {"currency": "EUR", "timezone": "Europe/Paris", "account_created": date(2025, 12, 31)}[field]
    setattr(parts[1], field, other)
    with pytest.raises(ChangedWhileReadError, match="do not agree"):
        verify_parts(warehouse, parts)  # type: ignore[arg-type]


def test_a_day_that_is_judged_anew_is_a_change_though_its_pull_is_the_same() -> None:
    """A pull of another day changed what is the account's: the same pull, and no longer usable."""
    parts, warehouse = _history(3)
    verify_parts(warehouse, parts)  # type: ignore[arg-type]
    day, pull, pulls, _, made, _ = warehouse.rows[0]
    warehouse.rows[0] = (day, pull, pulls, 0, made, "")
    with pytest.raises(ChangedWhileReadError, match="judged anew"):
        verify_parts(warehouse, parts)  # type: ignore[arg-type]
    warehouse.rows[0] = (day, pull, pulls, 1, date(2025, 12, 1), "")
    with pytest.raises(ChangedWhileReadError, match="judged anew"):
        verify_parts(warehouse, parts)  # type: ignore[arg-type]
    # Unknown before and unknown after, for another reason: the verdict is another one all the same.
    held = _part(day, pulls={day: decision_data._manifest(pull, pulls, False, made, "a load is under way")})
    warehouse.rows[0] = (day, pull, pulls, 0, made, "a load is under way")
    verify_parts(warehouse, [held])  # type: ignore[arg-type]
    warehouse.rows[0] = (day, pull, pulls, 0, made, "another currency")
    with pytest.raises(ChangedWhileReadError, match="judged anew"):
        verify_parts(warehouse, [held])  # type: ignore[arg-type]
