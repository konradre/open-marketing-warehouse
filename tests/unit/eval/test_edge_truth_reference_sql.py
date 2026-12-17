"""Each ground truth against an independent aggregation: its question's own reference SQL, run over the same
generated rows in an in-memory SQLite database, with no ClickHouse and no ``omw.eval.truth`` helper.

The ``marts.campaign_keys`` mapping is rebuilt here from DESIGN.md §6 (the campaign name's slug, a manual
row winning by ``updated_at``), not from ``World.campaign_keys``, so the cross-source truths are checked
against the documented rule rather than against the table they were computed from.
"""

from __future__ import annotations

import math
import re
import sqlite3
from datetime import date, timedelta
from decimal import Decimal
from typing import Any

import pytest

from omw.eval.questions import all_questions
from omw.eval.questions.base import Question
from omw.eval.truth import expected, label_of
from omw.eval.world import TODAY, Period, World

TOLERANCE = 1e-9
AD_TABLES = (
    ("meta_ads", "meta_ads_campaigns"),
    ("google_ads", "google_ads_campaigns"),
    ("linkedin_ads", "linkedin_ads_campaigns"),
)
ANSWERABLE = [question.id for question in all_questions() if not question.is_trap and question.sql]
PITFALLS = [
    question.id
    for question in all_questions()
    if not question.is_trap and question.naive_sql and "pitfall" in question.tags
]


def _slug(name: str) -> str:
    return re.sub(r"[^a-z0-9]+", "_", name.lower()).strip("_")


class _CountIf:
    def __init__(self) -> None:
        self.value = 0.0

    def step(self, condition: Any) -> None:
        self.value += 1.0 if condition else 0.0

    def finalize(self) -> float:
        return self.value


class _SumIf:
    def __init__(self) -> None:
        self.value = 0.0

    def step(self, number: Any, condition: Any) -> None:
        if condition:
            self.value += number

    def finalize(self) -> float:
        return self.value


class _UniqExact:
    def __init__(self) -> None:
        self.seen: set[Any] = set()

    def step(self, value: Any) -> None:
        self.seen.add(value)

    def finalize(self) -> float:
        return float(len(self.seen))


class _UniqExactIf(_UniqExact):
    def step(self, value: Any, condition: Any = True) -> None:  # type: ignore[override]
        if condition:
            self.seen.add(value)


class _ArgMax:
    def __init__(self) -> None:
        self.best: tuple[Any, Any] | None = None

    def step(self, value: Any, key: Any) -> None:
        if self.best is None or key > self.best[1]:
            self.best = (value, key)

    def finalize(self) -> Any:
        return None if self.best is None else self.best[0]


def _cell(value: Any) -> Any:
    """Numbers as REAL (ClickHouse's ``/`` never divides integers), booleans as 0/1, days as ISO text."""
    if isinstance(value, bool):
        return int(value)
    if isinstance(value, int | Decimal):
        return float(value)
    if isinstance(value, date):
        return value.isoformat()
    return value


def _campaign_keys(world: World) -> list[dict[str, Any]]:
    keys: list[dict[str, Any]] = []
    for source, table in AD_TABLES:
        names = {row["campaign_id"]: row["campaign_name"] for row in world.tables[table]}
        keys += [
            {"source": source, "native_id": native, "campaign_key": _slug(name), "updated_at": 1}
            for native, name in names.items()
        ]
    keys += [
        {
            "source": row["source"],
            "native_id": row["native_id"],
            "campaign_key": row["campaign_key"],
            "updated_at": 2,
        }
        for row in world.manual_keys
    ]
    return keys


def _connect(world: World) -> sqlite3.Connection:
    db = sqlite3.connect(":memory:")
    db.execute("ATTACH ':memory:' AS marts")
    tables = {**world.tables, "campaign_keys": _campaign_keys(world)}
    for name, rows in tables.items():
        columns = list(rows[0])
        db.execute(f"CREATE TABLE marts.{name} ({', '.join(columns)})")
        db.executemany(
            f"INSERT INTO marts.{name} VALUES ({', '.join('?' for _ in columns)})",
            [[_cell(row[column]) for column in columns] for row in rows],
        )
    db.create_aggregate("countIf", 1, _CountIf)
    db.create_aggregate("sumIf", 2, _SumIf)
    db.create_aggregate("uniqExact", 1, _UniqExact)
    db.create_aggregate("uniqExactIf", 2, _UniqExactIf)
    db.create_aggregate("argMax", 2, _ArgMax)
    db.create_function("toFloat64", 1, lambda value: None if value is None else float(value))
    return db


def _sqlite(sql: str) -> str:
    """The few ClickHouse spellings the reference queries use, in SQLite's words."""
    sql = re.sub(r"\bif\(", "iif(", sql)
    return re.sub(r"\bcount\(\)", "(count(*) * 1.0)", sql)


@pytest.fixture(scope="module")
def db(world: World) -> sqlite3.Connection:
    return _connect(world)


@pytest.fixture(scope="module")
def by_id(questions: list[Question]) -> dict[str, Question]:
    return {question.id: question for question in questions}


def _answer(question: Question, rows: list[tuple[Any, ...]]) -> Any:
    """A query result in the question's shape. A missing cell is ClickHouse's non-Nullable default."""
    if question.shape == "scalar":
        value = rows[0][0] if rows else None
        return 0.0 if value is None else float(value)
    if question.shape == "label":
        return label_of(rows[0][0])
    return [(label_of("" if label is None else label), 0.0 if v is None else float(v)) for label, v in rows]


def _same(got: Any, want: Any) -> bool:
    return want is not None and math.isclose(got, want, rel_tol=TOLERANCE, abs_tol=TOLERANCE)


@pytest.mark.parametrize("question_id", ANSWERABLE)
def test_the_truth_equals_its_reference_sql_run_on_the_same_rows(
    question_id: str, by_id: dict[str, Question], db: sqlite3.Connection, world: World
) -> None:
    question = by_id[question_id]
    want = expected(question, world)
    assert want is not None and question.sql
    got = _answer(question, db.execute(_sqlite(question.sql)).fetchall())
    if question.shape == "scalar":
        assert _same(got, want.value), (got, want.value)
    elif question.shape == "label":
        assert got == want.label
    else:
        assert want.rows is not None
        mine = got if want.ordered else sorted(got)
        theirs = list(want.rows) if want.ordered else sorted(want.rows, key=lambda row: row[0])
        assert [label for label, _ in mine] == [label for label, _ in theirs]
        assert all(_same(a, b) for (_, a), (_, b) in zip(mine, theirs, strict=True)), (mine, theirs)


def test_the_sqlite_harness_covers_almost_every_answerable_question() -> None:
    assert len(ANSWERABLE) >= 100


@pytest.mark.parametrize("question_id", PITFALLS)
def test_the_face_value_query_of_a_pitfall_gives_a_different_number(
    question_id: str, by_id: dict[str, Question], db: sqlite3.Connection, world: World
) -> None:
    """A pitfall whose tempting query happens to agree with the truth measures nothing. Queries that read
    columns only the ClickHouse views carry (``ctr``, ``cpc``) cannot run here and are skipped."""
    question = by_id[question_id]
    want = expected(question, world)
    assert want is not None and question.naive_sql
    try:
        rows = db.execute(_sqlite(question.naive_sql)).fetchall()
    except sqlite3.OperationalError as error:
        if "no such column" in str(error) or "no such table" in str(error):
            pytest.skip(f"reads a view-only column: {error}")
        raise
    got = _answer(question, rows)
    if question.shape == "scalar":
        assert not _same(got, want.value), (got, want.value)
    else:
        assert want.rows is not None
        mine, theirs = sorted(got), sorted(want.rows, key=lambda row: row[0])
        agree = [label for label, _ in mine] == [label for label, _ in theirs] and all(
            _same(a, b) for (_, a), (_, b) in zip(mine, theirs, strict=True)
        )
        assert not agree, (mine, theirs)


def _named(name: str) -> Period:
    """The named ranges of SEMANTICS.md resolved by hand against ``TODAY``: every rolling window ends
    yesterday, ``last_month`` is the calendar month before."""
    yesterday = TODAY - timedelta(days=1)
    if name == "yesterday":
        return Period(yesterday, yesterday)
    if name.startswith("last_") and name.endswith("_days"):
        n = int(name.split("_")[1])
        return Period(TODAY - timedelta(days=n), yesterday)
    if name == "last_month":
        end = TODAY.replace(day=1) - timedelta(days=1)
        return Period(end.replace(day=1), end)
    raise AssertionError(f"unexpected named range {name}")


def _first_window(sql: str) -> Period:
    found = re.search(r"date BETWEEN '(\d{4}-\d\d-\d\d)' AND '(\d{4}-\d\d-\d\d)'", sql)
    assert found, sql
    return Period(date.fromisoformat(found[1]), date.fromisoformat(found[2]))


@pytest.mark.parametrize("question_id", ANSWERABLE)
def test_the_metric_plan_asks_for_the_window_the_truth_sums(
    question_id: str, by_id: dict[str, Question]
) -> None:
    """The truth and the reference SQL agree (above); the metric plan must ask for the same days, a named
    range included, or the metric arm is scored against another window."""
    question = by_id[question_id]
    assert question.sql
    if "date BETWEEN" not in question.sql:
        return  # a snapshot: no window
    window = _first_window(question.sql)
    for step in question.metrics:
        if step.time is None:
            continue
        asked = step.time if isinstance(step.time, Period) else _named(step.time)
        assert (asked.start, asked.end) == (window.start, window.end), (question_id, step.time)
