"""Round 2 of the ground-truth edge cases at question level: every truth on an empty world, the previous
window of each comparison against the ``compare`` mode its plan asks for, truths that do not depend on row
order or on threads, labels the scorer can tell apart, values that serialise as JSON, the round-1 fixes on
question truths, and the marts rows reconciled one by one with the rows dlt loaded.

Round 1 lives in ``test_edge_truth_*.py``; nothing here repeats it."""

from __future__ import annotations

import copy
import json
import math
import random
import re
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from typing import Any

import pytest

from omw.eval.generate import build_world
from omw.eval.planner import normalise_label
from omw.eval.questions import all_questions
from omw.eval.questions.base import Question
from omw.eval.truth import Expected, expected
from omw.eval.world import LAST_7, Q3, SEP, TODAY, Period, World

EPOCH = datetime(1970, 1, 1)
EMPTY_CRASHES = {
    "top_meta_campaign_sep": "first() of an empty grouping raises IndexError",
    "top_search_country_aug": "first() of an empty grouping raises IndexError",
    "top_page_for_query_sep": "first() of an empty grouping raises IndexError",
    "top_company_pipeline_usd_q3": "first() of an empty grouping raises IndexError",
    "ad_spend_widgets_prospecting_usd_sep": "indexes its key: KeyError when it spent nothing",
}
ANSWERABLE = [
    pytest.param(
        question.id,
        marks=pytest.mark.xfail(strict=True, reason=f"BUG: {EMPTY_CRASHES[question.id]}"),
    )
    if question.id in EMPTY_CRASHES
    else question.id
    for question in all_questions()
    if question.truth is not None
]


def _by_id(questions: list[Question], question_id: str) -> Question:
    return next(question for question in questions if question.id == question_id)


def _empty(world: World) -> World:
    return World(seed=world.seed, tables={name: [] for name in world.tables}, raw={n: [] for n in world.raw})


def _reshaped(world: World, tables: dict[str, list[dict[str, Any]]]) -> World:
    return World(
        seed=world.seed,
        tables=tables,
        raw=world.raw,
        campaign_keys=dict(world.campaign_keys),
        manual_keys=list(world.manual_keys),
    )


# ---- an empty world: every truth is defined, undefined or empty, never a crash ----------------------------


@pytest.mark.parametrize("question_id", ANSWERABLE)
def test_every_truth_survives_a_world_with_no_rows(
    question_id: str, questions: list[Question], world: World
) -> None:
    """A window with no rows (a new account, a failed first sync) answers 0, undefined or no rows. The runner
    computes every truth before the first planner call, so one crash stops the whole run."""
    want = expected(_by_id(questions, question_id), _empty(world))
    assert want is not None
    if want.rows is not None:
        assert all(not value for _, value in want.rows), question_id
    elif want.label is None:
        assert not want.value, question_id


@pytest.mark.xfail(
    strict=True,
    reason="BUG: ad_spend_widgets_prospecting_usd_sep indexes the campaign key and raises KeyError when it "
    "spent nothing, where its reference SQL sums to 0",
)
def test_a_campaign_key_that_spent_nothing_this_month_spent_zero(
    questions: list[Question], world: World
) -> None:
    tables = dict(world.tables)
    for table in ("meta_ads_campaigns", "google_ads_campaigns", "linkedin_ads_campaigns"):
        source = table.removesuffix("_campaigns")
        tables[table] = [
            r
            for r in world.tables[table]
            if not (r["date"] in SEP and world.key_of(source, r["campaign_id"]) == "widgets_prospecting")
        ]
    want = expected(_by_id(questions, "ad_spend_widgets_prospecting_usd_sep"), _reshaped(world, tables))
    assert want == Expected(value=0.0)


# ---- comparisons: the previous window is the one the plan's compare mode means ----------------------------


def _named(name: str) -> Period:
    yesterday = TODAY - timedelta(days=1)
    if name == "yesterday":
        return Period(yesterday, yesterday)
    if name == "last_month":
        end = TODAY.replace(day=1) - timedelta(days=1)
        return Period(end.replace(day=1), end)
    found = re.fullmatch(r"last_(\d+)_days", name)
    assert found, name
    return Period(TODAY - timedelta(days=int(found[1])), yesterday)


def _before(current: Period, mode: str) -> Period:
    """The comparison window as the ``compare.py`` docstring defines each mode."""
    if mode == "previous_period":
        return current.previous()
    if mode == "week":
        return Period(current.start - timedelta(days=7), current.end - timedelta(days=7))
    if mode == "month":
        assert current.start.day == 1 and (current.end + timedelta(days=1)).day == 1, "a whole month"
        end = current.start - timedelta(days=1)
        return Period(end.replace(day=1), end)
    raise AssertionError(f"unexpected compare mode {mode}")


def _windows(sql: str) -> list[Period]:
    found: list[Period] = []
    for start, end in re.findall(r"BETWEEN '(\d{4}-\d\d-\d\d)' AND '(\d{4}-\d\d-\d\d)'", sql):
        window = Period(date.fromisoformat(start), date.fromisoformat(end))
        if window not in found:
            found.append(window)
    return found


def test_each_comparison_sums_the_previous_window_its_compare_mode_means(questions: list[Question]) -> None:
    """Round 1 checks the current window of every plan; the previous window of a ``compare`` plan was never
    checked. The truth equals its reference SQL (round 1), so the SQL's second window is the truth's."""
    checked = 0
    for question in questions:
        steps = [step for step in question.metrics if step.compare]
        if not steps or question.sql is None:
            continue
        (step,) = steps
        assert step.time is not None
        current = step.time if isinstance(step.time, Period) else _named(step.time)
        assert step.compare is not None
        assert _windows(question.sql) == [current, _before(current, step.compare)], question.id
        checked += 1
    assert checked >= 10


# ---- the same rows in another order, or on several threads, give the same truths -------------------------


def _same_number(x: float | None, y: float | None) -> bool:
    if x is None or y is None:
        return x is None and y is None
    return math.isclose(x, y, rel_tol=1e-12, abs_tol=1e-12)


def _close(a: Expected | None, b: Expected | None) -> bool:
    """Equal labels and order; numbers equal up to float summation order."""
    if a is None or b is None:
        return a is b
    if (a.label, a.ordered, a.rows is None) != (b.label, b.ordered, b.rows is None):
        return False
    rows_a, rows_b = a.rows or (), b.rows or ()
    return (
        _same_number(a.value, b.value)
        and [label for label, _ in rows_a] == [label for label, _ in rows_b]
        and all(_same_number(x, y) for (_, x), (_, y) in zip(rows_a, rows_b, strict=True))
    )


def test_the_truths_do_not_depend_on_the_order_rows_arrive_in(
    questions: list[Question], world: World
) -> None:
    shuffler = random.Random(20261201)
    tables = {}
    for name, rows in world.tables.items():
        tables[name] = list(rows)
        shuffler.shuffle(tables[name])
    shuffled = _reshaped(world, tables)
    for question in questions:
        assert _close(expected(question, world), expected(question, shuffled)), question.id


def test_truths_computed_on_several_threads_match_one_thread(questions: list[Question], world: World) -> None:
    alone = [expected(question, world) for question in questions]
    with ThreadPoolExecutor(max_workers=8) as pool:
        together = list(pool.map(lambda question: expected(question, world), questions * 3))
    assert together == alone * 3


def test_computing_the_truth_leaves_raw_rows_and_campaign_keys_alone(
    questions: list[Question], world: World
) -> None:
    """Round 1 checks ``tables``; the cross-source truths also read the key mapping."""
    fresh = build_world()
    raw, keys, manual = copy.deepcopy(fresh.raw), dict(fresh.campaign_keys), copy.deepcopy(fresh.manual_keys)
    for question in questions:
        expected(question, fresh)
    assert fresh.raw == raw and fresh.campaign_keys == keys and fresh.manual_keys == manual


# ---- what the scorer and the published file read -----------------------------------------------------------


def test_every_truth_row_label_stays_distinct_after_the_scorer_normalises_it(
    questions: list[Question], world: World
) -> None:
    """The scorer folds case and space; two truth labels that fold together would silently become one row."""
    for question in questions:
        want = expected(question, world)
        if want is None or want.rows is None:
            continue
        folded = [normalise_label(label) for label, _ in want.rows]
        assert len(folded) == len(set(folded)), question.id


def test_every_truth_serialises_as_strict_json(questions: list[Question], world: World) -> None:
    for question in questions:
        want = expected(question, world)
        if want is None:
            continue
        payload = want.to_dict()
        assert json.loads(json.dumps(payload, allow_nan=False)) == payload, question.id


# ---- the round-1 question fixes, under inputs their tests did not try -------------------------------------


def _opportunity(day: date, stage: str) -> dict[str, Any]:
    return {"date": day, "stage": stage, "currency": "USD"}


def test_a_quarter_with_opportunities_and_no_wins_has_a_zero_win_rate(questions: list[Question]) -> None:
    """Undefined is for no opportunities (round-1 fix); none won out of some is a defined 0%."""
    q3 = [_opportunity(Q3.start, "NEW"), _opportunity(Q3.end, "PROPOSAL")]
    outside = [_opportunity(Q3.start - timedelta(days=1), "CUSTOMER"), _opportunity(TODAY, "CUSTOMER")]
    world = World(seed=0, tables={"twenty_pipeline": q3 + outside})
    assert expected(_by_id(questions, "win_rate_q3"), world) == Expected(value=0.0)
    world = World(seed=0, tables={"twenty_pipeline": [*q3, _opportunity(Q3.end, "CUSTOMER"), *outside]})
    want = expected(_by_id(questions, "win_rate_q3"), world)
    assert want is not None and want.value == pytest.approx(100 / 3)


def _ad(table: str, day: date, amount: str, currency: str = "USD") -> dict[str, Any]:
    money = "spend" if table == "meta_ads_campaigns" else "cost"
    return {"date": day, "currency": currency, "campaign_id": "1", money: Decimal(amount), "clicks": 1}


def test_a_day_of_roas_keeps_a_spend_day_without_revenue_and_drops_a_revenue_day_without_spend(
    questions: list[Question],
) -> None:
    spend_only, revenue_only, euro_only, both = (LAST_7.start + timedelta(days=n) for n in range(4))
    world = World(
        seed=0,
        tables={
            "meta_ads_campaigns": [
                _ad("meta_ads_campaigns", spend_only, "20"),
                _ad("meta_ads_campaigns", both, "5"),
            ],
            "google_ads_campaigns": [
                _ad("google_ads_campaigns", euro_only, "50", "EUR"),
                _ad("google_ads_campaigns", both, "5"),
            ],
            "linkedin_ads_campaigns": [],
            "stripe_revenue": [
                {"date": revenue_only, "currency": "USD", "amount": Decimal("7")},
                {"date": euro_only, "currency": "USD", "amount": Decimal("9")},
                {"date": both, "currency": "USD", "amount": Decimal("30")},
                {"date": both, "currency": "EUR", "amount": Decimal("1000")},
            ],
        },
    )
    want = expected(_by_id(questions, "roas_by_day_usd_l7"), world)
    assert want == Expected(rows=((spend_only.isoformat(), 0.0), (both.isoformat(), 3.0)), ordered=False)


# ---- the marts rows, reconciled one by one with the rows dlt loaded ---------------------------------------


def _day(instant: datetime) -> date:
    return (instant.astimezone(UTC) if instant.tzinfo else instant).date()


def test_each_revenue_row_is_one_paid_invoice_on_its_utc_payment_day(world: World) -> None:
    """Round 1 matches totals, where an invoice a day early and another a day late cancel out."""
    paid = {
        r["id"]: r for r in world.raw["stripe___invoices"] if r["status"] == "paid" and r["amount_paid"] > 0
    }
    rows = world.tables["stripe_revenue"]
    assert sorted(r["invoice_id"] for r in rows) == sorted(paid)
    for row in rows:
        source = paid[row["invoice_id"]]
        assert row["date"] == _day(source["paid_at"]) and source["paid_at"] != EPOCH, row["invoice_id"]
        assert row["currency"] == source["currency"].upper()
        assert row["amount"] == Decimal(source["amount_paid"]) / 100, row[
            "invoice_id"
        ]  # usd and eur: 2 places
        assert (
            row["billing_reason"] == source["billing_reason"] and row["customer_id"] == source["customer_id"]
        )


def test_each_pipeline_row_is_one_live_opportunity_on_its_utc_creation_day(world: World) -> None:
    live = {r["id"]: r for r in world.raw["twenty___opportunities"] if r["deleted_at"] == EPOCH}
    rows = world.tables["twenty_pipeline"]
    assert sorted(r["opportunity_id"] for r in rows) == sorted(live)
    for row in rows:
        source = live[row["opportunity_id"]]
        assert row["date"] == _day(source["created_at"]), row["opportunity_id"]
        assert (row["stage"], row["amount"], row["currency"]) == (
            source["stage"],
            source["amount"],
            source["currency"],
        )
        assert row["is_won"] == (source["stage"] == "CUSTOMER")
