"""Question truths against SEMANTICS.md: money never totalled across currencies, non-additive measures read at
their own grain, distinct counts recounted, undefined ratios left undefined on an empty or zero window, a
re-run that changes nothing, and the published ``eval/questions.json`` shaped the way the scorer reads it."""

from __future__ import annotations

import copy
import json
import math
from datetime import date, timedelta
from decimal import Decimal
from typing import Any

import pytest

from omw.eval.generate import build_world
from omw.eval.questions.base import Question
from omw.eval.report import QUESTIONS_FILE
from omw.eval.truth import expected
from omw.eval.world import LAST_7, Q3, SEP, World

AD_TABLES = {"meta_ads_campaigns": "spend", "google_ads_campaigns": "cost", "linkedin_ads_campaigns": "cost"}


def _by_id(questions: list[Question], question_id: str) -> Question:
    return next(question for question in questions if question.id == question_id)


def _only_usd(world: World) -> World:
    return World(
        seed=world.seed,
        tables={
            t: [r for r in rows if r.get("currency", "USD") == "USD"] for t, rows in world.tables.items()
        },
        campaign_keys=dict(world.campaign_keys),
        manual_keys=list(world.manual_keys),
    )


def test_a_us_dollar_plan_has_a_us_dollar_truth(questions: list[Question], world: World) -> None:
    """Every question whose reference plan filters on USD (or on the USD Google account) keeps the same truth
    when every row in another currency is removed: its truth never adds euros to dollars."""
    usd = _only_usd(world)
    checked = 0
    for question in questions:
        if question.is_trap or question.truth is None:
            continue
        filters = [dict(step.filters) for step in question.metrics]
        if not any(f.get("currency") == "USD" or f.get("customer_id") == "4000000001" for f in filters):
            continue
        checked += 1
        assert expected(question, world) == expected(question, usd), question.id
    assert checked >= 40


def test_the_eur_truth_reads_only_eur_rows(questions: list[Question], world: World) -> None:
    question = _by_id(questions, "roas_eur_q3")
    eur = sum(
        (r["amount"] for r in world.tables["stripe_revenue"] if r["currency"] == "EUR" and r["date"] in Q3),
        Decimal(0),
    )
    spend = sum(
        (
            r[money]
            for t, money in AD_TABLES.items()
            for r in world.tables[t]
            if r["currency"] == "EUR" and r["date"] in Q3
        ),
        Decimal(0),
    )
    want = expected(question, world)
    assert want is not None and want.value == pytest.approx(float(eur / spend), rel=1e-12)


def test_the_property_filters_of_the_plans_select_every_row_the_truth_reads(world: World) -> None:
    """The position and users plans filter one property; the truths read the whole table. That only agrees
    while the world holds one property each."""
    assert len({r["site_url"] for r in world.tables["search_console_core"]}) == 1
    assert len({r["property_id"] for r in world.tables["ga4_core"]}) == 1


def test_non_additive_measures_are_read_at_their_own_grain(questions: list[Question], world: World) -> None:
    """Reach and daily users are never summed: one row per campaign and day, one per property and day."""
    day = date(2026, 9, 15)
    reach = expected(_by_id(questions, "meta_reach_by_campaign_day"), world)
    rows = [r for r in world.tables["meta_ads_campaigns"] if r["date"] == day]
    assert reach is not None and reach.rows is not None
    assert len(rows) == len({r["campaign_name"] for r in rows}) == len(reach.rows)
    assert dict(reach.rows) == {r["campaign_name"]: float(r["reach"]) for r in rows}
    users = expected(_by_id(questions, "users_on_day"), world)
    (core,) = [r for r in world.tables["ga4_core"] if r["date"] == day]
    assert users is not None and users.value == core["total_users"]


def test_distinct_counts_are_recounted_not_summed(questions: list[Question], world: World) -> None:
    tasks = [r for r in world.tables["twenty_activity"] if r["kind"] == "task" and r["date"] in SEP]
    ids = {r["activity_id"] for r in tasks}
    assert len(ids) < len(tasks)  # a task on two records is two rows
    assert expected(_by_id(questions, "crm_tasks_sep"), world).value == len(ids)  # type: ignore[union-attr]
    invoices = [r for r in world.tables["stripe_revenue"] if r["date"] in SEP]
    customers = {r["customer_id"] for r in invoices}
    assert len(customers) < len(invoices)
    assert expected(_by_id(questions, "paying_customers_sep"), world).value == len(customers)  # type: ignore[union-attr]


def test_won_means_the_closed_won_flag(questions: list[Question], world: World) -> None:
    q3 = [r for r in world.tables["twenty_pipeline"] if r["date"] in Q3]
    won = [r for r in q3 if r["is_won"]]
    assert expected(_by_id(questions, "won_opportunities_q3"), world).value == len(won)  # type: ignore[union-attr]
    rate = expected(_by_id(questions, "win_rate_q3"), world)
    assert rate is not None and rate.value == pytest.approx(100 * len(won) / len(q3))
    moves = [
        r for r in world.tables["twenty_timeline"] if r["date"] in SEP and r["stage_after"] == "CUSTOMER"
    ]
    assert expected(_by_id(questions, "deals_won_sep"), world).value == len(moves)  # type: ignore[union-attr]


def test_unattributed_revenue_counts_toward_total_roas(questions: list[Question], world: World) -> None:
    usd = [r for r in world.tables["stripe_revenue"] if r["currency"] == "USD" and r["date"] in SEP]
    assert any(not r["attributed"] for r in usd)
    spend = sum(
        (
            r[m]
            for t, m in AD_TABLES.items()
            for r in world.tables[t]
            if r["currency"] == "USD" and r["date"] in SEP
        ),
        Decimal(0),
    )
    want = expected(_by_id(questions, "roas_usd_sep"), world)
    assert want is not None
    assert want.value == pytest.approx(float(sum((r["amount"] for r in usd), Decimal(0)) / spend), rel=1e-12)


def test_every_answerable_truth_reads_rows_that_exist(questions: list[Question], world: World) -> None:
    """A filter that matches nothing yields a confident 0, not an error: no scalar truth may be 0 or
    undefined, and no table row undefined. A day with no revenue is the one legitimate zero."""
    for question in questions:
        want = expected(question, world)
        if want is None:
            continue
        if want.rows is not None:
            assert want.rows and all(value is not None for _, value in want.rows), question.id
        elif want.label is None:
            assert want.value is not None and want.value != 0 and math.isfinite(want.value), question.id


def test_computing_the_truth_twice_changes_nothing(questions: list[Question], world: World) -> None:
    before = copy.deepcopy(world.tables)
    first = [expected(question, world) for question in questions]
    second = [expected(question, world) for question in questions]
    assert first == second and world.tables == before
    again = build_world()
    assert [expected(question, again) for question in questions] == first


def test_the_published_rows_are_ordered_the_way_the_scorer_reads_them(questions: list[Question]) -> None:
    published = {q["id"]: q for q in json.loads(QUESTIONS_FILE.read_text())["questions"]}
    assert set(published) == {question.id for question in questions}
    for question in questions:
        truth = published[question.id]["ground_truth"]
        if question.is_trap and question.truth is None:
            assert truth is None, question.id
            continue
        if "rows" not in truth:
            continue
        labels = [label for label, _ in truth["rows"]]
        assert len(labels) == len(set(labels)) and all(labels), question.id
        if truth["ordered"]:
            values = [value for _, value in truth["rows"]]
            assert len(values) == question.top and values == sorted(values, reverse=True), question.id
        else:
            assert labels == sorted(labels), question.id


# ---- an empty or zero window on a small synthetic world --------------------------------------------------

TABLES = (
    *AD_TABLES,
    "stripe_revenue",
    "twenty_pipeline",
    "meta_ads_leads",
    "linkedin_ads_leads",
)


def _world(**tables: list[dict[str, Any]]) -> World:
    return World(seed=0, tables={name: list(tables.get(name, [])) for name in TABLES})


def _ad(table: str, day: date, amount: str, campaign: str = "1", currency: str = "USD") -> dict[str, Any]:
    return {
        "date": day,
        "currency": currency,
        "campaign_id": campaign,
        AD_TABLES[table]: Decimal(amount),
        "clicks": 1,
    }


def _invoice(day: date, amount: str, key: str = "", reason: str = "subscription_cycle") -> dict[str, Any]:
    return {
        "date": day,
        "currency": "USD",
        "amount": Decimal(amount),
        "campaign_key": key,
        "billing_reason": reason,
    }


@pytest.mark.parametrize(
    "question_id", ["cac_usd_sep", "cost_per_lead_usd_sep", "roas_eur_q3", "roas_usd_sep"]
)
def test_a_ratio_with_nothing_below_the_line_is_undefined(
    questions: list[Question], question_id: str
) -> None:
    world = _world(meta_ads_campaigns=[_ad("meta_ads_campaigns", SEP.start, "10")])
    if question_id == "roas_usd_sep":
        world = _world(stripe_revenue=[_invoice(SEP.start, "99")])
    want = expected(_by_id(questions, question_id), world)
    assert want is not None and want.value is None


def test_campaign_ratios_drop_keys_with_nothing_below_the_line(questions: list[Question]) -> None:
    day = date(2026, 8, 3)
    world = _world(
        meta_ads_campaigns=[
            _ad("meta_ads_campaigns", day, "100", "a"),
            _ad("meta_ads_campaigns", day, "0", "b"),
        ],
        stripe_revenue=[_invoice(day, "50", "a", "subscription_create"), _invoice(day, "70", "b")],
    )
    world.campaign_keys = {("meta_ads", "a"): "a", ("meta_ads", "b"): "b"}
    roas = expected(_by_id(questions, "roas_by_campaign_usd_q3"), world)
    cac = expected(_by_id(questions, "cac_by_campaign_usd_q3"), world)
    assert roas is not None and roas.rows == (("a", 0.5),)
    assert cac is not None and cac.rows == (("a", 100.0),)


@pytest.mark.xfail(
    strict=True, reason="BUG: _roas_by_day divides by a day's ad spend without checking it is non-zero"
)
def test_a_day_without_ad_spend_has_no_roas_instead_of_a_crash(questions: list[Question]) -> None:
    quiet, busy = LAST_7.start, LAST_7.start + timedelta(days=1)
    world = _world(
        meta_ads_campaigns=[_ad("meta_ads_campaigns", quiet, "0"), _ad("meta_ads_campaigns", busy, "40")],
        stripe_revenue=[_invoice(quiet, "10"), _invoice(busy, "20")],
    )
    want = expected(_by_id(questions, "roas_by_day_usd_l7"), world)
    assert want is not None and want.rows is not None
    assert dict(want.rows).get(quiet.isoformat()) is None and dict(want.rows)[busy.isoformat()] == 0.5


@pytest.mark.xfail(
    strict=True, reason="BUG: win_rate_q3 reports 0% instead of undefined when no opportunity exists"
)
def test_a_win_rate_with_no_opportunities_is_undefined(questions: list[Question]) -> None:
    want = expected(_by_id(questions, "win_rate_q3"), _world())
    assert want is not None and want.value is None


@pytest.mark.xfail(
    strict=True, reason="BUG: a percentage change from a zero previous month raises ZeroDivisionError"
)
def test_a_change_from_nothing_is_undefined(questions: list[Question]) -> None:
    world = _world(linkedin_ads_campaigns=[_ad("linkedin_ads_campaigns", SEP.start, "25")])
    want = expected(_by_id(questions, "linkedin_spend_change_pct"), world)
    assert want is not None and want.value is None
