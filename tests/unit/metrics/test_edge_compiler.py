"""Edge cases of the compiler and the request rules, held against DESIGN.md §6 and SEMANTICS.md."""

from __future__ import annotations

import re
from datetime import UTC, date, datetime, timedelta

import pytest

from omw.metrics import Answer, Catalog, MetricRequest, Mood, Plan, assert_single_select, compile_request
from omw.metrics.runner import plan_request
from tests.unit.metrics.conftest import TODAY

JANUARY = {"start": "2026-01-01", "end": "2026-01-31"}


def _plan(catalog: Catalog, **request: object) -> Plan | Answer:
    return plan_request(catalog, MetricRequest.model_validate(request), TODAY)


def _full_grain(catalog: Catalog, name: str) -> list[str]:
    metric = catalog.metrics[name]
    report = catalog.report_of(metric)
    return [*([] if report.snapshot else ["date"]), *metric.grains]


def test_every_metric_compiles_to_one_guarded_select_at_its_full_grain(catalog: Catalog) -> None:
    """No metric's own SQL may trip the second guard (a dimension or expression that spells a keyword)."""
    for name, metric in catalog.metrics.items():
        dated = not catalog.report_of(metric).snapshot
        request: dict[str, object] = {"metrics": [name], "dimensions": _full_grain(catalog, name)}
        if dated:
            request["time_range"] = JANUARY
        planned = _plan(catalog, **request)
        assert isinstance(planned, Plan), (name, getattr(planned, "reason", ""))
        assert assert_single_select(planned.sql) == planned.sql, name
        assert planned.sql.endswith("LIMIT 1000"), name
        if dated:  # a sort-key filter on every fact query (clickhouse-agent-query-safety)
            report = catalog.report_of(metric)
            assert f"report = '{report.name}'" in planned.sql, name
            assert "date BETWEEN '2026-01-01' AND '2026-01-31'" in planned.sql, name


@pytest.mark.parametrize("compare", [None, "previous_period", "week"])
def test_every_derived_measure_aggregates_each_source_first_then_full_joins(
    catalog: Catalog, compare: str | None
) -> None:
    """SEMANTICS: each side is aggregated to the common grain first, then joined; unattributed revenue and
    pipeline are real and never dropped (a FULL join, no filter on the key)."""
    for name, derived in catalog.derived.items():
        dims = list(derived.requires_common_grain)
        planned = _plan(catalog, metrics=[name], dimensions=dims, time_range=JANUARY, compare=compare)
        assert isinstance(planned, Plan), (name, getattr(planned, "reason", ""))
        sql = planned.sql
        assert_single_select(sql)
        keys = [*dims, *(["period"] if compare else [])]
        reports = {m.report_key for m in catalog.base_metrics(name)}
        assert len(planned.reports) == len(reports), name
        for report_plan in planned.reports:
            assert report_plan.cte.endswith(f"GROUP BY {', '.join(keys)}"), (name, report_plan.cte)
            where = report_plan.cte.split(" WHERE ", 1)[1].split(" GROUP BY ", 1)[0]
            assert "campaign_key" not in where and "attributed" not in where, (name, where)
        assert sql.count("FULL OUTER JOIN") == len(reports) - 1, name
        assert sql.count(f"USING ({', '.join(keys)})") == len(reports) - 1, name
        assert not re.search(r"\b(INNER|LEFT|RIGHT|CROSS) JOIN r_", sql), name
        assert planned.columns == [*keys, name]


def test_a_derived_measure_without_dimensions_still_joins_every_source(catalog: Catalog) -> None:
    planned = _plan(catalog, metrics=["roas"], filters={"currency": "EUR"}, time_range=JANUARY)
    assert isinstance(planned, Plan)
    assert planned.sql.count("FULL OUTER JOIN") == 3 and planned.sql.count("currency = 'EUR'") == 4
    assert planned.columns == ["roas"]


@pytest.mark.xfail(
    strict=True, reason="BUG: an alias of a requested metric is not deduplicated; columns repeat"
)
def test_naming_one_metric_twice_through_an_alias_is_not_two_columns(catalog: Catalog) -> None:
    """``metrics`` refuses a repeated name; a name and its alias are the same metric, so the answer must not
    carry two columns of one name (the plan's columns would disagree with what the SQL returns)."""
    for metrics in (["meta_spend", "ad_spend_meta"], ["ad_spend", "total_spend"]):
        planned = _plan(catalog, metrics=metrics, dimensions=["date", "currency"], time_range=JANUARY)
        if isinstance(planned, Answer):
            assert planned.mood is Mood.REFUSE
            continue
        assert len(planned.columns) == len(set(planned.columns)), planned.columns
        name = planned.output_metrics[0]
        assert len(re.findall(rf"AS {name}\b", planned.sql.split(" FROM r_")[-1])) <= 1


@pytest.mark.parametrize(
    ("report_key", "metric"),
    [
        ("meta_ads.campaigns", "meta_clicks"),
        ("google_ads.campaigns", "google_clicks"),
        ("linkedin_ads.campaigns", "linkedin_clicks"),
        ("search_console.core", "search_clicks"),
        ("ga4.core", "sessions"),
    ],
)
def test_a_window_ending_the_day_before_the_restatement_window_is_settled(
    catalog: Catalog, report_key: str, metric: str
) -> None:
    days = catalog.reports[report_key].restatement_days
    end = TODAY - timedelta(days=days + 1)
    planned = _plan(catalog, metrics=[metric], time_range={"start": "2026-01-01", "end": end.isoformat()})
    assert isinstance(planned, Plan)
    assert not any("restatement window" in caveat for caveat in planned.caveats)


@pytest.mark.xfail(
    strict=True,
    reason="BUG: compiler.py _caveats says 'days after <today-N>' yet discloses a window ending on that day",
)
@pytest.mark.parametrize(
    ("report_key", "metric"),
    [
        ("meta_ads.campaigns", "meta_clicks"),
        ("google_ads.campaigns", "google_clicks"),
        ("linkedin_ads.campaigns", "linkedin_clicks"),
    ],
)
def test_the_restatement_caveat_names_a_day_the_window_holds(
    catalog: Catalog, report_key: str, metric: str
) -> None:
    """The weekly Meta reconcile re-pulls the 28 days before today, today-28 included, so a window ending on
    today-28 is disclosed. The caveat must then name a first changing day the window actually holds."""
    days = catalog.reports[report_key].restatement_days
    end = TODAY - timedelta(days=days)
    planned = _plan(catalog, metrics=[metric], time_range={"start": "2026-01-01", "end": end.isoformat()})
    assert isinstance(planned, Plan)
    caveat = next(c for c in planned.caveats if "restatement window" in c)
    found = re.search(r"\b(after|from|since) (\d{4}-\d{2}-\d{2})", caveat)
    assert found is not None, caveat
    first = date.fromisoformat(found[2]) + timedelta(days=found[1] == "after")
    assert first <= end, caveat


@pytest.mark.parametrize(
    "word", ["spend", "cost", "clicks", "impressions", "conversions", "ctr", "cpc", "leads"]
)
def test_the_words_semantics_calls_ambiguous_are_asked_back(catalog: Catalog, word: str) -> None:
    planned = _plan(catalog, metrics=[word], filters={"currency": "USD"}, time_range=JANUARY)
    assert isinstance(planned, Answer) and planned.mood is Mood.CLARIFY, word
    assert len(planned.candidates) >= 2


@pytest.mark.xfail(strict=True, reason="BUG: metrics/meta_ads.yaml meta_spend lacks the 'cost' alias")
def test_cost_offers_the_same_platforms_as_spend(catalog: Catalog) -> None:
    """SEMANTICS lists ``spend`` and ``cost`` as the same ambiguity across platforms: asking for ``cost``
    must offer Meta too, or the agent cannot pick Meta's amount from the question back."""
    assert set(catalog.resolve("cost")) >= set(catalog.resolve("spend"))


@pytest.mark.xfail(
    strict=True, reason="BUG: metrics/search_console.yaml pages report carries no undercount trap"
)
def test_page_clicks_disclose_that_they_undercount_core(catalog: Catalog) -> None:
    """SEMANTICS: query_clicks and page_clicks are breakdown grains that undercount core (Google withholds
    anonymised queries); DESIGN §6 says such traps travel with the numbers."""
    planned = _plan(catalog, metrics=["page_clicks"], dimensions=["page"], time_range=JANUARY)
    assert isinstance(planned, Plan)
    assert any("core" in c and ("lower" in c or "undercount" in c) for c in planned.caveats), planned.caveats


def test_query_clicks_disclose_that_they_undercount_core(catalog: Catalog) -> None:
    planned = _plan(catalog, metrics=["query_clicks"], dimensions=["query"], time_range=JANUARY)
    assert isinstance(planned, Plan)
    assert any("core" in c and ("lower" in c or "undercount" in c) for c in planned.caveats)


def test_net_revenue_is_never_joined_to_spend_by_campaign(catalog: Catalog) -> None:
    planned = _plan(
        catalog,
        metrics=["net_revenue", "meta_spend"],
        dimensions=["date", "currency", "campaign_key"],
        time_range=JANUARY,
    )
    assert isinstance(planned, Answer) and planned.mood is Mood.REFUSE
    assert "campaign_key" in planned.reason


@pytest.mark.parametrize(
    ("request_", "reason"),
    [
        ({"dimensions": ["period"]}, "no dimension 'period'"),
        ({"filters": {"period": "current"}}, "no dimension 'period'"),
        ({"filters": {"report": "core"}}, "no dimension 'report'"),
        ({"dimensions": ["date; DROP TABLE x"]}, "not a valid column name"),
        ({"filters": {"property_id": []}}, "has no values"),
    ],
)
def test_reserved_names_and_odd_filters_are_refused(
    catalog: Catalog, request_: dict[str, object], reason: str
) -> None:
    planned = _plan(catalog, metrics=["sessions"], time_range=JANUARY, **request_)
    assert isinstance(planned, Answer) and planned.mood is Mood.REFUSE
    assert reason in planned.reason


def test_an_empty_currency_list_is_refused_not_asked_about(catalog: Catalog) -> None:
    """Refusals come before the question back: an empty filter has no valid path at all."""
    planned = _plan(catalog, metrics=["meta_spend"], filters={"currency": []}, time_range=JANUARY)
    assert isinstance(planned, Answer) and planned.mood is Mood.REFUSE


@pytest.mark.parametrize(
    ("value", "literal"),
    [
        (-3, "= -3"),
        (1.5, "= 1.5"),
        (False, "= 0"),
        ("", "= ''"),
        ("back\\", "= 'back\\\\'"),
        ("line\nbreak", "= 'line\nbreak'"),
        (["a'b", "c\\'d"], "IN ('a\\'b', 'c\\\\\\'d')"),
    ],
)
def test_odd_filter_values_stay_one_literal(catalog: Catalog, value: object, literal: str) -> None:
    planned = _plan(catalog, metrics=["sessions"], filters={"property_id": value}, time_range=JANUARY)
    assert isinstance(planned, Plan)
    assert f"property_id {literal}" in planned.sql
    assert_single_select(planned.sql)


def test_named_ranges_resolve_against_the_accounts_day_not_the_hosts(
    catalog: Catalog, monkeypatch: pytest.MonkeyPatch
) -> None:
    """``date`` is the day in the ad account's time zone: with no ``today`` given, ``today`` is the
    configured intraday zone's date at this instant, not the UTC date."""
    import omw.sources.windows as windows

    instant = datetime(2026, 10, 4, 20, 0, tzinfo=UTC)  # already 5 October in Auckland

    class Frozen(datetime):
        @classmethod
        def now(cls, tz: object = None) -> datetime:  # type: ignore[override]
            return instant

    monkeypatch.setattr(windows, "datetime", Frozen)
    monkeypatch.setenv("INTRADAY__TIMEZONE", "Pacific/Auckland")
    plan = compile_request(catalog, MetricRequest(metrics=["sessions"], time_range="today"), today=None)
    assert "date BETWEEN '2026-10-05' AND '2026-10-05'" in plan.sql
    assert plan.reaches_today
