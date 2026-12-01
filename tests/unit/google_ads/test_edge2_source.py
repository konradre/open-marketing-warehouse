"""Round 2: the source and the daily run under hostile configuration, partial failures and resume.

The round-1 tests cover restated days, a failed customer, empty customers and dashed ids one at a time. These
combine them: the same account named twice, one report failing after the others streamed, a load that dies
after extract and the run that resumes it, and the hourly and daily runs over the same days. Dummy destination
only.
"""

from __future__ import annotations

from datetime import date
from pathlib import Path
from typing import Any

import dlt
import pytest

from omw.pipelines.google_ads import row_counts, run_daily
from omw.sources.google_ads import REPORTS, google_ads
from omw.sources.windows import Window
from tests.unit.google_ads.conftest import CUSTOMER, FakeGoogleAdsClient

TODAY = date(2026, 10, 5)
WINDOW = Window(date(2026, 10, 1), date(2026, 10, 3))
PERFORMANCE = tuple(f"performance_{name}" for name in REPORTS)


class FailingReportClient(FakeGoogleAdsClient):
    """Answers like the fake, except that queries ``FROM <resource>`` raise for every customer."""

    def __init__(self, resource: str) -> None:
        super().__init__()
        self.resource = resource

    def search_stream(self, customer_id: str, query: str) -> list[dict[str, Any]]:
        if f"FROM {self.resource} " in query:
            self.queries.append((customer_id, query))
            raise ConnectionError(f"simulated outage on {self.resource}")
        return super().search_stream(customer_id, query)


def _pipeline(tmp_path: Path, **dummy: Any) -> dlt.Pipeline:
    return dlt.pipeline(
        pipeline_name="google_ads_edge2",
        destination=dlt.destinations.dummy(completed_prob=1.0, **dummy),
        dataset_name="google_ads",
        pipelines_dir=str(tmp_path),
    )


def _keys(rows: list[dict[str, Any]]) -> list[tuple[Any, ...]]:
    return [(r["customer_id"], r["date"], r["campaign_id"]) for r in rows]


# --- the same account named twice ------------------------------------------------------------------------


@pytest.mark.xfail(
    strict=True,
    reason=(
        "BUG: customer ids are de-dashed but not de-duplicated; '1234567890' and '123-456-7890' stream "
        "the same "
        "account twice into one delete-insert load (merge key only, no dedup), doubling its spend"
    ),
)
def test_one_account_named_twice_loads_its_rows_once(fake_client: FakeGoogleAdsClient) -> None:
    """``customer_ids`` are normalised by dropping the dashes, so two spellings of one account become the same
    id. Both streams land in one load package; the merge key ``(customer_id, date)`` deletes the old slice
    once
    and inserts every staged row, so the account's spend would count twice."""
    source = google_ads(customer_ids=[CUSTOMER, "123-456-7890"], client=fake_client, window=WINDOW)
    rows = list(source.resources["performance_campaigns"])
    assert len(_keys(rows)) == len(set(_keys(rows))) == 9
    assert len(list(source.resources["sync_windows"])) == 1


def test_two_distinct_accounts_each_load_their_own_rows(fake_client: FakeGoogleAdsClient) -> None:
    source = google_ads(customer_ids=[CUSTOMER, "987-654-3210"], client=fake_client, window=WINDOW)
    rows = list(source.resources["performance_campaigns"])
    assert len(rows) == 18  # the fake answers each account from the same fixture: 2 accounts x 9 rows
    logs = list(source.resources["sync_windows"])
    assert sorted(r["customer_id"] for r in logs) == ["1234567890", "9876543210"]
    assert len({r["loaded_at"] for r in logs}) == 1  # one run, one instant


@pytest.mark.xfail(
    strict=True,
    reason=(
        "BUG: a single customer id given as a string is iterated per character, querying customers "
        "'1'..'9' and ''"
    ),
)
def test_a_single_customer_id_given_as_a_string_is_one_customer_or_refused(
    fake_client: FakeGoogleAdsClient,
) -> None:
    """``str`` is a ``Sequence[str]``. ``customer_ids="123-456-7890"`` must query that one account, or be
    refused;
    never the eleven "accounts" ``'1'``, ``'2'``, ..., ``''`` its characters make."""
    try:
        source = google_ads(customer_ids="123-456-7890", client=fake_client, window=WINDOW, entities=False)
        list(source.resources["performance_campaigns"])
    except (ValueError, TypeError):
        return
    assert {customer for customer, _ in fake_client.queries} == {CUSTOMER}


@pytest.mark.xfail(
    strict=True,
    reason=(
        "BUG: a blank customer id ('' or '-') passes validation and is queried as "
        "customers//googleAds:searchStream"
    ),
)
def test_a_blank_customer_id_in_the_list_is_not_queried_as_an_account(
    fake_client: FakeGoogleAdsClient,
) -> None:
    """A trailing comma in config leaves an empty id. Querying it would ask Google for ``customers//``."""
    try:
        source = google_ads(customer_ids=[CUSTOMER, "-"], client=fake_client, window=WINDOW, entities=False)
        list(source.resources["performance_campaigns"])
    except ValueError:
        return
    assert "" not in {customer for customer, _ in fake_client.queries}


# --- partial failure mid-run -----------------------------------------------------------------------------


@pytest.mark.parametrize("resource", ["ad_group", "search_term_view", "asset_group", "campaign"])
def test_one_report_failing_after_others_streamed_fails_the_run_and_loads_nothing(
    tmp_path: Path, resource: str
) -> None:
    """The campaign grain streamed fine before a breakdown failed (or the other way round): the run fails, no
    table of it loads, no sync is logged and nothing is left pending to load later without its sync row."""
    client = FailingReportClient(resource)
    pipeline = _pipeline(tmp_path)
    with pytest.raises(Exception, match=f"simulated outage on {resource}"):
        run_daily(pipeline, today=TODAY, customer_ids=[CUSTOMER], client=client, marts_sql=None)
    assert pipeline.last_trace is None or not pipeline.last_trace.last_load_info
    assert row_counts(pipeline).get("sync_windows", 0) == 0
    assert not pipeline.has_pending_data


def test_the_entities_failing_fails_the_run_and_loads_no_performance(tmp_path: Path) -> None:
    """The entity query has no date segment; its failure must stop the performance slices too."""

    class EntitiesDown(FakeGoogleAdsClient):
        def search_stream(self, customer_id: str, query: str) -> list[dict[str, Any]]:
            if "segments.date" not in query:
                raise ConnectionError("simulated outage on entities")
            return super().search_stream(customer_id, query)

    pipeline = _pipeline(tmp_path)
    with pytest.raises(Exception, match="simulated outage on entities"):
        run_daily(pipeline, today=TODAY, customer_ids=[CUSTOMER], client=EntitiesDown(), marts_sql=None)
    assert not pipeline.has_pending_data and row_counts(pipeline).get("performance_campaigns", 0) == 0


# --- a load that died after extract, and the run that resumes it ----------------------------------------


def test_a_package_left_by_a_failed_load_is_loaded_first_then_the_new_window(tmp_path: Path) -> None:
    """The warehouse refused the load after a complete extract: the package (data and its sync row) stays
    pending. The next run loads it before its own, so the newer window replaces the older slices and not the
    other way round, and nothing is left pending."""
    broken = _pipeline(tmp_path, fail_transiently_in_init=True)
    with pytest.raises(Exception, match="load"):
        run_daily(broken, today=TODAY, customer_ids=[CUSTOMER], client=FakeGoogleAdsClient(), marts_sql=None)
    assert broken.has_pending_data
    (stale_id,) = broken.list_normalized_load_packages()

    healthy = _pipeline(tmp_path)
    counts = run_daily(
        healthy,
        today=date(2026, 10, 6),
        customer_ids=[CUSTOMER],
        client=FakeGoogleAdsClient(),
        marts_sql=None,
    )
    assert counts["performance_campaigns"] == 9 and counts["sync_windows"] == 1  # 3 fixture days x 3
    assert not healthy.has_pending_data
    completed = healthy.list_completed_load_packages()
    assert stale_id in completed
    (new_id,) = healthy.last_trace.last_load_info.loads_ids  # type: ignore[union-attr]
    assert float(stale_id) < float(new_id)


# --- the hourly and daily runs over the same days --------------------------------------------------------


def test_the_hourly_and_daily_runs_shape_the_shared_day_identically(fake_client: FakeGoogleAdsClient) -> None:
    """Both runs replace the ``(customer, day)`` slice of yesterday. Whichever runs last, the day must hold
    the
    same rows, or the merge would flip the day's numbers every hour."""
    yesterday = date(2026, 10, 3)
    daily = google_ads(customer_ids=[CUSTOMER], client=fake_client, today=yesterday.replace(day=4))
    hourly = google_ads(
        customer_ids=[CUSTOMER], client=fake_client, window=Window(yesterday, date(2026, 10, 4)), mode="today"
    )
    for name in PERFORMANCE:
        from_daily = [r for r in daily.resources[name] if r["date"] == yesterday]
        from_hourly = [r for r in hourly.resources[name] if r["date"] == yesterday]
        assert from_daily and from_daily == from_hourly, name


def test_a_second_identical_run_logs_a_second_sync_and_the_same_data(
    tmp_path: Path, fake_client: FakeGoogleAdsClient
) -> None:
    """Idempotent data, append-only log: two runs leave two sync rows (one per run) and the same slices."""
    pipeline = _pipeline(tmp_path)
    kwargs: dict[str, Any] = {
        "today": TODAY,
        "customer_ids": [CUSTOMER],
        "client": fake_client,
        "marts_sql": None,
    }
    first = run_daily(pipeline, **kwargs)
    first_queries = list(fake_client.queries)
    second = run_daily(pipeline, **kwargs)
    assert fake_client.queries[len(first_queries) :] == first_queries  # the very same GAQL, in the same order
    assert {k: v for k, v in first.items() if k in PERFORMANCE} == {
        k: v for k, v in second.items() if k in PERFORMANCE
    }
    assert len(pipeline.list_completed_load_packages()) == 2 and not pipeline.has_pending_data


def test_report_order_in_config_does_not_change_the_rows(fake_client: FakeGoogleAdsClient) -> None:
    forward = google_ads(customer_ids=[CUSTOMER], client=fake_client, window=WINDOW, reports=list(REPORTS))
    backward = google_ads(
        customer_ids=[CUSTOMER], client=fake_client, window=WINDOW, reports=list(reversed(REPORTS))
    )
    for name in PERFORMANCE:
        assert list(forward.resources[name]) == list(backward.resources[name]), name
