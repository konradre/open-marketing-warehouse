"""Edge cases of the source and the daily run: restated days, re-runs, partial outages, empty customers,
the intraday mode and the sync log instants. Dummy destination only."""

from __future__ import annotations

from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any

import dlt
import pytest

from omw.pipelines.google_ads import EmptyWindowError, row_counts, run_daily
from omw.sources.google_ads import google_ads
from omw.sources.windows import Window
from tests.unit.google_ads.conftest import CUSTOMER, FakeGoogleAdsClient, fixture_results

TODAY = date(2026, 10, 5)
WINDOW = Window(date(2026, 10, 1), date(2026, 10, 3))
OTHER = "9876543210"


class EmptyForSomeClient(FakeGoogleAdsClient):
    """Answers like the fake, except that ``empty`` customers have no performance rows in any window."""

    def __init__(self, empty: set[str]) -> None:
        super().__init__()
        self.empty = empty

    def search_stream(self, customer_id: str, query: str) -> list[dict[str, Any]]:
        rows = super().search_stream(customer_id, query)
        if customer_id in self.empty and "segments.date" in query:
            return []
        return rows


def _pipeline(tmp_path: Path, name: str = "google_ads_edge") -> dlt.Pipeline:
    return dlt.pipeline(
        pipeline_name=name,
        destination=dlt.destinations.dummy(completed_prob=1.0),
        dataset_name="google_ads",
        pipelines_dir=str(tmp_path),
    )


def _campaign_rows(client: FakeGoogleAdsClient, customers: list[str] | None = None) -> list[dict[str, Any]]:
    source = google_ads(customer_ids=customers or [CUSTOMER], client=client, window=WINDOW)
    return list(source.resources["performance_campaigns"])


def test_a_restated_day_comes_back_once_per_campaign_with_the_new_numbers(
    fake_client: FakeGoogleAdsClient,
) -> None:
    """The re-pull carries each (customer, day, campaign) once; the restated day has only its new values, and
    the merge key makes the load replace the whole (customer, day) slice instead of appending a copy."""
    before = _campaign_rows(fake_client)
    fake_client.restated = {"2026-10-02": fixture_results("campaigns_restated_2026-10-02")}
    after = _campaign_rows(fake_client)

    keys = [(r["customer_id"], r["date"], r["campaign_id"]) for r in after]
    assert len(keys) == len(set(keys)) == 9
    restated = {r["campaign_id"]: r for r in after if r["date"] == date(2026, 10, 2)}
    assert restated["20010003"]["cost_micros"] == 98_500_000 and restated["20010003"]["conversions"] == 24.0
    assert restated["20010001"]["conversions"] == 15.0 and restated["20010001"]["conversions_value"] == 1210.0
    untouched = [r for r in after if r["date"] != date(2026, 10, 2)]
    assert untouched == [r for r in before if r["date"] != date(2026, 10, 2)]

    schema: dict[str, Any] = dict(
        google_ads(customer_ids=[CUSTOMER], client=fake_client, window=WINDOW)
        .resources["performance_campaigns"]
        .compute_table_schema()
    )
    assert schema["write_disposition"] == "merge" and schema["x-merge-strategy"] == "delete-insert"
    assert sorted(c for c, h in schema["columns"].items() if h.get("merge_key")) == ["customer_id", "date"]


def test_a_re_run_of_the_same_window_yields_the_same_rows(fake_client: FakeGoogleAdsClient) -> None:
    first = google_ads(customer_ids=[CUSTOMER], client=fake_client, window=WINDOW)
    second = google_ads(customer_ids=[CUSTOMER], client=fake_client, window=WINDOW)
    for name in ("performance_campaigns", "performance_ad_groups", "performance_search_terms", "campaigns"):
        assert list(first.resources[name]) == list(second.resources[name]), name


def test_a_re_run_of_the_daily_job_loads_the_same_counts(
    tmp_path: Path, fake_client: FakeGoogleAdsClient
) -> None:
    pipeline = _pipeline(tmp_path)
    kwargs: dict[str, Any] = {
        "today": TODAY,
        "customer_ids": [CUSTOMER],
        "client": fake_client,
        "marts_sql": None,
    }
    first = run_daily(pipeline, **kwargs)
    second = run_daily(pipeline, **kwargs)
    data = {name: count for name, count in first.items() if not name.startswith("_dlt")}
    assert data == {name: second[name] for name in data} and first["sync_windows"] == 1


def test_an_outage_on_the_second_customer_fails_the_run_and_loads_nothing(tmp_path: Path) -> None:
    """Customer one streamed fine before customer two failed: nothing loads, no sync is logged, and nothing
    is left pending for the next run to load without its sync row."""
    client = FakeGoogleAdsClient()
    client.fail_customers = {OTHER}
    pipeline = _pipeline(tmp_path)
    with pytest.raises(Exception, match="simulated outage"):
        run_daily(pipeline, today=TODAY, customer_ids=[CUSTOMER, OTHER], client=client, marts_sql=None)
    assert pipeline.last_trace is None or not pipeline.last_trace.last_load_info
    assert row_counts(pipeline).get("sync_windows", 0) == 0
    assert not pipeline.has_pending_data


@pytest.mark.xfail(
    strict=True,
    reason="BUG: one configured customer with zero campaign rows is a silent success when another has rows",
)
def test_a_customer_with_no_rows_beside_one_with_rows_is_a_failed_sync(tmp_path: Path) -> None:
    """A window that should have data and loads none is a failure recorded in ops (dlt-custom-source skill).
    The daily run already fails when its only customer answers empty (``EmptyWindowError``: a wrong
    customer, a dead token or an empty answer). The same answer must not pass unnoticed because a second
    customer had rows: the run fails, or at least logs no sync for the customer that loaded nothing."""
    client = EmptyForSomeClient(empty={OTHER})
    pipeline = _pipeline(tmp_path)
    try:
        run_daily(pipeline, today=TODAY, customer_ids=[CUSTOMER, OTHER], client=client, marts_sql=None)
    except EmptyWindowError:
        return
    # Two customers configured, one of them loaded nothing: at most one sync row may be written.
    assert row_counts(pipeline).get("sync_windows", 0) < 2


def test_the_single_empty_customer_is_still_a_failed_sync(tmp_path: Path) -> None:
    client = EmptyForSomeClient(empty={CUSTOMER})
    pipeline = _pipeline(tmp_path)
    with pytest.raises(EmptyWindowError):
        run_daily(pipeline, today=TODAY, customer_ids=[CUSTOMER], client=client, marts_sql=None)
    assert row_counts(pipeline).get("sync_windows", 0) == 0


def test_an_empty_intraday_window_is_not_a_failure_and_logs_a_today_sync(tmp_path: Path) -> None:
    """Two quiet days are a valid answer for the hourly job; its log row is marked ``today`` so freshness of
    the daily re-pull never counts it."""
    client = EmptyForSomeClient(empty={CUSTOMER})
    pipeline = _pipeline(tmp_path)
    counts = run_daily(
        pipeline,
        customer_ids=[CUSTOMER],
        client=client,
        marts_sql=None,
        window=Window(date(2026, 10, 4), date(2026, 10, 5)),
        mode="today",
        fail_on_empty=False,
    )
    assert counts.get("performance_campaigns", 0) == 0 and counts["sync_windows"] == 1


def test_the_sync_log_row_carries_mode_window_and_a_utc_instant(fake_client: FakeGoogleAdsClient) -> None:
    window = Window(date(2026, 10, 4), date(2026, 10, 5))
    before = datetime.now(tz=UTC)
    source = google_ads(customer_ids=["123-456-7890"], client=fake_client, window=window, mode="today")
    (row,) = list(source.resources["sync_windows"])
    after = datetime.now(tz=UTC)
    assert row["customer_id"] == "1234567890" and row["mode"] == "today"
    assert row["window_start"] == date(2026, 10, 4) and row["window_end"] == date(2026, 10, 5)
    loaded_at = row["loaded_at"]
    assert loaded_at.tzinfo is not None and loaded_at.utcoffset().total_seconds() == 0
    assert before <= loaded_at <= after


def test_dashed_customer_ids_are_queried_without_dashes(fake_client: FakeGoogleAdsClient) -> None:
    rows = _campaign_rows(fake_client, ["123-456-7890"])
    assert {c for c, _ in fake_client.queries} == {CUSTOMER}
    assert {r["customer_id"] for r in rows} == {CUSTOMER}


def test_an_empty_customer_list_is_refused(fake_client: FakeGoogleAdsClient) -> None:
    with pytest.raises(ValueError, match="at least one customer id"):
        google_ads(customer_ids=[], client=fake_client)


def test_only_the_selected_reports_are_queried(fake_client: FakeGoogleAdsClient) -> None:
    source = google_ads(
        customer_ids=[CUSTOMER], client=fake_client, window=WINDOW, reports=[], entities=False
    )
    assert set(source.resources) == {"sync_windows"}
    list(source.resources["sync_windows"])
    assert fake_client.queries == []
