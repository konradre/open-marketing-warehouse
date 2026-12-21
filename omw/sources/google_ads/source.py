"""The dlt source: two performance resources replacing their slice, campaign entities merged on id, a log."""

from __future__ import annotations

from collections.abc import Iterator, Sequence
from datetime import UTC, date, datetime
from typing import Any

import dlt
from dlt.common.schema.typing import TMergeDispositionDict
from dlt.destinations.adapters import clickhouse_adapter
from dlt.extract import DltResource

from omw.sources.google_ads.client import API_VERSION, GoogleAdsClient, oauth_token_provider
from omw.sources.google_ads.queries import REPORTS, Report, entities_query, performance_query
from omw.sources.google_ads.rows import (
    ENTITY_COLUMNS,
    MERGE_KEY,
    performance_columns,
    shape_entity,
    shape_performance,
)
from omw.sources.ids import id_list
from omw.sources.search_console.grains import column
from omw.sources.slices import Fetched, replace_slices, sliced_columns
from omw.sources.windows import Window, account_today, trailing_window

SOURCE_NAME = "google_ads"
CONVERSION_LAG_DAYS = 30
"""Google attributes conversions for up to 30 days after the click, booked on the click's day."""
RE_PULL_DAYS = CONVERSION_LAG_DAYS + 1
"""A conversion on the lag's last day is whole only once that day is over, so the first daily run that sees
it starts its window on the click's day: the lag plus that one day (slices ruling #10)."""

MERGE_DISPOSITION: TMergeDispositionDict = {"disposition": "merge", "strategy": "delete-insert"}


def _performance_resource(
    report: Report, client: GoogleAdsClient, customer_ids: Sequence[str], window: Window
) -> DltResource:
    columns = sliced_columns(performance_columns(report))

    def fetches() -> Iterator[Fetched]:
        query = performance_query(report, window)
        for customer_id in customer_ids:
            # One stream per customer and window; a failed stream raises before anything is yielded.
            rows = [shape_performance(report, item) for item in client.search_stream(customer_id, query)]
            yield Fetched({"customer_id": customer_id}, window, rows)

    resource = dlt.resource(
        # A day the re-pull no longer returns is cleared from its slice (omw.sources.slices).
        lambda: replace_slices(fetches(), MERGE_KEY, columns),
        name=f"performance_{report.name}",
        write_disposition=MERGE_DISPOSITION,
        merge_key=list(MERGE_KEY),
        columns=columns,
    )
    return clickhouse_adapter(resource, sort=[*MERGE_KEY, *report.keys])


def _entities_resource(client: GoogleAdsClient, customer_ids: Sequence[str]) -> DltResource:
    def rows() -> Iterator[list[dict[str, Any]]]:
        for customer_id in customer_ids:
            yield [shape_entity(item) for item in client.search_stream(customer_id, entities_query())]

    resource = dlt.resource(
        rows, name="campaigns", write_disposition="merge", primary_key="campaign_id", columns=ENTITY_COLUMNS
    )
    return clickhouse_adapter(resource, sort=["campaign_id"])


def _sync_windows_resource(customer_ids: Sequence[str], window: Window, mode: str = "daily") -> DltResource:
    def rows() -> Iterator[dict[str, Any]]:
        loaded_at = datetime.now(tz=UTC)
        for customer_id in customer_ids:
            yield {
                "customer_id": customer_id,
                "mode": mode,
                "window_start": window.start,
                "window_end": window.end,
                "loaded_at": loaded_at,
            }

    resource = dlt.resource(
        rows,
        name="sync_windows",
        write_disposition="append",
        columns={
            "customer_id": column("text"),
            "mode": column("text"),
            "window_start": column("date"),
            "window_end": column("date"),
            "loaded_at": column("timestamp"),
        },
    )
    return clickhouse_adapter(resource, sort=["customer_id", "window_start"])


@dlt.source(name=SOURCE_NAME, max_table_nesting=0)
def google_ads(
    customer_ids: Sequence[str] = dlt.config.value,
    developer_token: str | None = dlt.secrets.value,
    client_id: str | None = dlt.secrets.value,
    client_secret: str | None = dlt.secrets.value,
    refresh_token: str | None = dlt.secrets.value,
    login_customer_id: str | None = dlt.config.value,
    api_version: str = API_VERSION,
    window: Window | None = None,
    reports: Sequence[str] = tuple(REPORTS),
    entities: bool = True,
    client: GoogleAdsClient | None = None,
    today: date | None = None,
    mode: str = "daily",
) -> Iterator[DltResource]:
    """Google Ads performance and campaign entities for ``window`` (default: the last ``RE_PULL_DAYS`` = 31
    complete days).

    ``customer_ids`` and ``login_customer_id`` (the manager account) without dashes. ``client`` is
    injectable for tests; otherwise an OAuth refresh-token client is built from the secrets.
    """
    customer_ids = id_list(customer_ids)
    if not customer_ids:
        raise ValueError("google_ads needs at least one customer id (sources.google_ads.customer_ids)")
    unknown = set(reports) - set(REPORTS)
    if unknown:
        raise ValueError(f"unknown reports {sorted(unknown)}; choose from {sorted(REPORTS)}")
    if client is None:
        if not (developer_token and client_id and client_secret and refresh_token):
            raise ValueError(
                "google_ads needs developer_token, client_id, client_secret and refresh_token "
                "(sources.google_ads.* in .dlt/secrets.toml)"
            )
        client = GoogleAdsClient(
            oauth_token_provider(client_id, client_secret, refresh_token),
            developer_token,
            login_customer_id,
            api_version=api_version,
        )
    customers = list(dict.fromkeys(c.replace("-", "").strip() for c in customer_ids))
    if not all(customers):
        raise ValueError("google_ads customer_ids has a blank id (a trailing comma?)")
    window = window or trailing_window(today or account_today(), RE_PULL_DAYS)

    if entities:
        yield _entities_resource(client, customers)
    for name in reports:
        yield _performance_resource(REPORTS[name], client, customers, window)
    yield _sync_windows_resource(customers, window, mode)
