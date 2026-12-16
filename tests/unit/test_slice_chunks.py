"""One run, many chunks, one slice replaced once (``omw.sources.slices``, DESIGN.md §4).

A re-pulled window rarely comes back in one answer: Meta asks one job per account and day, GA4 and Search
Console page their reports, Google Ads streams its results in chunks, and LinkedIn splits under its response
cap (``tests/unit/linkedin_ads/test_slice_chunks.py``). Every source must still replace each
(account|property, day) slice exactly once per run: every chunk's rows are loaded, and a day is cleared only
when it came back empty in every chunk that asked for it, by one clearing row that follows all the data.

``_delete_insert`` models dlt's ``delete-insert`` from the hints each resource declares (delete the rows whose
merge-key values appear in the load, insert the load's rows its ``hard_delete`` column does not flag);
``tests/unit/test_slices.py`` checks the same against the SQL dlt runs on ClickHouse.
"""

from __future__ import annotations

from collections import Counter
from datetime import date, timedelta
from types import SimpleNamespace
from typing import Any

from dlt.extract import DltResource

from omw.pacing import MetaPacer
from omw.sources.columns import column
from omw.sources.ga4 import ga4
from omw.sources.ga4.client import GA4Client
from omw.sources.google_ads import google_ads
from omw.sources.google_ads.client import GoogleAdsClient
from omw.sources.meta_ads import meta_ads
from omw.sources.search_console import search_console
from omw.sources.search_console.client import SearchConsoleClient
from omw.sources.slices import Fetched, is_cleared, replace_slices, sliced_columns
from omw.sources.windows import Window
from tests.unit.ga4.conftest import fixture_rows as ga4_rows
from tests.unit.google_ads.conftest import fixture_results
from tests.unit.meta_ads.conftest import FakeAccount, FakeJob
from tests.unit.search_console.conftest import fixture_rows as console_rows

WINDOW = Window(date(2026, 10, 1), date(2026, 10, 3))
DAY_2 = date(2026, 10, 2)


def _pull(resource: DltResource) -> tuple[list[dict[str, Any]], list[str], list[str]]:
    hints: dict[str, Any] = dict(resource.compute_table_schema())
    assert hints["write_disposition"] == "merge" and hints["x-merge-strategy"] == "delete-insert"
    key = [name for name, hint in hints["columns"].items() if hint.get("merge_key")]
    hard_delete = [name for name, hint in hints["columns"].items() if hint.get("hard_delete")]
    return list(resource), key, hard_delete


def _delete_insert(
    table: list[dict[str, Any]], load: list[dict[str, Any]], key: list[str], hard_delete: list[str]
) -> list[dict[str, Any]]:
    incoming = {tuple(row[k] for k in key) for row in load}
    kept = [row for row in table if tuple(row[k] for k in key) not in incoming]
    return kept + [row for row in load if not any(row.get(name) for name in hard_delete)]


def _replaced_once(
    table: list[dict[str, Any]], load: list[dict[str, Any]], key: list[str], hard_delete: list[str]
) -> list[tuple[Any, ...]]:
    """Load ``load`` over ``table`` and check that each slice was replaced once by every chunk's rows.
    Returns the merge-key values of the clearing rows, in order."""
    data = [row for row in load if not is_cleared(row)]
    cleared = [row for row in load if is_cleared(row)]
    cleared_keys = [tuple(row[k] for k in key) for row in cleared]
    assert not [k for k, n in Counter(cleared_keys).items() if n > 1]  # one clearing row per (slice, day)
    assert not {tuple(row[k] for k in key) for row in data} & set(cleared_keys)  # never a day with rows
    if cleared and data:
        assert load.index(cleared[0]) > max(i for i, row in enumerate(load) if not is_cleared(row))
    after = _delete_insert(table, load, key, hard_delete)
    for values in {tuple(row[k] for k in key) for row in load}:
        slice_rows = sorted(str(row) for row in after if tuple(row[k] for k in key) == values)
        assert slice_rows == sorted(str(row) for row in data if tuple(row[k] for k in key) == values)
    return cleared_keys


# --- the mechanism --------------------------------------------------------------------------------------


COLUMNS = sliced_columns({"account_id": column("text"), "date": column("date"), "spend": column("decimal")})


def test_parts_of_one_slice_interleaved_with_others_clear_each_empty_day_once_after_all_rows() -> None:
    def row(account: str, day: int) -> dict[str, Any]:
        return {"account_id": account, "date": date(2026, 10, day), "spend": day}

    many = [row("1", 1) for _ in range(12_000)]  # more than two pages of their own
    fetched = [
        Fetched({"account_id": "1"}, [date(2026, 10, 1)], many),
        Fetched({"account_id": "2"}, WINDOW, [row("2", 1)]),
        Fetched({"account_id": "1"}, [DAY_2], [row("1", 2)]),
        Fetched({"account_id": "1"}, [date(2026, 10, 3)], []),
        Fetched({"account_id": "2"}, [date(2026, 10, 3)], [row("2", 3)]),
    ]
    load = [item for page in replace_slices(fetched, ("account_id", "date"), COLUMNS) for item in page]
    assert len([item for item in load if not is_cleared(item)]) == 12_000 + 3
    cleared = _replaced_once([], load, ["account_id", "date"], ["_omw_cleared"])
    assert cleared == [("1", date(2026, 10, 3)), ("2", DAY_2)]


# --- Meta: one job per account and day ---------------------------------------------------------------------


class EmptyDay(FakeAccount):
    def __init__(self, empty: date, **kwargs: Any) -> None:
        super().__init__(**kwargs)
        self.empty = empty

    def get_insights(self, params: dict[str, Any], is_async: bool = False) -> FakeJob:
        job = super().get_insights(params, is_async)
        return FakeJob([]) if params["time_range"]["since"] == self.empty.isoformat() else job


def test_meta_keeps_every_days_job_of_every_account() -> None:
    accounts = ["100000000000001", "100000000000002"]
    pacer = MetaPacer(sleep=lambda _: None)
    first = {a: FakeAccount(account_id=a, pacer=pacer) for a in accounts}
    resource = meta_ads(account_ids=accounts, accounts=first, pacer=pacer, window=WINDOW, entities=[])
    table = _delete_insert([], *_pull(resource.resources["insights_campaigns"]))
    assert {(row["account_id"], row["date"]) for row in table} == {(a, d) for a in accounts for d in WINDOW}

    longer = Window(WINDOW.start, WINDOW.end + timedelta(days=1))  # 10-04 has no insights for anyone
    again = {accounts[0]: FakeAccount(account_id=accounts[0], pacer=pacer)}
    again[accounts[1]] = EmptyDay(DAY_2, account_id=accounts[1], pacer=pacer)
    source = meta_ads(account_ids=accounts, accounts=again, pacer=pacer, window=longer, entities=[])
    load, key, hard_delete = _pull(source.resources["insights_campaigns"])
    assert sorted(_replaced_once(table, load, key, hard_delete)) == [
        (accounts[0], longer.end),
        (accounts[1], DAY_2),
        (accounts[1], longer.end),
    ]


# --- GA4 and Search Console: paged reports -------------------------------------------------------------


class PagedGA4(GA4Client):
    """The real paging loop, one row per page, over the fixture rows; ``drop`` removes (property, day)."""

    def __init__(self, drop: set[tuple[str, str]] = frozenset()) -> None:  # type: ignore[assignment]
        super().__init__(lambda: "token", session=object(), limit=1)  # type: ignore[arg-type]
        self.drop = drop
        self.pages = 0

    def _post(self, property_id: str, body: dict[str, Any]) -> dict[str, Any]:
        self.pages += 1
        rows = [
            r
            for r in ga4_rows("core")
            if (property_id, r["dimensionValues"][0]["value"]) not in self.drop
            and body["dateRanges"][0]["startDate"].replace("-", "")
            <= r["dimensionValues"][0]["value"]
            <= body["dateRanges"][0]["endDate"].replace("-", "")
        ]
        return {"rows": rows[body["offset"] : body["offset"] + body["limit"]], "rowCount": len(rows)}


def test_ga4_keeps_every_page_of_every_property() -> None:
    properties = ["111111111", "222222222"]
    table = _delete_insert(
        [],
        *_pull(
            ga4(property_ids=properties, client=PagedGA4(), window=WINDOW, grains=["core"]).resources["core"]
        ),
    )
    assert len(table) == 6
    client = PagedGA4(drop={(properties[1], "20261002")})
    source = ga4(property_ids=properties, client=client, window=WINDOW, grains=["core"])
    load, key, hard_delete = _pull(source.resources["core"])
    assert client.pages >= 5  # one page per row and property: the slice came in many answers
    assert _replaced_once(table, load, key, hard_delete) == [(properties[1], DAY_2)]


class PagedConsole(SearchConsoleClient):
    def __init__(self, drop: set[tuple[str, str]] = frozenset()) -> None:  # type: ignore[assignment]
        super().__init__(lambda: "token", session=object(), row_limit=1)  # type: ignore[arg-type]
        self.drop = drop
        self.pages = 0

    def _post(self, site_url: str, body: dict[str, Any]) -> list[dict[str, Any]]:
        self.pages += 1
        rows = [
            r
            for r in console_rows("core")
            if (site_url, r["keys"][0]) not in self.drop
            and body["startDate"] <= r["keys"][0] <= body["endDate"]
        ]
        return rows[body["startRow"] : body["startRow"] + body["rowLimit"]]


def test_search_console_keeps_every_page_of_every_property() -> None:
    sites = ["sc-domain:one.test", "sc-domain:two.test"]

    def pull(client: PagedConsole) -> Any:
        return _pull(
            search_console(site_urls=sites, client=client, window=WINDOW, grains=["core"]).resources["core"]
        )

    table = _delete_insert([], *pull(PagedConsole()))
    assert len(table) == 6
    client = PagedConsole(drop={(sites[0], "2026-10-02")})
    load, key, hard_delete = pull(client)
    assert client.pages >= 5
    assert _replaced_once(table, load, key, hard_delete) == [(sites[0], "web", DAY_2)]


# --- Google Ads: a stream of chunks ------------------------------------------------------------------------


class ChunkedStream:
    """A session whose searchStream answer is one chunk per result, for the customer in the URL."""

    def __init__(self, drop: set[tuple[str, str]] = frozenset()) -> None:  # type: ignore[assignment]
        self.drop = drop

    def post(self, url: str, json: dict[str, Any], headers: Any, timeout: Any) -> Any:
        customer = url.split("/customers/", 1)[1].split("/", 1)[0]
        start, end = json["query"].split("segments.date BETWEEN '", 1)[1].split("' AND '")
        end = end[:10]
        chunks = []
        for result in fixture_results("campaigns_stream"):
            day = result["segments"]["date"]
            if start <= day <= end and (customer, day) not in self.drop:
                chunks.append({"results": [{**result, "customer": {**result["customer"], "id": customer}}]})
        return SimpleNamespace(status_code=200, json=lambda: chunks)


def test_google_ads_keeps_every_chunk_of_every_customer() -> None:
    customers = ["1111111111", "2222222222"]

    def pull(session: ChunkedStream) -> Any:
        client = GoogleAdsClient(lambda: "token", "dev-token", session=session)  # type: ignore[arg-type]
        source = google_ads(
            customer_ids=customers, client=client, window=WINDOW, entities=False, reports=["campaigns"]
        )
        return _pull(source.resources["performance_campaigns"])

    table = _delete_insert([], *pull(ChunkedStream()))
    assert {(row["customer_id"], row["date"]) for row in table} == {(c, d) for c in customers for d in WINDOW}
    load, key, hard_delete = pull(ChunkedStream(drop={(customers[0], "2026-10-02")}))
    assert _replaced_once(table, load, key, hard_delete) == [(customers[0], DAY_2)]
