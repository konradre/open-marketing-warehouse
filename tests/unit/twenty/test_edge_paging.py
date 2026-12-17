"""Twenty edge cases over HTTP: cursor paging (many pages, empty and short pages, a missing cursor),
bounded retries on 429/5xx, auth and client errors surfaced without a retry. Synthetic pages, served by
``responses``."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, urlparse

import dlt
import pytest
import responses

from omw.sources.twenty import twenty
from omw.sources.twenty.source import PAGE_SIZE, default_session, rest_base_url
from tests.unit.twenty.conftest import BASE_URL, REST

COMPANIES = f"{REST}companies"


@pytest.fixture(autouse=True)
def _fresh_state(tmp_path: Path, request: pytest.FixtureRequest) -> None:
    """A pipeline of its own per test: cursors other tests stored must not filter rows here."""
    dlt.pipeline(
        f"twenty_edge_paging_{request.node.name[:40]}",
        destination=dlt.destinations.dummy(),
        pipelines_dir=str(tmp_path),
    ).activate()


def _session(max_attempts: int = 3) -> Any:
    return default_session(max_attempts=max_attempts, backoff_factor=0.0)


def _company(n: int) -> dict[str, Any]:
    return {
        "id": f"11111111-aaaa-4bbb-8ccc-{n:012d}",
        "name": f"Company {n}",
        "updatedAt": f"2026-10-01T10:{n // 60:02d}:{n % 60:02d}.000Z",
        "deletedAt": None,
    }


def _page(ids: range | list[int], has_next: bool, end_cursor: str | None) -> str:
    return json.dumps(
        {
            "data": {"companies": [_company(n) for n in ids]},
            "pageInfo": {"hasNextPage": has_next, "startCursor": None, "endCursor": end_cursor},
            "totalCount": len(ids),
        }
    )


def _query(call: Any) -> dict[str, list[str]]:
    return parse_qs(urlparse(str(call.request.url)).query)


def _companies(**kwargs: Any) -> list[dict[str, Any]]:
    source = twenty(base_url=BASE_URL, api_key="twenty-key", session=kwargs.pop("session", _session()))
    return list(source.resources["companies"])


def _after(cursor: str) -> Any:
    return responses.matchers.query_param_matcher({"starting_after": cursor}, strict_match=False)


def _no_cursor(request: Any) -> tuple[bool, str]:
    return "starting_after" not in parse_qs(urlparse(str(request.url)).query), "has a cursor"


@responses.activate
def test_three_full_and_short_pages_are_all_read_with_the_filter_kept_on_every_page() -> None:
    responses.get(COMPANIES, body=_page(range(1, 61), True, "c2"), match=[_no_cursor])
    responses.get(COMPANIES, body=_page(range(61, 121), True, "c3"), match=[_after("c2")])
    responses.get(COMPANIES, body=_page(range(121, 128), False, "c3-end"), match=[_after("c3")])
    rows = _companies()
    assert len(rows) == 127 and len({r["id"] for r in rows}) == 127
    assert len(responses.calls) == 3
    queries = [_query(c) for c in responses.calls]
    assert [q.get("starting_after") for q in queries] == [None, ["c2"], ["c3"]]
    # Page 2 and 3 must still carry the incremental filter, page size and order: without them the API would
    # return every record (or a different order) from the cursor on.
    for q in queries:
        assert q["filter"] == ['updatedAt[gte]:"1970-01-01T00:00:00Z"']
        assert q["limit"] == [str(PAGE_SIZE)] and q["order_by"] == ["updatedAt[AscNullsLast]"]


@responses.activate
def test_an_empty_first_page_yields_nothing_and_asks_once() -> None:
    responses.get(COMPANIES, body=_page([], False, None))
    assert _companies() == []
    assert len(responses.calls) == 1


@responses.activate
def test_an_empty_last_page_after_a_full_one_ends_the_paging() -> None:
    responses.get(COMPANIES, body=_page(range(1, 61), True, "c2"), match=[_no_cursor])
    responses.get(COMPANIES, body=_page([], False, None), match=[_after("c2")])
    assert len(_companies()) == 60
    assert len(responses.calls) == 2


@responses.activate
def test_more_pages_announced_without_a_cursor_stop_instead_of_rereading_page_one() -> None:
    responses.get(COMPANIES, body=_page(range(1, 4), True, None))
    rows = _companies()
    assert [r["name"] for r in rows] == ["Company 1", "Company 2", "Company 3"]
    assert len(responses.calls) == 1  # no loop back to the first page


@responses.activate
def test_a_page_without_page_info_is_an_error_not_a_silent_last_page() -> None:
    responses.get(COMPANIES, body=json.dumps({"data": {"companies": [_company(1)]}}))
    with pytest.raises(Exception, match="(?i)has more|pageInfo"):
        _companies()


@responses.activate
def test_a_429_is_retried_and_the_page_still_loads() -> None:
    responses.get(COMPANIES, status=429, headers={"Retry-After": "0"}, json={"message": "Too Many Requests"})
    responses.get(COMPANIES, body=_page(range(1, 3), False, "end"))
    assert len(_companies()) == 2
    assert len(responses.calls) == 2


@pytest.mark.parametrize("status", [500, 502, 503, 504])
@responses.activate
def test_a_5xx_is_retried_and_the_page_still_loads(status: int) -> None:
    responses.get(COMPANIES, status=status, json={"message": "upstream"})
    responses.get(COMPANIES, body=_page(range(1, 3), False, "end"))
    assert len(_companies()) == 2
    assert len(responses.calls) == 2


@responses.activate
def test_a_persistent_5xx_is_retried_a_bounded_number_of_times_then_surfaces() -> None:
    responses.get(COMPANIES, status=503, json={"message": "unavailable"})
    with pytest.raises(Exception, match="503"):
        _companies(session=_session(max_attempts=4))
    assert len(responses.calls) == 4


@responses.activate
def test_a_429_on_page_two_retries_the_same_cursor() -> None:
    responses.get(COMPANIES, body=_page(range(1, 61), True, "c2"), match=[_no_cursor])
    responses.get(COMPANIES, status=429, headers={"Retry-After": "0"}, json={}, match=[_after("c2")])
    responses.get(COMPANIES, body=_page(range(61, 63), False, "end"), match=[_after("c2")])
    assert len(_companies()) == 62
    assert [_query(c).get("starting_after") for c in responses.calls] == [None, ["c2"], ["c2"]]
    assert all(c.request.headers["Authorization"] == "Bearer twenty-key" for c in responses.calls)


@pytest.mark.parametrize("status", [401, 403])
@responses.activate
def test_an_auth_error_on_a_later_page_surfaces_and_is_not_retried(status: int) -> None:
    responses.get(COMPANIES, body=_page(range(1, 61), True, "c2"), match=[_no_cursor])
    responses.get(COMPANIES, status=status, json={"statusCode": status}, match=[_after("c2")])
    with pytest.raises(Exception, match=str(status)):
        _companies(session=_session(max_attempts=5))
    assert len(responses.calls) == 2


@pytest.mark.parametrize("status", [400, 403, 404])
@responses.activate
def test_a_client_error_is_not_retried(status: int) -> None:
    responses.get(COMPANIES, status=status, json={"statusCode": status, "message": "bad"})
    with pytest.raises(Exception, match=str(status)):
        _companies(session=_session(max_attempts=5))
    assert len(responses.calls) == 1


def test_the_rest_base_url_takes_a_trailing_slash_or_a_path_prefix() -> None:
    assert rest_base_url("https://crm.example.test") == "https://crm.example.test/rest/"
    assert rest_base_url("https://crm.example.test///") == "https://crm.example.test/rest/"
    assert rest_base_url("https://example.test/twenty/") == "https://example.test/twenty/rest/"


@responses.activate
def test_a_base_url_with_a_trailing_slash_asks_the_same_endpoint() -> None:
    responses.get(COMPANIES, body=_page(range(1, 2), False, "end"))
    source = twenty(base_url=BASE_URL + "/", api_key="twenty-key", session=_session())
    assert len(list(source.resources["companies"])) == 1
    assert str(responses.calls[0].request.url).startswith(f"{REST}companies?")
