"""Twenty edge cases, round 2: hostile or malformed input (a cursor that never moves, a cursor with URL
characters, stage names built to break out of a view), the stage rewrite run twice or switched back, and
boundary instants (leap day, year end, a daylight-saving fold) in the shapers and the cursor filter."""

from __future__ import annotations

import json
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, urlparse
from zoneinfo import ZoneInfo

import dlt
import pytest
import responses

from omw.pipelines.marts import statements
from omw.pipelines.twenty import (
    DEFAULT_WON_STAGES,
    MARTS_SQL,
    TIMELINE_SQL,
    lost_stages,
    render_won_stages,
    won_stages,
)
from omw.sources.twenty import shape_company, shape_opportunity, twenty
from omw.sources.twenty.activity import shape_task
from omw.sources.twenty.source import default_session, deleted_at_filter, updated_at_filter
from omw.sources.twenty.timeline import shape_timeline_activity
from tests.unit.twenty.conftest import BASE_URL, REST

COMPANIES = f"{REST}companies"


@pytest.fixture(autouse=True)
def _fresh_state(tmp_path: Path, request: pytest.FixtureRequest) -> None:
    dlt.pipeline(
        f"twenty_edge2_hostile_{request.node.name[:40]}",
        destination=dlt.destinations.dummy(),
        pipelines_dir=str(tmp_path),
    ).activate()


def _session() -> Any:
    return default_session(max_attempts=3, backoff_factor=0.0)


def _page(ids: range, has_next: bool, end_cursor: str | None) -> dict[str, Any]:
    return {
        "data": {
            "companies": [
                {"id": f"c-{n}", "name": f"Company {n}", "updatedAt": "2026-10-01T10:00:00.000Z"} for n in ids
            ]
        },
        "pageInfo": {"hasNextPage": has_next, "startCursor": None, "endCursor": end_cursor},
    }


# --- paging on hostile cursors -----------------------------------------------------------------------------


def _first(request: Any) -> tuple[bool, str]:
    return "starting_after" not in parse_qs(urlparse(str(request.url)).query), "has a cursor"


class _PagedForeverError(Exception):
    pass


@responses.activate
@pytest.mark.xfail(
    strict=True,
    reason="BUG: a page that announces more and hands back the cursor it was asked with is requested again "
    "and again; the run never ends (no repeated-cursor guard on the paginator)",
)
def test_a_cursor_that_never_moves_stops_the_paging_instead_of_asking_forever() -> None:
    calls = 0

    def answer(request: Any) -> tuple[int, dict[str, str], str]:
        nonlocal calls
        calls += 1
        if calls > 20:
            raise _PagedForeverError(f"asked {calls} times")
        # Every page says there is more, and its end cursor is the same one: the cursor never moves.
        return 200, {}, json.dumps(_page(range(1, 61), True, "stuck"))

    responses.add_callback(responses.GET, COMPANIES, callback=answer, content_type="application/json")
    source = twenty(base_url=BASE_URL, api_key="k", session=_session())
    error: BaseException | None = None
    try:
        list(source.resources["companies"])
    except Exception as exc:  # stopping with an error of its own is fine; looping is not
        error = exc
    assert calls <= 3, f"asked for the same page {calls} times"
    assert "asked" not in str(error)  # not stopped by this test's own guard


@responses.activate
def test_a_cursor_with_url_characters_is_sent_back_exactly() -> None:
    """Twenty's cursors are base64: ``+``, ``/`` and ``=`` must reach the API as they were given, never as a
    space or a cut value."""
    cursor = "WyIyMDI2LTEwLTAxIiwiYSJd+/x=="
    responses.get(COMPANIES, json=_page(range(1, 61), True, cursor), match=[_first])
    responses.get(
        COMPANIES,
        json=_page(range(61, 63), False, None),
        match=[responses.matchers.query_param_matcher({"starting_after": cursor}, strict_match=False)],
    )
    source = twenty(base_url=BASE_URL, api_key="k", session=_session())
    assert len(list(source.resources["companies"])) == 62
    second = str(responses.calls[1].request.url)
    assert parse_qs(urlparse(second).query)["starting_after"] == [cursor]
    assert "+" not in urlparse(second).query.split("starting_after=")[1].split("&")[0]


@responses.activate
def test_has_next_page_sent_as_text_is_read_as_a_flag() -> None:
    """A proxy or an older instance may send ``"false"`` as text; that is the last page, not more pages."""
    body = _page(range(1, 3), False, "end")
    body["pageInfo"]["hasNextPage"] = "false"
    responses.get(COMPANIES, json=body)
    source = twenty(base_url=BASE_URL, api_key="k", session=_session())
    assert len(list(source.resources["companies"])) == 2
    assert len(responses.calls) == 1


# --- stage names built to break out of the view ------------------------------------------------------------


@pytest.mark.parametrize(
    "hostile",
    [
        "A/*won_stages*/",  # a marker of the rewrite itself
        "WON*/ OR 1 --",
        "WON\\",  # a backslash would escape the closing quote
        "WON\\'",
        "WОN",  # a Cyrillic O that reads as WON
        "WON\tX",
        "WON\x00",
        "50%",
        "WON;",
        "WON)",
        "/WON",
    ],
)
def test_a_stage_name_that_could_change_the_view_is_refused(hostile: str) -> None:
    with pytest.raises(ValueError, match="is not a stage name"):
        won_stages([hostile])
    with pytest.raises(ValueError, match="is not a stage name"):
        lost_stages([hostile])
    with pytest.raises(ValueError, match="is not a stage name"):
        render_won_stages(["WON"], [hostile])


def test_an_odd_but_plain_stage_name_stays_inside_its_quotes() -> None:
    odd = "Won -- Q1 / EU: A&B+C"
    marts = statements(render_won_stages([odd], ["Lost - 2"])(MARTS_SQL.read_text()))
    assert len(marts) == 3
    assert f"o.stage IN (/*won_stages*/'{odd}'/*won_stages*/) AS is_won" in marts[0]
    assert "has([/*lost_stages*/'Lost - 2'/*lost_stages*/], o.stage) AS is_lost" in marts[0]
    timeline = statements(render_won_stages([odd])(TIMELINE_SQL.read_text()))
    assert len(timeline) == 1 and timeline[0].count(f"'{odd}'") == 2


@pytest.mark.parametrize("sql_file", [MARTS_SQL, TIMELINE_SQL], ids=lambda p: p.name)
def test_the_stage_rewrite_is_idempotent_and_switching_back_restores_the_file(sql_file: Path) -> None:
    """Each run renders the committed file; rendering a rendered text again, or rendering the default over a
    customised text, must give the same SQL, so a second identical run applies identical views."""
    text = sql_file.read_text()
    custom = render_won_stages(["WON", "RENEWED"], ["LOST"])
    once = custom(text)
    assert custom(once) == once
    assert render_won_stages(DEFAULT_WON_STAGES)(once) == text
    narrower = render_won_stages(["WON"])(once)
    assert "'RENEWED'" not in narrower and "'LOST'" not in narrower
    assert narrower == render_won_stages(["WON"])(text)


@pytest.mark.xfail(
    strict=True,
    reason="BUG: lost_stages(won=...) takes a bare string as a list of letters, though won_stages and "
    "lost_stages' own list treat a bare string as one stage; a stage both won and lost slips through",
)
def test_a_won_stage_given_as_a_bare_string_still_cannot_also_be_lost() -> None:
    with pytest.raises(ValueError, match="CUSTOMER is also a closed-won stage"):
        lost_stages(["CUSTOMER"], won="CUSTOMER")
    assert lost_stages(["C"], won="CUSTOMER") == ("C",)


# --- boundary instants -------------------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("sent", "utc_day"),
    [
        ("2028-03-01T03:00:00+08:00", date(2028, 2, 29)),  # leap day in UTC, the 1st in Perth
        ("2028-02-29T23:59:59.999999Z", date(2028, 2, 29)),
        ("2028-03-01T00:00:00Z", date(2028, 3, 1)),
        ("2027-01-01T07:59:59+08:00", date(2026, 12, 31)),  # year end
        ("2027-01-01T08:00:00+08:00", date(2027, 1, 1)),
        ("2026-10-31T23:30:00-01:00", date(2026, 11, 1)),  # month end the other way
    ],
)
def test_the_utc_day_of_a_record_is_the_day_of_its_utc_instant(sent: str, utc_day: date) -> None:
    """Marts date Twenty rows by the UTC day (SEMANTICS.md, Time and trust)."""
    company = shape_company({"id": "c", "createdAt": sent})
    assert company["created_at"].astimezone(UTC).date() == utc_day
    event = shape_timeline_activity({"id": "e", "happensAt": sent})
    assert event["happens_at"].astimezone(UTC).date() == utc_day


def test_a_leap_day_close_date_is_kept() -> None:
    assert shape_opportunity({"id": "o", "closeDate": "2028-02-29"})["close_date"] == datetime(
        2028, 2, 29, tzinfo=UTC
    )
    assert shape_task({"id": "t", "dueAt": "2028-02-29T23:00:00-02:00"})["due_at"] == datetime(
        2028, 3, 1, 1, 0, tzinfo=UTC
    )


def test_the_two_instants_of_a_daylight_saving_fold_stay_an_hour_apart() -> None:
    """New York repeats 01:30 on 2026-11-01. Twenty's offsets tell the two apart; so must the rows and the
    cursor filter built from them."""
    early = shape_company({"id": "c", "updatedAt": "2026-11-01T01:30:00-04:00"})["updated_at"]
    late = shape_company({"id": "c", "updatedAt": "2026-11-01T01:30:00-05:00"})["updated_at"]
    assert (late - early).total_seconds() == 3600
    assert updated_at_filter(early) == 'updatedAt[gte]:"2026-11-01T05:30:00Z"'
    assert updated_at_filter(late) == 'updatedAt[gte]:"2026-11-01T06:30:00Z"'
    zone = ZoneInfo("America/New_York")
    assert updated_at_filter(datetime(2026, 11, 1, 1, 30, tzinfo=zone, fold=0)) == updated_at_filter(early)
    assert deleted_at_filter(datetime(2026, 11, 1, 1, 30, tzinfo=zone, fold=1)) == (
        'and(deletedAt[is]:NOT_NULL,deletedAt[gte]:"2026-11-01T06:30:00Z")'
    )


def test_a_cursor_on_the_last_instant_of_a_leap_day_asks_from_that_day() -> None:
    cursor = datetime(2028, 2, 29, 23, 59, 59, 999_999, tzinfo=UTC)
    assert updated_at_filter(cursor) == 'updatedAt[gte]:"2028-02-29T23:59:59Z"'


def test_more_than_six_fraction_digits_never_move_an_instant_later() -> None:
    """Postgres keeps microseconds, a proxy may add digits: the row must never sit after the true instant,
    or the cursor built from it would skip a record at the boundary."""
    row = shape_company({"id": "c", "updatedAt": "2026-10-01T10:00:00.9999999Z"})
    assert row["updated_at"] == datetime(2026, 10, 1, 10, 0, 0, 999_999, tzinfo=UTC)
