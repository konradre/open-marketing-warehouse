"""Edge cases of the runner and the server payload: empty and odd results, warehouse errors, bad requests."""

from __future__ import annotations

import json
import math
from datetime import date, datetime
from decimal import Decimal
from typing import Any

import pytest
from clickhouse_connect.driver.exceptions import DatabaseError, OperationalError

from omw.metrics import Catalog, MetricRequest, Mood
from omw.metrics.runner import answer_request
from omw.metrics.server import query_metrics_payload
from tests.unit.metrics.conftest import OLD, TODAY

VERDICT_COLUMNS = ["source", "check", "report", "status", "detail"]


def _executor(
    rows: list[list[Any]], verdicts: list[list[Any]] | None = None, verdict_error: Exception | None = None
) -> Any:
    def execute(sql: str) -> tuple[list[str], list[list[Any]]]:
        if "ops.check_verdicts" in sql:
            if verdict_error is not None:
                raise verdict_error
            return VERDICT_COLUMNS, verdicts or []
        return ["date", "sessions"], rows

    return execute


def _sessions(limit: int = 1000) -> MetricRequest:
    return MetricRequest(metrics=["sessions"], dimensions=["date"], time_range=OLD, limit=limit)


def test_an_empty_result_with_clean_checks_is_served_empty_not_truncated(catalog: Catalog) -> None:
    answer = answer_request(catalog, _sessions(), _executor([]), TODAY)
    assert answer.mood is Mood.SERVE and answer.rows == [] and not answer.truncated and answer.caveats == []


def test_an_empty_result_from_a_report_whose_row_count_check_failed_is_disclosed(catalog: Catalog) -> None:
    """A silent empty pull is a failure the checks record in ``ops``; the answer must carry it."""
    verdicts = [["ga4", "rowcount", "core", "fail", "0 rows in a window that had 12000"]]
    answer = answer_request(catalog, _sessions(), _executor([], verdicts), TODAY)
    assert answer.mood is Mood.DISCLOSE
    assert answer.caveats == ["ga4.core rowcount check fail: 0 rows in a window that had 12000"]


def test_fewer_rows_than_the_limit_are_not_truncated(catalog: Catalog) -> None:
    answer = answer_request(catalog, _sessions(limit=3), _executor([[date(2026, 1, 1), 1]] * 2), TODAY)
    assert not answer.truncated and answer.mood is Mood.SERVE


def test_a_lost_connection_on_the_numbers_is_a_refusal_not_a_crash(catalog: Catalog) -> None:
    def execute(sql: str) -> tuple[list[str], list[list[Any]]]:
        raise OperationalError("Error HTTPConnectionPool: connection refused")

    answer = answer_request(catalog, _sessions(), execute, TODAY)
    assert answer.mood is Mood.REFUSE and "connection refused" in answer.reason
    assert answer.rows == [] and answer.sql == ""


def test_a_lost_connection_on_the_verdicts_is_disclosed_never_served(catalog: Catalog) -> None:
    error = OperationalError("Code: 201. DB::Exception: Quota for user `agent` has been exceeded\nstack")
    answer = answer_request(
        catalog, _sessions(), _executor([[date(2026, 1, 1), 1]], verdict_error=error), TODAY
    )
    assert answer.mood is Mood.DISCLOSE and answer.rows == [[date(2026, 1, 1), 1]]
    assert answer.caveats == [
        "the post-sync check verdicts could not be read (Quota for user `agent` has been exceeded): whether "
        "these sources are fresh and their checks pass is not known"
    ]


def test_a_check_on_another_report_or_an_expiry_warning_does_not_taint_the_answer(catalog: Catalog) -> None:
    verdicts = [
        ["ga4", "overcount", "channels", "fail", "channels exceed core"],
        ["ga4", "expiry", "token", "warn", "token ends in 5 days"],
    ]
    answer = answer_request(catalog, _sessions(), _executor([[date(2026, 1, 1), 1]], verdicts), TODAY)
    assert answer.mood is Mood.SERVE and answer.caveats == []


def test_an_answer_with_money_dates_and_nulls_serialises_as_strict_json(catalog: Catalog) -> None:
    """ClickHouse returns Decimal money, dates and NaN/NULL ratios (roas with no spend); the MCP payload must
    stay valid JSON (no NaN or Infinity tokens)."""
    rows = [[date(2026, 1, 1), Decimal("1234.50"), None, math.nan, math.inf, datetime(2026, 1, 1, 3, 0)]]

    def execute(sql: str) -> tuple[list[str], list[list[Any]]]:
        if "ops.check_verdicts" in sql:
            return VERDICT_COLUMNS, []
        return ["date", "revenue", "roas", "a", "b", "at"], rows

    payload = query_metrics_payload(
        catalog, execute, ["sessions"], {"start": "2026-01-01", "end": "2026-01-31"}, today=TODAY
    )
    text = json.dumps(payload, allow_nan=False)
    assert json.loads(text)["rows"] == [["2026-01-01", "1234.50", None, None, None, "2026-01-01T03:00:00"]]


@pytest.mark.parametrize(
    ("kwargs", "reason"),
    [
        ({"metrics": []}, "at least 1"),
        ({"time_range": "last_week"}, "invalid request"),
        ({"time_range": "Today"}, "invalid request"),
        ({"time_range": {"start": "2026-01-05", "end": "2026-01-01"}}, "ends before it starts"),
        ({"time_range": {"start": "2026-02-30", "end": "2026-03-01"}}, "invalid request"),
        ({"time_range": {"start": "2026-01-01"}}, "invalid request"),
        ({"limit": 0}, "greater than or equal to 1"),
        ({"limit": 10_001}, "less than or equal to 10000"),
        ({"filters": {"property_id": None}}, "invalid request"),
        ({"filters": {"property_id": {"nested": "x"}}}, "invalid request"),
        ({"compare": "quarter"}, "invalid request"),
        ({"metrics": ["sessions", "sessions"]}, "duplicate names"),
        ({"dimensions": ["date", "date"]}, "duplicate names"),
    ],
)
def test_a_malformed_request_is_refused_with_a_reason_never_raised(
    catalog: Catalog, kwargs: dict[str, Any], reason: str
) -> None:
    called: list[str] = []

    def execute(sql: str) -> tuple[list[str], list[list[Any]]]:
        called.append(sql)
        return [], []

    request: dict[str, Any] = {
        "metrics": ["sessions"],
        "time_range": {"start": "2026-01-01", "end": "2026-01-31"},
    }
    request.update(kwargs)
    payload = query_metrics_payload(catalog, execute, today=TODAY, **request)
    assert payload["mood"] == "refuse" and reason in payload["reason"], payload["reason"]
    assert called == []  # nothing reached the warehouse


def test_a_warehouse_error_is_cut_to_a_readable_reason(catalog: Catalog) -> None:
    def execute(sql: str) -> tuple[list[str], list[list[Any]]]:
        raise DatabaseError("Code: 159. DB::Exception: Timeout exceeded " + "x" * 2000)

    answer = answer_request(catalog, _sessions(), execute, TODAY)
    assert answer.mood is Mood.REFUSE and len(answer.reason) < 400
    assert answer.reason.startswith("the warehouse refused the query: Code: 159")
