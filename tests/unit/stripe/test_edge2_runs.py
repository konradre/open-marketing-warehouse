"""Stripe runs, round 2: a second identical run, hourly and daily runs sharing one pipeline, a run that fails
in another resource or at load, and resuming after each."""

from __future__ import annotations

from collections.abc import Iterator
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any

import dlt
import pytest
from dlt.pipeline.exceptions import PipelineStepFailed

from omw.pipelines.stripe import run_daily
from omw.sources.stripe.events import EVENT_TYPES
from tests.unit.stripe.conftest import FakeStripeClient

TODAY = date(2026, 10, 5)
SINCE = int(datetime(2026, 10, 4, tzinfo=UTC).timestamp())
TABLES = ("customers", "subscriptions", "invoices", "balance_transactions")


def _pipeline(tmp_path: Path, **dummy: Any) -> dlt.Pipeline:
    return dlt.pipeline(
        pipeline_name="stripe_edge2_runs",
        destination=dlt.destinations.dummy(**(dummy or {"completed_prob": 1.0})),
        dataset_name="stripe",
        pipelines_dir=str(tmp_path),
    )


def _event(kind: str, created: int, obj: dict[str, Any]) -> dict[str, Any]:
    return {"id": f"evt_{kind}_{created}", "type": kind, "created": created, "data": {"object": obj}}


EVENTS = {
    "customer.*": [_event("customer.updated", SINCE + 60, {"id": "cus_T30", "object": "customer"})],
    "customer.subscription.*": [
        _event("customer.subscription.updated", SINCE + 120, {"id": "sub_T30", "object": "subscription"})
    ],
    "invoice.*": [
        _event("invoice.paid", SINCE + 180, {"id": "in_T30", "object": "invoice", "status": "paid"})
    ],
}


class Client(FakeStripeClient):
    """The recorded listings, ``EVENTS`` for the hourly run, and a switchable failure per resource."""

    def __init__(self) -> None:
        super().__init__()
        self.failing: set[str] = set()

    def list(self, resource: str, params: dict[str, Any] | None = None) -> Iterator[dict[str, Any]]:
        if resource in self.failing:
            self.calls.append((resource, dict(params or {})))
            raise ConnectionError(f"synthetic: {resource} unavailable")
        if resource == "events":
            self.calls.append((resource, dict(params or {})))
            yield from EVENTS[(params or {})["type"]]
            return
        yield from super().list(resource, params)


def _invoice_calls(client: FakeStripeClient) -> list[dict[str, Any]]:
    return [p for r, p in client.calls if r == "invoices"]


def test_a_second_identical_hourly_run_merges_the_same_rows_and_appends_no_transaction(
    tmp_path: Path,
) -> None:
    client = Client()
    pipeline = _pipeline(tmp_path)
    first = run_daily(pipeline, today=TODAY, client=client, marts_sql=None, mode="today")
    second = run_daily(pipeline, today=TODAY, client=client, marts_sql=None, mode="today")
    for table in ("customers", "subscriptions", "invoices"):
        assert first[table] == second[table] == 1  # the same object, merged again on its id
    assert first["balance_transactions"] == 3 and second.get("balance_transactions", 0) == 0
    assert first["sync_windows"] == second["sync_windows"] == 1  # every run logs its window


def test_hourly_and_daily_runs_share_one_balance_transaction_cursor(tmp_path: Path) -> None:
    """The 04:30 daily and the *:35 hourly jobs load into one pipeline: an immutable transaction one of them
    appended is never appended again by the other, in either order."""
    client = Client()
    pipeline = _pipeline(tmp_path)
    loaded = [
        run_daily(pipeline, today=TODAY, client=client, marts_sql=None, mode="today"),
        run_daily(pipeline, today=TODAY, client=client, marts_sql=None),
        run_daily(pipeline, today=TODAY, client=client, marts_sql=None, mode="today"),
        run_daily(pipeline, today=TODAY, client=client, marts_sql=None),
    ]
    assert [counts.get("balance_transactions", 0) for counts in loaded] == [3, 0, 0, 0]
    client.overrides["balance_transactions"] = "balance_transactions_later"
    later = run_daily(pipeline, today=TODAY, client=client, marts_sql=None, mode="today")
    again = run_daily(pipeline, today=TODAY, client=client, marts_sql=None)
    assert later.get("balance_transactions", 0) > 0 and again.get("balance_transactions", 0) == 0


def test_the_history_flag_survives_hourly_runs_after_the_first_daily_run(tmp_path: Path) -> None:
    client = Client()
    pipeline = _pipeline(tmp_path)
    run_daily(pipeline, today=TODAY, client=client, marts_sql=None)
    run_daily(pipeline, today=TODAY, client=client, marts_sql=None, mode="today")
    run_daily(pipeline, today=TODAY, client=client, marts_sql=None)
    assert [("created[gte]" in p) for p in _invoice_calls(client)] == [False, True]


def test_a_first_run_failing_in_another_resource_does_not_mark_the_invoice_history_loaded(
    tmp_path: Path,
) -> None:
    """The invoices listed in full are lost with the failed extract, so the flag set beside them must be lost
    too: the next run lists every invoice again, and the balance transactions start from the beginning."""
    client = Client()
    client.failing.add("balance_transactions")
    pipeline = _pipeline(tmp_path)
    with pytest.raises(PipelineStepFailed):
        run_daily(pipeline, today=TODAY, client=client, marts_sql=None)
    assert not pipeline.has_pending_data
    client.failing.clear()
    counts = run_daily(pipeline, today=TODAY, client=client, marts_sql=None)
    assert "created[gte]" not in _invoice_calls(client)[-1] and counts["invoices"] == 4
    assert counts["balance_transactions"] == 3


def test_an_hourly_run_failing_on_the_events_leaves_nothing_and_the_next_one_merges_everything(
    tmp_path: Path,
) -> None:
    client = Client()
    client.failing.add("events")
    pipeline = _pipeline(tmp_path)
    with pytest.raises(PipelineStepFailed):
        run_daily(pipeline, today=TODAY, client=client, marts_sql=None, mode="today")
    assert not pipeline.has_pending_data
    client.failing.clear()
    counts = run_daily(pipeline, today=TODAY, client=client, marts_sql=None, mode="today")
    assert all(counts[table] == 1 for table in ("customers", "subscriptions", "invoices"))
    assert [p["type"] for r, p in client.calls if r == "events"][-len(EVENT_TYPES) :] == list(EVENT_TYPES)


def test_a_package_that_failed_to_load_is_loaded_before_the_next_run_and_not_extracted_twice(
    tmp_path: Path,
) -> None:
    """Extract and normalize succeed, the load keeps failing: the package stays pending with the history flag
    and the cursor it was extracted with. The next run loads it first, then lists only the window and
    appends no transaction a second time."""
    client = Client()
    failing = _pipeline(tmp_path, completed_prob=0.0, retry_prob=1.0, timeout=1.0)
    with pytest.raises(PipelineStepFailed):
        run_daily(failing, today=TODAY, client=client, marts_sql=None)
    pending = failing.list_normalized_load_packages()
    assert len(pending) == 1
    pipeline = _pipeline(tmp_path)
    assert pipeline.has_pending_data
    counts = run_daily(pipeline, today=TODAY, client=client, marts_sql=None)
    assert pipeline.list_normalized_load_packages() == []
    assert pending[0] in pipeline.list_completed_load_packages()
    assert "created[gte]" in _invoice_calls(client)[-1]
    assert counts.get("balance_transactions", 0) == 0
