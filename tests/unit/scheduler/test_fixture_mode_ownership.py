"""Fixture mode (``omw schedule run --fixtures``) and the demo's ownership record: a fixture job that fails
part-way leaves data the demo loaded, which the next job resumes; anything else stays refused."""

from __future__ import annotations

from datetime import date
from pathlib import Path
from typing import Any

import pytest

from omw.demo import warehouse
from omw.scheduler import modes
from omw.scheduler.jobs import job_named
from tests.unit.demo.test_edge_warehouse import FakeWarehouse


class Loader:
    """Stands in for one demo loader: a new dlt load of its source, or an error after it landed."""

    def __init__(self, client: FakeWarehouse) -> None:
        self.client, self.fail, self.calls = client, False, 0

    def __call__(self, run: Any) -> dict[str, int]:
        self.calls += 1
        self.client.loads.setdefault("stripe", []).append(f"17000{self.calls:05d}.1")
        self.client.rows["stripe___invoices"] = self.calls
        if self.fail:
            raise RuntimeError("stripe: 503 from the replay")
        return {"stripe___invoices": 1}


@pytest.fixture
def fixture_mode(monkeypatch: pytest.MonkeyPatch) -> tuple[modes.FixtureMode, FakeWarehouse, Loader]:
    client = FakeWarehouse()
    loader = Loader(client)
    mode = object.__new__(modes.FixtureMode)
    mode.directory, mode._expiries = Path("fixtures"), {}
    mode.manifest = type(
        "M", (), {"seed": 1, "today": date(2026, 10, 1), "days": 90, "data": {"accounts": {}}}
    )()  # type: ignore[assignment]
    monkeypatch.setattr(mode, "client", lambda: client)
    monkeypatch.setattr(modes, "Replay", lambda *a: None)
    monkeypatch.setattr(modes, "Run", lambda *a, **k: None)
    monkeypatch.setattr(modes.warehouse, "destination", lambda: None)
    monkeypatch.setitem(modes.LOADERS, "stripe", loader)
    return mode, client, loader


def test_a_fixture_job_that_failed_part_way_is_resumed_by_the_next(
    fixture_mode: tuple[modes.FixtureMode, FakeWarehouse, Loader],
) -> None:
    mode, client, loader = fixture_mode
    job = job_named("stripe")
    mode.sync(job)
    loader.fail = True
    with pytest.raises(RuntimeError, match="503"):
        mode.sync(job)
    assert not warehouse.owned(client)  # a failed job never claims a complete load
    loader.fail = False
    assert mode.sync(job) == {"stripe___invoices": 1}
    assert warehouse.owned(client)


def test_fixture_mode_still_refuses_data_the_demo_did_not_load(
    fixture_mode: tuple[modes.FixtureMode, FakeWarehouse, Loader],
) -> None:
    mode, client, loader = fixture_mode
    client.loads["stripe"] = ["1690000000.1"]  # a real sync
    client.rows["stripe___invoices"] = 7
    with pytest.raises(warehouse.DemoRefusedError):
        mode.sync(job_named("stripe"))
    assert loader.calls == 0
