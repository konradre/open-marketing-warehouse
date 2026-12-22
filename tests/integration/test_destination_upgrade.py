"""An existing pipeline working folder, written by dlt's stock ClickHouse destination, keeps working after
the upgrade to ``omw.pipelines.destination`` (the insert-first merge, open item O1).

The upgrade changes the destination type a pipeline records in its working folder. A deployed scheduler
keeps that folder between runs, so the first run after ``git pull`` opens a folder written under the old
type. It must keep its cursors and must not load anything twice.
"""

from __future__ import annotations

from pathlib import Path
from typing import Any

import dlt
import pytest
import responses
from clickhouse_connect.driver.client import Client

from omw.pipelines.destination import InsertFirstClickHouseClient, clickhouse
from omw.pipelines.twenty import run_daily
from omw.sources.twenty.source import default_session
from tests.integration.conftest import setting
from tests.unit.twenty.conftest import BASE_URL, register_api

pytestmark = pytest.mark.integration

DATASET = "twenty_up"
NAME = "twenty_upgrade_it"


def _credentials() -> dict[str, Any]:
    return {
        "host": setting("OMW_CLICKHOUSE_HOST"),
        "port": int(setting("OMW_CLICKHOUSE_NATIVE_PORT")),
        "http_port": int(setting("OMW_CLICKHOUSE_HTTP_PORT")),
        "username": "pipeline",
        "password": setting("OMW_PIPELINE_PASSWORD"),
        "database": "raw",
        "secure": 0,
    }


def _drop(admin_client: Client) -> None:
    tables = admin_client.query(
        "SELECT name FROM system.tables WHERE database = 'raw' AND name LIKE {p:String}",
        parameters={"p": f"{DATASET}%"},
    ).result_rows
    for (name,) in tables:
        admin_client.command(f"DROP TABLE IF EXISTS raw.`{name}`")


def _run(pipeline: dlt.Pipeline) -> dict[str, int]:
    with responses.RequestsMock(assert_all_requests_are_fired=False) as mock:
        mock.add_passthru("http://127.0.0.1")
        mock.add_passthru("http://localhost")
        register_api(mock, "opportunities", None, "timeline_activities")
        return run_daily(
            pipeline, marts_sql=None, base_url=BASE_URL, api_key="k", session=default_session(2, 0.0)
        )


RUN_LOG = f"{DATASET}___sync_windows"
"""One row per run by design (an append log), so it grows where every merged table stays as it was."""


def _stored(admin_client: Client) -> dict[str, int]:
    """table -> rows for every data table of the dataset, dlt's own bookkeeping tables left out."""
    tables = admin_client.query(
        "SELECT name FROM system.tables WHERE database = 'raw' AND name LIKE {p:String} "
        "AND name NOT LIKE '%\\_dlt\\_%' ORDER BY name",
        parameters={"p": f"{DATASET}\\_\\_\\_%"},
    ).result_rows
    return {name: int(admin_client.command(f"SELECT count() FROM raw.`{name}`")) for (name,) in tables}


def test_a_working_folder_from_the_stock_destination_runs_on_the_insert_first_one(
    admin_client: Client, tmp_path: Path
) -> None:
    _drop(admin_client)
    folder = str(tmp_path / "dlt")
    try:
        before = dlt.pipeline(
            pipeline_name=NAME,
            destination=dlt.destinations.clickhouse(credentials=_credentials()),
            dataset_name=DATASET,
            pipelines_dir=folder,
        )
        _run(before)
        stored = _stored(admin_client)
        cursors = before.state["sources"]
        assert len(stored) > 1 and all(rows > 0 for rows in stored.values())
        assert "omw.pipelines" not in str(before.state.get("destination_type"))

        after = dlt.pipeline(
            pipeline_name=NAME,
            destination=clickhouse(credentials=_credentials()),
            dataset_name=DATASET,
            pipelines_dir=folder,
        )
        assert after.state["sources"] == cursors  # the folder's cursors survive the new destination type
        assert not after.first_run  # and it is the same pipeline, not a fresh one
        _run(after)

        assert isinstance(after.destination_client(), InsertFirstClickHouseClient)
        again = _stored(admin_client)
        assert again.pop(RUN_LOG) == stored.pop(RUN_LOG) + 1  # the second run is logged
        assert again == stored  # the same records again: merged, nothing stored twice
        assert after.state["sources"] == cursors
    finally:
        _drop(admin_client)
