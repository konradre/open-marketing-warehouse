"""Edge cases of ``omw backup``: exit codes of a failed drill, create-then-prune, an empty list, a restore
that forgets the local dlt state, and that the state it forgets is every pipeline's."""

from __future__ import annotations

import importlib
import logging
import pkgutil
from pathlib import Path
from typing import Any

import pytest

import omw.pipelines
from omw import cli
from omw.backup import cli as backup_cli
from omw.scheduler.jobs import SOURCES
from tests.unit.backup.test_edge_backup_core import LIVE, MANIFEST, NAME, Stack
from tests.unit.checks.conftest import FakeWarehouse


@pytest.fixture
def stack(monkeypatch: pytest.MonkeyPatch) -> Stack:
    found = Stack(LIVE, manifest=MANIFEST)
    monkeypatch.setattr(backup_cli, "pipeline_client", lambda: found)
    monkeypatch.delenv("OMW_BACKUP_DIR", raising=False)
    return found


def test_a_drill_that_matches_exits_0_and_one_that_does_not_exits_1(
    stack: Stack, capsys: Any, caplog: pytest.LogCaptureFixture
) -> None:
    assert cli.main(["backup", "verify", NAME]) == 0
    assert (
        f"{NAME}: restored into scratch databases, 5 tables and views, 85 rows match"
        in capsys.readouterr().out
    )
    stack.scratch[("raw", "ga4___core")] = ("MergeTree", 59)
    with caplog.at_level(logging.ERROR, logger="omw.backup"):
        assert cli.main(["backup", "verify", NAME]) == 1
    assert "raw.ga4___core: 59 rows restored, the manifest says 60" in caplog.text


def test_verify_of_a_bad_name_exits_1_without_a_traceback(stack: Stack) -> None:
    assert cli.main(["backup", "verify", "nope"]) == 1
    assert not any(sql.startswith("RESTORE") for sql in stack.events)


def test_create_with_keep_prunes_the_directory_it_is_given(stack: Stack, tmp_path: Path, capsys: Any) -> None:
    for day in (1, 2, 3):
        (tmp_path / f"omw-202611{day:02d}T060000Z.zip").write_bytes(b"x")
    assert cli.main(["backup", "create", "--name", "manual.zip", "--keep", "1", "--dir", str(tmp_path)]) == 0
    out = capsys.readouterr().out
    assert "manual.zip: 5 tables and views, 85 rows" in out
    assert "removed omw-20261101T060000Z.zip, omw-20261102T060000Z.zip" in out
    assert sorted(p.name for p in tmp_path.iterdir()) == ["omw-20261103T060000Z.zip"]


def test_create_with_keep_0_refuses_the_prune_and_deletes_nothing(stack: Stack, tmp_path: Path) -> None:
    (tmp_path / "omw-20261101T060000Z.zip").write_bytes(b"x")
    assert cli.main(["backup", "create", "--name", "manual.zip", "--keep", "0", "--dir", str(tmp_path)]) == 1
    assert (tmp_path / "omw-20261101T060000Z.zip").is_file()


def test_list_with_no_backup_says_so(monkeypatch: pytest.MonkeyPatch, capsys: Any) -> None:
    empty = FakeWarehouse()
    empty.when("FROM ops.backup_manifest", [])
    empty.when("FROM ops.backup_log GROUP BY backup", [])
    monkeypatch.setattr(backup_cli, "pipeline_client", lambda: empty)
    monkeypatch.delenv("OMW_BACKUP_DIR", raising=False)
    assert cli.main(["backup", "list"]) == 0
    assert "(no backup yet: `omw backup create`)" in capsys.readouterr().out


def test_a_restore_forgets_the_local_state_after_replacing_the_data(
    stack: Stack, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: Any
) -> None:
    for name in ("ga4", "stripe"):
        (tmp_path / name / "state").mkdir(parents=True)
    monkeypatch.setattr(backup_cli, "get_dlt_pipelines_dir", lambda: str(tmp_path))
    assert cli.main(["backup", "restore", NAME, "--force"]) == 0
    out = capsys.readouterr().out
    assert f"{NAME}: restored 5 tables and views, 85 rows" in out
    assert "forgot the local dlt state of" in out and "ga4" in out and "stripe" in out
    assert list(tmp_path.iterdir()) == []


def test_a_refused_restore_keeps_the_local_state(
    stack: Stack, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    (tmp_path / "ga4" / "state").mkdir(parents=True)
    monkeypatch.setattr(backup_cli, "get_dlt_pipelines_dir", lambda: str(tmp_path))
    assert cli.main(["backup", "restore", NAME]) == 1  # holds data, no --force
    assert (tmp_path / "ga4" / "state").is_dir()


def test_the_state_a_restore_forgets_is_every_pipelines(tmp_path: Path) -> None:
    """``forget_local_state`` walks ``SOURCES``; a pipeline missing from it would resume after rows the
    restored warehouse no longer holds."""
    names = set()
    for module in pkgutil.iter_modules(omw.pipelines.__path__):
        loaded = importlib.import_module(f"omw.pipelines.{module.name}")
        if hasattr(loaded, "PIPELINE_NAME"):
            names.add(loaded.PIPELINE_NAME)
    assert len(names) == 7 and names <= set(SOURCES)
    for name in names:
        (tmp_path / name).mkdir()
    assert sorted(backup_cli.forget_local_state(tmp_path)) == sorted(names)
    assert backup_cli.forget_local_state(tmp_path) == []  # nothing left: a second run is a no-op
