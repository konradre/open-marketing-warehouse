"""``omw eval rescore <run> [--out]`` (omw/eval/cli.py) and ``read_runs`` (omw/eval/report.py), round 3: the
file a re-score reads and writes. The default overwrites the input, so every failure must leave the input as
it was, several runs in one file stay several runs, and re-scoring a re-scored file changes no byte."""

from __future__ import annotations

import contextlib
import errno
import json
import logging
from pathlib import Path
from typing import Any

import pytest

from omw import cli
from omw.eval import cli as eval_cli
from omw.eval import report as reporting
from omw.eval.planner import AgentAnswer
from omw.eval.questions.base import Question
from omw.eval.runner import rescore
from omw.eval.truth import expected
from omw.eval.world import World


@pytest.fixture(autouse=True)
def _shared_world(monkeypatch: pytest.MonkeyPatch, world: World) -> None:
    """The session's world stands in for a fresh build: the same seed, built once."""
    monkeypatch.setattr(eval_cli, "build_world", lambda *args: world)


def _scalar(questions: list[Question], world: World) -> tuple[Question, float]:
    for question in questions:
        if question.is_trap or question.shape != "scalar":
            continue
        want = expected(question, world)
        if want is not None and want.value:
            return question, want.value
    raise AssertionError("no answerable scalar question")


def _row(qid: str, answer: dict[str, Any], arm: str = "sql", rep: int = 0, **more: Any) -> dict[str, Any]:
    return {"id": qid, "arm": arm, "rep": rep, "answer": answer, "calls": []} | more


def _run(
    planner: str, rows: list[dict[str, Any]], started: str = "2026-11-01T00:00:00+00:00"
) -> dict[str, Any]:
    return {"planner": planner, "model": "m", "started": started, "rows": rows}


def _sample(questions: list[Question], world: World, planner: str = "model:a") -> dict[str, Any]:
    question, value = _scalar(questions, world)
    return _run(
        planner,
        [
            _row(question.id, AgentAnswer("answer", value=value).to_dict(), outcome="wrong_number"),
            _row(question.id, {"kind": "refuse", "reason": "no"}, arm="metrics", outcome="correct"),
        ],
    )


def _rescore(*argv: str) -> int:
    return cli.main(["eval", "rescore", *argv])


# ---- read_runs ---------------------------------------------------------------------------------------------


def test_read_runs_reads_one_run_or_a_list_of_runs(tmp_path: Path) -> None:
    one, many, empty = tmp_path / "one.json", tmp_path / "many.json", tmp_path / "empty.json"
    reporting.write_json(one, {"planner": "p", "rows": []})
    reporting.write_runs(many, [_run(f"p{i}", []) for i in range(3)])
    empty.write_text("[]\n")
    assert reporting.read_runs(one) == [{"planner": "p", "rows": []}]
    assert [run["planner"] for run in reporting.read_runs(many)] == ["p0", "p1", "p2"]
    assert reporting.read_runs(empty) == []


def test_read_runs_gives_back_what_write_runs_wrote(tmp_path: Path) -> None:
    runs = [
        _run("a", [_row("q1", {"kind": "answer", "value": 0.1, "rows": [["é", None]]}, detail="x | y")]),
        _run("b", []),
        _run("a", [_row("q1", {"kind": "refuse"}, rep=2)], started="2026-11-02"),
    ]
    path = tmp_path / "runs.json"
    reporting.write_runs(path, runs)
    assert reporting.read_runs(path) == runs


@pytest.mark.parametrize("text", ["", "[", '{"planner": "p", "rows": [}'], ids=["empty", "open", "broken"])
def test_read_runs_refuses_a_file_that_is_not_json(tmp_path: Path, text: str) -> None:
    path = tmp_path / "bad.json"
    path.write_text(text)
    with pytest.raises(json.JSONDecodeError):
        reporting.read_runs(path)


# ---- where the re-scored run goes -------------------------------------------------------------------------


def test_the_default_overwrites_the_input_with_the_rescored_run(
    tmp_path: Path, questions: list[Question], world: World
) -> None:
    path = tmp_path / "model-a.json"
    reporting.write_runs(path, [_sample(questions, world)])
    assert _rescore(str(path)) == 0
    (run,) = json.loads(path.read_text())
    assert [row["outcome"] for row in run["rows"]] == ["correct", "over_refusal"]
    assert (run["planner"], run["model"], run["started"]) == ("model:a", "m", "2026-11-01T00:00:00+00:00")
    assert set(run["summary"]) == {"sql", "metrics"}


def test_out_elsewhere_leaves_the_input_byte_for_byte(
    tmp_path: Path, questions: list[Question], world: World
) -> None:
    path, out = tmp_path / "in.json", tmp_path / "new" / "dir" / "out.json"
    reporting.write_runs(path, [_sample(questions, world)])
    before = path.read_bytes()
    assert _rescore(str(path), "--out", str(out)) == 0
    assert path.read_bytes() == before
    (run,) = json.loads(out.read_text())
    assert [row["outcome"] for row in run["rows"]] == ["correct", "over_refusal"]


def test_out_naming_the_input_is_the_same_as_the_default(
    tmp_path: Path, questions: list[Question], world: World
) -> None:
    first, second = tmp_path / "a.json", tmp_path / "b.json"
    for path in (first, second):
        reporting.write_runs(path, [_sample(questions, world)])
    assert _rescore(str(first)) == 0
    assert _rescore(str(second), "--out", str(tmp_path / "." / "b.json")) == 0
    assert first.read_bytes() == second.read_bytes()


# ---- what the file holds ----------------------------------------------------------------------------------


def test_three_runs_in_one_file_stay_three_runs_in_their_order(
    tmp_path: Path, questions: list[Question], world: World
) -> None:
    """``--reps``-style repeated recordings kept in one file: each is re-scored on its own."""
    runs = [_sample(questions, world, planner="model:a") | {"started": f"2026-11-0{i}"} for i in (3, 1, 2)]
    runs[1]["rows"] = runs[1]["rows"][:1]
    path = tmp_path / "three.json"
    reporting.write_runs(path, runs)
    assert _rescore(str(path)) == 0
    out = json.loads(path.read_text())
    assert [run["started"] for run in out] == ["2026-11-03", "2026-11-01", "2026-11-02"]
    assert [len(run["rows"]) for run in out] == [2, 1, 2]
    assert [run["summary"]["sql"]["correct_answers"] for run in out] == [1, 1, 1]


def test_a_single_run_file_is_written_back_as_a_list_of_one(
    tmp_path: Path, questions: list[Question], world: World
) -> None:
    path = tmp_path / "single.json"
    reporting.write_json(path, _sample(questions, world))
    assert _rescore(str(path)) == 0
    out = json.loads(path.read_text())
    assert isinstance(out, list) and len(out) == 1 and out[0]["planner"] == "model:a"


def test_a_file_with_no_runs_is_rewritten_as_valid_json_with_no_runs(tmp_path: Path) -> None:
    path = tmp_path / "none.json"
    path.write_text("[]\n")
    assert _rescore(str(path)) == 0
    assert json.loads(path.read_text()) == []


def test_an_empty_run_stays_an_empty_run(tmp_path: Path) -> None:
    path = tmp_path / "empty-run.json"
    reporting.write_runs(path, [_run("model:a", [])])
    assert _rescore(str(path)) == 0
    (run,) = json.loads(path.read_text())
    assert run["rows"] == [] and run["summary"] == {} and run["planner"] == "model:a"


def test_gone_questions_are_warned_about_once_per_run_and_left_out(
    tmp_path: Path, questions: list[Question], world: World, caplog: pytest.LogCaptureFixture
) -> None:
    sample = _sample(questions, world)
    gone = [
        _row(qid, {"kind": "refuse"}, arm=arm) for qid in ("old_b", "old_a") for arm in ("sql", "metrics")
    ]
    runs = [sample | {"rows": sample["rows"] + gone}, _sample(questions, world, planner="model:b")]
    path = tmp_path / "gone.json"
    reporting.write_runs(path, runs)
    with caplog.at_level(logging.WARNING, logger="omw.eval"):
        assert _rescore(str(path)) == 0
    warnings = [r.getMessage() for r in caplog.records if r.levelno == logging.WARNING]
    assert warnings == ["model:a: 2 recorded questions no longer exist: old_a, old_b"]
    out = json.loads(path.read_text())
    assert [len(run["rows"]) for run in out] == [2, 2]


# ---- a failure never destroys the input --------------------------------------------------------------------


def test_a_malformed_later_run_fails_before_anything_is_written(
    tmp_path: Path, questions: list[Question], world: World
) -> None:
    path = tmp_path / "half.json"
    broken = _run("model:b", [{"id": questions[0].id, "arm": "sql", "answer": {"kind": "refuse"}}])  # no rep
    reporting.write_runs(path, [_sample(questions, world), broken])
    before = path.read_bytes()
    with pytest.raises(KeyError):
        _rescore(str(path))
    assert path.read_bytes() == before


@pytest.mark.parametrize("where", ["directory", "under-a-file"])
def test_an_unwritable_out_path_leaves_the_input_alone(
    tmp_path: Path, questions: list[Question], world: World, where: str
) -> None:
    path = tmp_path / "in.json"
    reporting.write_runs(path, [_sample(questions, world)])
    before = path.read_bytes()
    if where == "directory":
        out = tmp_path / "a-dir"
        out.mkdir()
    else:
        out = path / "out.json"  # the input is a file, so nothing can be written beneath it
    with pytest.raises(OSError):
        _rescore(str(path), "--out", str(out))
    assert path.read_bytes() == before


def test_a_read_only_input_rescored_in_place_is_left_alone(
    tmp_path: Path, questions: list[Question], world: World
) -> None:
    path = tmp_path / "locked.json"
    reporting.write_runs(path, [_sample(questions, world)])
    before = path.read_bytes()
    path.chmod(0o444)
    try:
        if path.stat().st_mode & 0o200 or _writable_anyway(path):
            pytest.skip("running with rights that ignore file modes")
        with pytest.raises(PermissionError):
            _rescore(str(path))
        assert path.read_bytes() == before
    finally:
        path.chmod(0o644)


def _writable_anyway(path: Path) -> bool:
    import os

    return os.access(path, os.W_OK)


def test_a_write_that_fails_part_way_never_leaves_the_input_truncated(
    tmp_path: Path, questions: list[Question], world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The default target is the input itself. A disk that fills mid-write must leave the original (or a
    complete new file), never half of one: the recorded model answers cost money to make again."""
    path = tmp_path / "model-a.json"
    reporting.write_runs(path, [_sample(questions, world)])
    before = json.loads(path.read_text())

    def disk_full(self: Path, data: str, *args: Any, **kwargs: Any) -> int:
        with open(self, "w", encoding="utf-8") as handle:  # what write_text does: truncate, then write
            handle.write(data[: len(data) // 3])
        raise OSError(errno.ENOSPC, "No space left on device")

    monkeypatch.setattr(Path, "write_text", disk_full)
    with contextlib.suppress(OSError):
        _rescore(str(path))
    monkeypatch.undo()
    after = json.loads(path.read_text())  # a truncated file does not even parse
    assert len(after) == len(before) and after[0]["planner"] == before[0]["planner"]
    assert sorted(p.name for p in tmp_path.iterdir()) == ["model-a.json"]  # no half-written spare left


def test_the_new_file_is_flushed_to_disk_before_it_replaces_the_input(
    tmp_path: Path, questions: list[Question], world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A rename is atomic, the data behind it is not: without an fsync a crash right after the rename can
    leave the target empty, and the target may be the only copy of a paid run."""
    path = tmp_path / "model-a.json"
    reporting.write_runs(path, [_sample(questions, world)])
    steps: list[str] = []
    real_fsync, real_replace = reporting.os.fsync, reporting.os.replace

    def fsync(fd: int) -> None:
        steps.append("fsync")
        real_fsync(fd)

    def replace(src: Any, dst: Any) -> None:
        steps.append("replace")
        assert Path(src).stat().st_size > 0  # the whole text is in the spare file by now
        real_replace(src, dst)

    monkeypatch.setattr(reporting.os, "fsync", fsync)
    monkeypatch.setattr(reporting.os, "replace", replace)
    assert _rescore(str(path)) == 0
    assert steps == ["fsync", "replace"]


def test_an_in_place_rewrite_keeps_the_file_mode_and_leaves_no_spare(
    tmp_path: Path, questions: list[Question], world: World
) -> None:
    path = tmp_path / "model-a.json"
    reporting.write_runs(path, [_sample(questions, world)])
    path.chmod(0o640)
    assert _rescore(str(path)) == 0
    assert path.stat().st_mode & 0o777 == 0o640
    assert sorted(p.name for p in tmp_path.iterdir()) == ["model-a.json"]


def test_an_in_place_rewrite_through_a_symlink_rewrites_the_file_it_points_at(
    tmp_path: Path, questions: list[Question], world: World
) -> None:
    real, link = tmp_path / "real.json", tmp_path / "link.json"
    reporting.write_runs(real, [_sample(questions, world)])
    link.symlink_to(real)
    assert _rescore(str(link)) == 0
    assert link.is_symlink()
    (run,) = json.loads(real.read_text())
    assert [row["outcome"] for row in run["rows"]] == ["correct", "over_refusal"]


# ---- idempotence ------------------------------------------------------------------------------------------


def test_rescoring_a_rescored_file_changes_no_byte(
    tmp_path: Path, questions: list[Question], world: World
) -> None:
    question, value = _scalar(questions, world)
    rows = [
        _row(question.id, AgentAnswer("answer", value=value / 3 * 3 + 1e-14, caveats=["c"]).to_dict()),
        _row(question.id, {"kind": "error", "reason": "boom (version 26.1.1 (official build))"}, rep=1),
        _row("gone", {"kind": "refuse"}),
    ]
    path = tmp_path / "idem.json"
    reporting.write_runs(path, [_run("model:a", rows), _run("model:b", [])])
    assert _rescore(str(path)) == 0
    once = path.read_bytes()
    assert _rescore(str(path)) == 0
    assert path.read_bytes() == once


def test_the_published_scripted_results_rescore_to_themselves(tmp_path: Path) -> None:
    """``eval/results/scripted.json`` was scored by today's code against today's truth (CI checks it), so a
    re-score of it must reproduce the file exactly."""
    out = tmp_path / "scripted.json"
    assert _rescore(str(reporting.SCRIPTED_FILE), "--out", str(out)) == 0
    assert out.read_bytes() == reporting.SCRIPTED_FILE.read_bytes()


def test_rescoring_a_full_recording_keeps_its_tool_results(
    tmp_path: Path, questions: list[Question], world: World
) -> None:
    question, value = _scalar(questions, world)
    call = {"name": "run_query", "arguments": {"sql": "SELECT 1"}, "result": {"rows": [[1]]}, "error": ""}
    path = tmp_path / "model-full.json"
    reporting.write_runs(
        path, [_run("model:a", [_row(question.id, {"kind": "answer", "value": value}, calls=[call])])]
    )
    assert _rescore(str(path)) == 0
    (run,) = json.loads(path.read_text())
    assert run["rows"][0]["calls"] == [call]


def test_a_full_recording_with_no_tool_calls_stays_full_and_rescores_to_itself(
    tmp_path: Path, questions: list[Question], world: World
) -> None:
    """A `run --full` recording whose answers made no calls is told apart by the ground truth it keeps."""
    path = tmp_path / "model-full.json"
    reporting.write_runs(path, [rescore(_sample(questions, world), questions, world)[0].to_dict()])
    assert _rescore(str(path)) == 0
    once = path.read_bytes()
    (run,) = json.loads(once)
    assert all("expected" in row for row in run["rows"])
    assert _rescore(str(path)) == 0
    assert path.read_bytes() == once


def test_a_slim_recording_stays_slim(tmp_path: Path, questions: list[Question], world: World) -> None:
    question, value = _scalar(questions, world)
    call = {"name": "run_query", "arguments": {"sql": "SELECT 1"}, "error": ""}
    path = tmp_path / "model-slim.json"
    reporting.write_runs(
        path, [_run("model:a", [_row(question.id, {"kind": "answer", "value": value}, calls=[call])])]
    )
    assert _rescore(str(path)) == 0
    (run,) = json.loads(path.read_text())
    assert "expected" not in run["rows"][0] and run["rows"][0]["calls"] == [call]


# ---- the parser --------------------------------------------------------------------------------------------


def test_rescore_without_a_run_file_is_a_usage_error() -> None:
    with pytest.raises(SystemExit) as raised:
        _rescore()
    assert raised.value.code == 2


def test_a_missing_run_file_is_an_error_and_creates_nothing(tmp_path: Path) -> None:
    missing = tmp_path / "nope.json"
    with pytest.raises(FileNotFoundError):
        _rescore(str(missing), "--out", str(tmp_path / "out.json"))
    assert not missing.exists() and not (tmp_path / "out.json").exists()
