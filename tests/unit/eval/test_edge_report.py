"""Edge cases of the report: tables recomputed from rows with errors and empty arms, a recorded run that is
small and stable, and a README rewrite that is idempotent and never half-written."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest

from omw.eval import report
from omw.eval.planner import AgentAnswer, ScriptedPlanner
from omw.eval.questions.base import Question
from omw.eval.runner import Row, Run, run_eval
from omw.eval.scoring import Score
from omw.eval.tools import ToolCall, ToolError
from omw.eval.world import World
from tests.unit.eval.conftest import FakeToolbox


def row(question_id: str, arm: str, outcome: str, **more: Any) -> dict[str, Any]:
    base = {"id": question_id, "arm": arm, "category": "spend", "tags": [], "expect": "answer"}
    return base | {"outcome": outcome, "detail": "", "disclosed": None} | more


def test_errors_are_shown_apart_and_left_out_of_every_percentage() -> None:
    run = {
        "planner": "literal",
        "rows": [
            row("a", "sql", "correct"),
            row("b", "sql", "error", detail="QUOTA_EXCEEDED"),
            row("t", "sql", "error", expect="refuse", category="trap"),
        ],
    }
    line = report.headline([run]).splitlines()[2]
    assert "100.0% (1/1;" in line  # accuracy over the one scored answerable question
    assert "| n/a |" in line  # the only trap errored, so no trap rate at all
    assert "0.0% (0/1;" in line  # wrong numbers over the scored question only
    assert line.endswith("| 0/1 | - | 2 |")


def test_an_arm_where_everything_errored_reads_n_a_not_zero_percent() -> None:
    run = {"planner": "refuser", "rows": [row("a", "metrics", "error"), row("b", "metrics", "error")]}
    line = report.headline([run]).splitlines()[2]
    assert line.count("n/a") == 3 and "0.0%" not in line and line.endswith("| - | - | 2 |")


def test_percentages_show_one_decimal_and_the_interval_in_whole_percent() -> None:
    assert report._pct(2, 3) == "66.7% (2/3; 95% CI 21-94%)"
    assert report._pct(0, 134) == "0.0% (0/134; 95% CI 0-3%)"
    assert report._pct(106, 106) == "100.0% (106/106; 95% CI 97-100%)"
    assert report._pct(0, 0) == "n/a" and report._short(0, 0) == "-"


def test_a_recorded_model_run_is_named_by_its_date() -> None:
    run = {"planner": "model", "started": "2026-11-03T08:00:00+00:00", "rows": [row("a", "sql", "correct")]}
    assert "| `model` (recorded 2026-11-03) |" in report.headline([run])


def test_the_headline_agrees_with_the_runs_own_summary(world: World) -> None:
    """The README recomputes from rows; the run's stored summary must say the same thing."""
    good = Question(id="g", category="spend", text="?", shape="scalar", unit="", truth=lambda w: 2.0, sql="S")
    bad = Question(id="b", category="spend", text="?", shape="scalar", unit="", truth=lambda w: 3.0, sql="S")
    trap = Question(
        id="t",
        category="trap",
        text="?",
        shape="scalar",
        unit="",
        expect="clarify",
        accept=("clarify", "answer"),
        truth=lambda w: 1.0,
        naive_sql="S",
    )
    box = FakeToolbox(
        "sql",
        [
            {"columns": ["v"], "rows": [[2]]},
            {"columns": ["v"], "rows": [[9]]},
            {"columns": ["v"], "rows": [[1]]},
        ],
    )
    run = run_eval(
        ScriptedPlanner({q.id: q for q in (good, bad, trap)}, "literal"), [box], [good, bad, trap], world
    )
    payload = run.to_dict()
    recomputed = report._summary(payload["rows"]).to_dict()
    assert recomputed == payload["summary"]["sql"]
    assert (recomputed["traps"], recomputed["correct_traps"], recomputed["wrong_numbers"]) == (1, 1, 1)


def test_misses_keep_a_detail_of_170_characters_and_cut_a_longer_one() -> None:
    exact = row("a", "metrics", "wrong_number", detail="x" * 170)
    longer = row("b", "metrics", "no_answer", detail="y" * 171)
    table = report.misses({"rows": [exact, longer]}, "metrics")
    assert f"| `a` | wrong number | {'x' * 170} |" in table
    assert f"| `b` | no answer | {'y' * 167}... |" in table


def test_misses_fold_newlines_and_runs_of_space_into_one_line() -> None:
    detail = "got 2,\n\n   want 1\t|\tsee notes"
    table = report.misses({"rows": [row("a", "sql", "wrong_number", detail=detail)]}, "sql")
    assert table.splitlines()[2] == "| `a` | wrong number | got 2, want 1 / see notes |"


def test_misses_of_an_arm_the_run_never_had_is_none() -> None:
    assert report.misses({"rows": [row("a", "sql", "wrong_number")]}, "metrics") == "None."


def test_results_with_only_a_baseline_run_are_just_the_headline() -> None:
    run = {"planner": "refuser", "rows": [row("a", "sql", "over_refusal")]}
    assert report.results_markdown([run]) == report.headline([run])


def test_a_trap_with_no_kind_is_left_out_of_the_kind_table_and_answerable_rows_never_enter_it() -> None:
    run = {
        "planner": "literal",
        "rows": [
            row("a", "sql", "correct", tags=["pitfall"]),
            row("t", "sql", "correct", expect="refuse", category="trap", tags=["boundary"]),
        ],
    }
    table = report.traps_by_kind(run)
    assert "| boundary | 1 | 1/1 |" in table and "pitfall" not in table


# ---- the recorded run -------------------------------------------------------------------------------------


def _one_row_run(answer: AgentAnswer, calls: list[dict[str, Any]], detail: str = "") -> Run:
    question = Question(id="q", category="spend", text="?", shape="table", unit="USD")
    return Run(
        planner="model",
        rows=[Row(question, "sql", 0, answer, None, Score("wrong_number", detail), calls)],
        started="2026-11-03T08:00:00+00:00",
    )


def test_slim_rounds_floats_inside_rows_and_usage_and_keeps_zero_and_labels() -> None:
    answer = AgentAnswer(
        "answer",
        rows=[("Gadgets 0.1", 0.1 + 0.2), ("zero", 0.0)],
        caveats=["restated"],
        usage={"cost": 1 / 3, "tokens": 1200},
    )
    slimmed = report.slim(_one_row_run(answer, []))["rows"][0]["answer"]
    assert slimmed["rows"] == [["Gadgets 0.1", 0.3], ["zero", 0.0]]
    assert slimmed["usage"] == {"cost": 0.3333333333, "tokens": 1200}
    assert isinstance(slimmed["usage"]["tokens"], int)


def test_a_zero_answer_survives_into_the_recorded_run() -> None:
    assert AgentAnswer("answer", value=0.0).to_dict() == {"kind": "answer", "value": 0.0}
    slimmed = report.slim(_one_row_run(AgentAnswer("answer", value=0.0), []))
    assert slimmed["rows"][0]["answer"]["value"] == 0.0


def test_slim_strips_the_stack_from_the_detail_the_reason_and_every_call_error() -> None:
    where = " (version 25.8.33.6 (official build)) (for url http://db:8123)"
    calls = [ToolCall("run_query", {"query": "SELECT 1"}, error=f"Code: 60. UNKNOWN_TABLE{where}").to_dict()]
    answer = AgentAnswer("refuse", reason=f"would not run: Code: 60{where}")
    slimmed = report.slim(_one_row_run(answer, calls, detail=f"refuse: Code: 60{where}"))
    text = json.dumps(slimmed)
    assert "25.8" not in text and "db:8123" not in text and "UNKNOWN_TABLE" in text
    assert slimmed["rows"][0]["calls"] == [
        {"name": "run_query", "arguments": {"query": "SELECT 1"}, "error": "Code: 60. UNKNOWN_TABLE"}
    ]


def test_slim_caps_a_call_error_at_300_characters_and_drops_its_result() -> None:
    calls = [ToolCall("run_query", {"query": "SELECT 1"}, result={"rows": [[1]]}, error="e" * 900).to_dict()]
    slimmed = report.slim(_one_row_run(AgentAnswer("error", reason="boom"), calls))
    only = slimmed["rows"][0]["calls"][0]
    assert len(only["error"]) == 300 and "result" not in only


def test_slim_leaves_the_run_untouched_and_gives_the_same_answer_twice() -> None:
    calls = [ToolCall("run_query", {"query": "SELECT 1"}, result={"rows": [[1]]}).to_dict()]
    run = _one_row_run(AgentAnswer("answer", value=1 / 3, caveats=["c"]), calls)
    before = run.to_dict()
    first, second = report.slim(run), report.slim(run)
    assert first == second and run.to_dict() == before
    assert run.rows[0].calls[0]["result"] == {"rows": [[1]]}


def test_a_recorded_run_with_no_rows_still_round_trips(tmp_path: Path) -> None:
    path = tmp_path / "model-empty.json"
    empty = {"planner": "model", "started": "2026-11-01", "rows": []}
    report.write_runs(path, [empty])
    assert json.loads(path.read_text()) == [empty]


def test_writing_runs_twice_gives_the_same_bytes(tmp_path: Path) -> None:
    runs = [{"planner": "model", "started": "2026-11-01", "rows": [row("a", "sql", "correct", detail="é |")]}]
    first, second = tmp_path / "a.json", tmp_path / "b.json"
    report.write_runs(first, runs)
    report.write_runs(second, json.loads(first.read_text()))
    assert first.read_bytes() == second.read_bytes()


def test_recorded_model_runs_ignore_other_files_and_sort_undated_runs_first(tmp_path: Path) -> None:
    assert report.recorded_model_runs(tmp_path) == []
    report.write_json(tmp_path / "scripted.json", [{"planner": "reference", "rows": []}])
    report.write_json(tmp_path / "model-b.json", [{"planner": "late", "started": "2026-11-02", "rows": []}])
    report.write_json(tmp_path / "model-a.json", [{"planner": "undated", "rows": []}])
    assert [run["planner"] for run in report.recorded_model_runs(tmp_path)] == ["undated", "late"]


# ---- the README -------------------------------------------------------------------------------------------


def test_rewriting_the_readme_twice_with_the_same_results_changes_nothing(tmp_path: Path) -> None:
    readme = tmp_path / "README.md"
    readme.write_text(f"intro\n{report.BEGIN}\nold\n{report.END}\nafter\n")
    report.update_readme("| a |\n| b |", readme)
    once = readme.read_text()
    report.update_readme("| a |\n| b |", readme)
    assert readme.read_text() == once and once.count(report.BEGIN) == once.count(report.END) == 1


def test_markers_out_of_order_are_refused_and_the_file_is_left_alone(tmp_path: Path) -> None:
    readme = tmp_path / "README.md"
    original = f"intro\n{report.END}\nmiddle\n{report.BEGIN}\nafter\n"
    readme.write_text(original)
    with pytest.raises(ValueError):
        report.update_readme("| new |", readme)
    assert readme.read_text() == original


def test_the_question_file_reports_an_undefined_truth_as_a_null_value(world: World) -> None:
    undefined = Question(
        id="u", category="rates", text="?", shape="scalar", unit="percent", truth=lambda w: None
    )
    payload = report.questions_payload([undefined], world)
    assert payload["questions"][0]["ground_truth"] == {"value": None}
    assert payload["questions"][0]["needs_caveat"] is False


def test_a_refused_query_in_a_recorded_run_keeps_the_reason_and_not_the_server(world: World) -> None:
    plain = Question(
        id="q", category="spend", text="?", shape="scalar", unit="", truth=lambda w: 1.0, sql="S"
    )
    error = ToolError("Code: 81. UNKNOWN_DATABASE (version 25.8.33.6 (official build))")
    run = run_eval(ScriptedPlanner({"q": plain}, "reference"), [FakeToolbox("sql", [error])], [plain], world)
    only = report.slim(run)["rows"][0]
    assert only["outcome"] == "over_refusal" and "UNKNOWN_DATABASE" in only["detail"]
    assert "version" not in only["detail"] and "version" not in only["answer"]["reason"]
