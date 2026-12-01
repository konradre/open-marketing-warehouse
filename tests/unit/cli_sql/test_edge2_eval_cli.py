"""``omw eval`` (omw/eval/cli.py), round 2: the real runner and report writer behind ``run``, the
``questions`` action, how ``scripted_runs`` shares its tools, and argument values the parser lets through.
The arms are in-memory toolboxes; no warehouse, model or MCP server is reached."""

from __future__ import annotations

import json
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from omw import cli
from omw.eval import cli as eval_cli
from omw.eval import model_planner
from omw.eval import report as reporting
from omw.eval.generate import build_world
from omw.eval.questions import all_questions
from omw.eval.tools import ARMS


class StubToolbox:
    """An arm with no tools: enough for a planner that never calls one."""

    def __init__(self, arm: str) -> None:
        self.arm = arm
        self.calls: list[Any] = []

    def context(self) -> str:
        return ""

    def specs(self) -> list[Any]:
        return []

    def call(self, name: str, arguments: dict[str, Any]) -> Any:
        raise AssertionError("no tool is called")


class ExplodingPlanner:
    name = "exploding"

    def solve(self, task: Any, toolbox: Any) -> Any:
        raise RuntimeError("the model endpoint went away")


@pytest.fixture
def stub_arms(monkeypatch: pytest.MonkeyPatch) -> dict[str, Any]:
    seen: dict[str, Any] = {}

    def toolboxes(arms: list[str], transport: str) -> list[StubToolbox]:
        seen.update(arms=list(arms), transport=transport)
        return [StubToolbox(arm) for arm in arms]

    monkeypatch.setattr(eval_cli, "toolboxes", toolboxes)
    monkeypatch.setattr(eval_cli, "planner_for", lambda name, qs, args: ExplodingPlanner())
    return seen


# --- run, through the real runner and writer --------------------------------------------------------------


def test_a_planner_that_fails_on_every_question_is_recorded_as_error_rows_and_exits_2(
    stub_arms: dict[str, Any], tmp_path: Path
) -> None:
    """A planner failure is an error row, not a crash; the run is still written (to a directory that does not
    exist yet) as valid JSON, and the exit code says the rates are incomplete."""
    out = tmp_path / "nested" / "dir" / "run.json"
    category = "trap"
    expected = [q.id for q in all_questions() if category in q.id or q.category == category]
    assert expected
    assert cli.main(["eval", "run", "--only", category, "--reps", "2", "--out", str(out)]) == 2
    (run,) = json.loads(out.read_text())
    assert len(run["rows"]) == len(expected) * len(ARMS) * 2
    assert {row["arm"] for row in run["rows"]} == set(ARMS)


@pytest.mark.xfail(
    strict=True,
    reason="BUG: omw eval run --reps takes 0 or a negative number; the run has no rows, overwrites the "
    "recorded results file with an empty run and exits 0 (a model run's empty file then reaches the README "
    "through recorded_model_runs)",
)
@pytest.mark.parametrize("reps", ["0", "-1"])
def test_reps_below_one_is_a_usage_error_and_writes_nothing(
    stub_arms: dict[str, Any], monkeypatch: pytest.MonkeyPatch, reps: str
) -> None:
    written: list[Any] = []
    monkeypatch.setattr(reporting, "write_runs", lambda path, runs: written.append(path))
    with pytest.raises(SystemExit) as raised:
        cli.main(["eval", "run", "--reps", reps])
    assert raised.value.code == 2
    assert written == []


def test_arms_run_in_the_order_given(stub_arms: dict[str, Any], tmp_path: Path) -> None:
    out = tmp_path / "run.json"
    cli.main(["eval", "run", "--only", "meta_spend_sep", "--arms", "metrics", "sql", "--out", str(out)])
    assert stub_arms["arms"] == ["metrics", "sql"]
    (run,) = json.loads(out.read_text())
    assert list(dict.fromkeys(row["arm"] for row in run["rows"])) == ["metrics", "sql"]


# --- the arms ---------------------------------------------------------------------------------------------


def test_a_metrics_only_run_never_needs_the_mcp_endpoint(monkeypatch: pytest.MonkeyPatch) -> None:
    """``--arms metrics`` over the default ``mcp`` transport: the MCP URL and token are only read for the SQL
    arm, so a host without them can still run the metrics arm."""
    monkeypatch.setattr(eval_cli, "client", lambda user: SimpleNamespace(user=user))
    monkeypatch.setattr(
        eval_cli, "mcp_endpoint", lambda: pytest.fail("the metrics arm must not read the MCP endpoint")
    )
    monkeypatch.setattr(eval_cli, "metrics_toolbox", lambda c: ("metrics", c.user))
    assert eval_cli.toolboxes(["metrics"], "mcp") == [("metrics", "agent")]


def test_scripted_runs_share_one_set_of_tools_across_the_three_planners(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    built: list[tuple[list[str], str]] = []
    calls: list[tuple[str, Any, bool]] = []
    monkeypatch.setattr(
        eval_cli, "toolboxes", lambda arms, transport: built.append((arms, transport)) or ["box"]
    )

    def run_eval(planner: Any, boxes: Any, questions: Any, world: Any, stamp: bool = True) -> str:
        calls.append((planner.name, boxes, stamp))
        assert len(questions) == len(all_questions())
        return planner.name

    monkeypatch.setattr(eval_cli, "run_eval", run_eval)
    assert eval_cli.scripted_runs("direct") == ["reference", "literal", "refuser"]
    assert built == [(list(ARMS), "direct")]
    assert [boxes for _, boxes, _ in calls] == [["box"]] * 3
    assert not any(stamp for _, _, stamp in calls)  # the published report carries no timestamp


# --- planners ---------------------------------------------------------------------------------------------


def test_the_model_planner_gets_the_model_effort_and_step_budget(monkeypatch: pytest.MonkeyPatch) -> None:
    made: list[dict[str, Any]] = []
    monkeypatch.setattr(model_planner, "AnthropicPlanner", lambda **kw: made.append(kw) or "planner")
    args = SimpleNamespace(model="m-1", effort="xhigh", max_steps=3)
    assert eval_cli.planner_for("model", [], args) == "planner"
    assert made == [{"model": "m-1", "effort": "xhigh", "max_steps": 3}]


def test_a_model_run_passes_reps_and_the_model_name_to_the_runner(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    seen: dict[str, Any] = {}
    monkeypatch.setattr(eval_cli, "toolboxes", lambda arms, transport: [])
    monkeypatch.setattr(eval_cli, "planner_for", lambda name, qs, args: SimpleNamespace(name=name))

    def run_eval(planner: Any, boxes: Any, qs: Any, world: Any, reps: int = 1, model: str = "") -> Any:
        seen.update(reps=reps, model=model)
        return SimpleNamespace(arms=[], to_dict=dict, summary=None)

    monkeypatch.setattr(eval_cli, "run_eval", run_eval)
    monkeypatch.setattr(reporting, "slim", lambda run: {"rows": []})
    monkeypatch.setattr(reporting, "write_runs", lambda path, runs: seen.update(path=path))
    argv = ["eval", "run", "--planner", "model", "--model", "m-1", "--reps", "3", "--effort", "low"]
    assert cli.main(argv) == 0
    assert seen["reps"] == 3 and seen["model"] == "m-1"
    assert seen["path"] == reporting.RESULTS_DIR / "model-m-1.json"


@pytest.mark.parametrize("effort", ["none", "HIGH", ""])
def test_an_unknown_effort_is_a_usage_error(effort: str) -> None:
    with pytest.raises(SystemExit) as raised:
        cli.main(["eval", "run", "--planner", "model", "--effort", effort])
    assert raised.value.code == 2


# --- questions / report -------------------------------------------------------------------------------------


def test_questions_writes_every_question_with_its_ground_truth(monkeypatch: pytest.MonkeyPatch) -> None:
    written: list[tuple[Path, dict[str, Any]]] = []
    monkeypatch.setattr(reporting, "write_json", lambda path, payload: written.append((Path(path), payload)))
    assert cli.main(["eval", "questions"]) == 0
    ((path, payload),) = written
    assert path == reporting.QUESTIONS_FILE
    assert payload["count"] == len(all_questions()) > 0
    assert payload == reporting.questions_payload(all_questions(), build_world())  # deterministic


def test_report_puts_the_recorded_model_runs_after_the_scripted_ones(monkeypatch: pytest.MonkeyPatch) -> None:
    class CleanRun:
        def __init__(self, planner: str) -> None:
            self.planner, self.arms = planner, ["sql"]

        def summary(self, arm: str) -> Any:
            return SimpleNamespace(
                correct_answers=0, answerable=0, correct_traps=0, traps=0, wrong_numbers=0, scored=0,
                over_refusals=0, errors=0,
            )  # fmt: skip

    seen: list[Any] = []
    monkeypatch.setattr(
        eval_cli, "scripted_runs", lambda transport: [CleanRun("reference"), CleanRun("literal")]
    )
    monkeypatch.setattr(reporting, "slim", lambda run: {"planner": run.planner})
    monkeypatch.setattr(reporting, "write_runs", lambda path, runs: None)
    monkeypatch.setattr(reporting, "write_json", lambda path, payload: None)
    monkeypatch.setattr(reporting, "recorded_model_runs", lambda: [{"planner": "model:m-1"}])
    monkeypatch.setattr(reporting, "results_markdown", lambda runs: seen.append(runs) or "md")
    monkeypatch.setattr(reporting, "update_readme", lambda markdown: seen.append(markdown))
    assert cli.main(["eval", "report"]) == 0
    assert seen == [[{"planner": "reference"}, {"planner": "literal"}, {"planner": "model:m-1"}], "md"]
