"""``omw eval`` (omw/eval/cli.py): which warehouse user each action uses, the refusals of ``seed`` and
``drop``, the exit codes of ``run`` and ``report``, and where a run is written. No warehouse, no model, no
MCP server: every collaborator is a stub."""

from __future__ import annotations

from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from omw import cli
from omw.checks.results import CheckResult, Status
from omw.checks.runner import CheckRun
from omw.eval import cli as eval_cli
from omw.eval import report as reporting
from omw.eval import seed as seeding
from omw.eval.planner import RefuserPlanner, ScriptedPlanner
from omw.eval.world import SEED


@pytest.fixture
def users(monkeypatch: pytest.MonkeyPatch) -> list[str]:
    """Every warehouse user an action connects as, in order."""
    seen: list[str] = []

    def client(user: str) -> Any:
        seen.append(user)
        return SimpleNamespace(user=user)

    monkeypatch.setattr(eval_cli, "client", client)
    monkeypatch.setattr(
        eval_cli, "build_world", lambda *args: SimpleNamespace(seed=args[0] if args else SEED)
    )
    return seen


# --- seed / drop ------------------------------------------------------------------------------------------


def _seed_report(checks: CheckRun) -> Any:
    return SimpleNamespace(rows=10, tables=2, checks=checks)


def test_seed_uses_the_pipeline_user_and_the_default_seed(
    monkeypatch: pytest.MonkeyPatch, users: list[str]
) -> None:
    calls: list[tuple[Any, Any, bool]] = []
    monkeypatch.setattr(
        seeding,
        "seed",
        lambda client, world, force: (
            calls.append((client.user, world.seed, force)) or _seed_report(CheckRun())
        ),
    )
    monkeypatch.setattr(seeding, "unexpected_verdicts", lambda checks: [])
    assert cli.main(["eval", "seed"]) == 0
    assert users == ["pipeline"]
    assert calls == [("pipeline", SEED, False)]


def test_seed_passes_force_and_another_seed(monkeypatch: pytest.MonkeyPatch, users: list[str]) -> None:
    calls: list[tuple[Any, bool]] = []
    monkeypatch.setattr(
        seeding,
        "seed",
        lambda client, world, force: calls.append((world.seed, force)) or _seed_report(CheckRun()),
    )
    monkeypatch.setattr(seeding, "unexpected_verdicts", lambda checks: [])
    assert cli.main(["eval", "seed", "--seed", "7", "--force"]) == 0
    assert calls == [(7, True)]


def test_seed_refused_on_foreign_data_exits_1(monkeypatch: pytest.MonkeyPatch, users: list[str]) -> None:
    def refuse(client: Any, world: Any, force: bool) -> Any:
        raise seeding.SeedRefusedError("raw holds 3 source tables this seed did not create")

    monkeypatch.setattr(seeding, "seed", refuse)
    assert cli.main(["eval", "seed"]) == 1


def test_seed_with_an_unexpected_check_verdict_exits_1(
    monkeypatch: pytest.MonkeyPatch, users: list[str]
) -> None:
    run = CheckRun([CheckResult("stripe", "rowcount", "invoices", Status.FAIL, 0.0, 10.0, "empty window")])
    monkeypatch.setattr(seeding, "seed", lambda client, world, force: _seed_report(run))
    monkeypatch.setattr(seeding, "unexpected_verdicts", lambda checks: ["stripe/rowcount invoices: fail"])
    assert cli.main(["eval", "seed"]) == 1


def test_drop_refuses_an_unseeded_warehouse_and_drops_nothing(
    monkeypatch: pytest.MonkeyPatch, users: list[str]
) -> None:
    monkeypatch.setattr(seeding, "seeded", lambda client: False)
    monkeypatch.setattr(seeding, "drop", lambda client: pytest.fail("must not drop"))
    assert cli.main(["eval", "drop"]) == 1
    assert users == ["pipeline"]


@pytest.mark.parametrize(("marker", "argv"), [(True, ["eval", "drop"]), (False, ["eval", "drop", "--force"])])
def test_drop_with_the_marker_or_force_drops(
    monkeypatch: pytest.MonkeyPatch, users: list[str], marker: bool, argv: list[str]
) -> None:
    dropped: list[str] = []
    monkeypatch.setattr(seeding, "seeded", lambda client: marker)
    monkeypatch.setattr(seeding, "drop", lambda client: dropped.append(client.user) or 5)
    assert cli.main(argv) == 0
    assert dropped == ["pipeline"]


# --- the arms only ever connect as the agent --------------------------------------------------------------


@pytest.mark.parametrize("transport", ["mcp", "direct"])
def test_toolboxes_connect_as_the_agent_user_only(
    monkeypatch: pytest.MonkeyPatch, users: list[str], transport: str
) -> None:
    """The arms must see exactly what the agent sees (DESIGN.md §1): never the pipeline user."""
    runners: list[str] = []
    monkeypatch.setattr(eval_cli, "mcp_endpoint", lambda: ("http://mcp.invalid/mcp", "token"))
    monkeypatch.setattr(eval_cli, "mcp_runner", lambda url, token: runners.append("mcp") or "mcp-runner")
    monkeypatch.setattr(
        eval_cli, "direct_runner", lambda c: runners.append(f"direct:{c.user}") or "direct-runner"
    )
    monkeypatch.setattr(eval_cli, "cached", lambda runner: runner)
    monkeypatch.setattr(eval_cli, "SqlToolbox", lambda runner: ("sql", runner))
    monkeypatch.setattr(eval_cli, "metrics_toolbox", lambda c: ("metrics", c.user))
    boxes = eval_cli.toolboxes(["sql", "metrics"], transport)
    assert users == ["agent"]
    assert boxes[1] == ("metrics", "agent")
    assert runners == (["mcp"] if transport == "mcp" else ["direct:agent"])


# --- planners ---------------------------------------------------------------------------------------------


def _args(**kwargs: Any) -> Any:
    base = {"model": "claude-opus-5-5", "effort": "medium", "max_steps": 12}
    base.update(kwargs)
    return SimpleNamespace(**base)


def test_planner_for_each_scripted_name() -> None:
    assert isinstance(eval_cli.planner_for("refuser", [], _args()), RefuserPlanner)
    for name in ("reference", "literal"):
        planner = eval_cli.planner_for(name, [], _args())
        assert isinstance(planner, ScriptedPlanner)


# --- run --------------------------------------------------------------------------------------------------


class FakeRun:
    def __init__(self, planner: str, errors: int = 0, arms: tuple[str, ...] = ("sql", "metrics")) -> None:
        self.planner = planner
        self.arms = list(arms)
        self.errors = errors

    def summary(self, arm: str) -> Any:
        return SimpleNamespace(
            correct_answers=1, answerable=1, correct_traps=0, traps=0, wrong_numbers=0, scored=1,
            over_refusals=0, errors=self.errors if arm == self.arms[0] else 0,
        )  # fmt: skip

    def to_dict(self) -> dict[str, Any]:
        return {"planner": self.planner, "full": True}


@pytest.fixture
def run_env(monkeypatch: pytest.MonkeyPatch, users: list[str]) -> dict[str, Any]:
    state: dict[str, Any] = {"errors": 0, "written": []}
    questions = [
        SimpleNamespace(id="spend_total_last_7_days", category="spend"),
        SimpleNamespace(id="roas_by_campaign", category="roas"),
        SimpleNamespace(id="trap_mixed_currency", category="traps"),
    ]
    monkeypatch.setattr(eval_cli, "all_questions", lambda: list(questions))
    monkeypatch.setattr(
        eval_cli, "toolboxes", lambda arms, transport: state.update(arms=arms, transport=transport)
    )

    def run_eval(
        planner: Any, boxes: Any, qs: list[Any], world: Any, reps: int = 1, model: str = "", **kw: Any
    ):
        state.update(planner=planner, questions=[q.id for q in qs], reps=reps, model=model)
        return FakeRun(type(planner).__name__, state["errors"])

    monkeypatch.setattr(eval_cli, "run_eval", run_eval)
    monkeypatch.setattr(eval_cli, "planner_for", lambda name, qs, args: SimpleNamespace(name=name))
    monkeypatch.setattr(reporting, "slim", lambda run: {"planner": run.planner, "slim": True})
    monkeypatch.setattr(
        reporting, "write_runs", lambda path, runs: state["written"].append((Path(path), runs))
    )
    return state


def test_run_with_no_matching_question_exits_1_and_runs_nothing(run_env: dict[str, Any]) -> None:
    assert cli.main(["eval", "run", "--only", "no-such-question"]) == 1
    assert "planner" not in run_env and run_env["written"] == []


@pytest.mark.parametrize(
    ("only", "expected"),
    [
        ("", ["spend_total_last_7_days", "roas_by_campaign", "trap_mixed_currency"]),  # default: everything
        ("roas", ["roas_by_campaign"]),  # a category (and part of an id)
        ("traps", ["trap_mixed_currency"]),  # a category that is not part of any id
        ("last_7", ["spend_total_last_7_days"]),  # part of an id
    ],
)
def test_run_only_selects_by_category_or_part_of_an_id(
    run_env: dict[str, Any], only: str, expected: list[str]
) -> None:
    assert cli.main(["eval", "run", "--only", only]) == 0
    assert run_env["questions"] == expected


def test_run_defaults_to_the_reference_planner_both_arms_over_mcp(run_env: dict[str, Any]) -> None:
    assert cli.main(["eval", "run"]) == 0
    assert run_env["planner"].name == "reference"
    assert run_env["arms"] == ["sql", "metrics"] and run_env["transport"] == "mcp"
    assert run_env["reps"] == 1 and run_env["model"] == ""
    ((path, runs),) = run_env["written"]
    assert path == reporting.RESULTS_DIR / "reference.json"
    assert runs == [{"planner": "SimpleNamespace", "slim": True}]


def test_a_scripted_planner_ignores_the_model_name(run_env: dict[str, Any]) -> None:
    assert cli.main(["eval", "run", "--planner", "literal", "--model", "some-model"]) == 0
    assert run_env["model"] == ""
    assert run_env["written"][0][0] == reporting.RESULTS_DIR / "literal.json"


@pytest.mark.parametrize(
    ("model", "file"),
    [
        ("claude-opus-5-5", "model-claude-opus-5-5.json"),
        ("Vendor/Model 4.1:Latest", "model-vendor-model-4.1-latest.json"),
        ("../../outside", "model-..-..-outside.json"),
    ],
)
def test_a_model_run_is_recorded_under_results_by_a_safe_file_name(
    run_env: dict[str, Any], model: str, file: str
) -> None:
    assert cli.main(["eval", "run", "--planner", "model", "--model", model]) == 0
    path = run_env["written"][0][0]
    assert path == reporting.RESULTS_DIR / file
    assert path.parent == reporting.RESULTS_DIR  # never a path outside eval/results/
    assert run_env["model"] == model


def test_run_out_and_full_keep_every_tool_result(run_env: dict[str, Any], tmp_path: Path) -> None:
    out = tmp_path / "run.json"
    assert (
        cli.main(["eval", "run", "--out", str(out), "--full", "--arms", "metrics", "--transport", "direct"])
        == 0
    )
    assert run_env["written"] == [(out, [{"planner": "SimpleNamespace", "full": True}])]
    assert run_env["arms"] == ["metrics"] and run_env["transport"] == "direct"


def test_run_with_error_rows_records_the_run_and_exits_2(run_env: dict[str, Any]) -> None:
    run_env["errors"] = 3
    assert cli.main(["eval", "run"]) == 2
    assert len(run_env["written"]) == 1  # the run is still recorded; the rates leave errors out


# --- report -----------------------------------------------------------------------------------------------


def test_report_with_error_rows_exits_2_and_publishes_nothing(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(
        eval_cli, "scripted_runs", lambda transport: [FakeRun("reference"), FakeRun("refuser", 1)]
    )
    for name in ("write_runs", "write_json", "update_readme"):
        monkeypatch.setattr(reporting, name, lambda *a, _n=name, **k: pytest.fail(f"{_n} must not run"))
    assert cli.main(["eval", "report"]) == 2


def test_report_without_errors_writes_runs_questions_and_readme(monkeypatch: pytest.MonkeyPatch) -> None:
    written: list[str] = []
    seen: dict[str, Any] = {}
    monkeypatch.setattr(
        eval_cli,
        "scripted_runs",
        lambda transport: seen.setdefault("transport", transport) and [FakeRun("reference")],
    )
    monkeypatch.setattr(eval_cli, "all_questions", lambda: [])
    monkeypatch.setattr(eval_cli, "build_world", lambda *a: None)
    monkeypatch.setattr(reporting, "slim", lambda run: {"planner": run.planner})
    monkeypatch.setattr(reporting, "questions_payload", lambda qs, world: {"count": 0})
    monkeypatch.setattr(reporting, "recorded_model_runs", lambda: [])
    monkeypatch.setattr(reporting, "results_markdown", lambda runs: f"{len(runs)} runs")
    monkeypatch.setattr(reporting, "write_runs", lambda path, runs: written.append(Path(path).name))
    monkeypatch.setattr(reporting, "write_json", lambda path, payload: written.append(Path(path).name))
    monkeypatch.setattr(reporting, "update_readme", lambda markdown: written.append(f"README: {markdown}"))
    assert cli.main(["eval", "report", "--transport", "direct"]) == 0
    assert seen["transport"] == "direct"
    assert written == ["scripted.json", "questions.json", "README: 1 runs"]
