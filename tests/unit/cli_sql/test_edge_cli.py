"""``omw`` (omw/cli.py): argument parsing, exit codes, and what ``check`` and ``campaign-keys`` hand to the
warehouse. Every warehouse call goes to an in-memory fake; nothing connects anywhere."""

from __future__ import annotations

import logging
import re
from datetime import datetime
from types import SimpleNamespace
from typing import Any

import pytest

from omw import cli
from omw.checks.results import CheckResult, Status
from omw.checks.runner import CheckRun


class FakeWarehouse:
    """Answers the campaign-key queries from in-memory rows and records every write."""

    def __init__(self, campaigns: dict[str, list[tuple[str, str]]], keys: list[list[Any]] | None = None):
        self.campaigns = campaigns
        self.keys = keys
        self.queries: list[str] = []
        self.writes: list[tuple[str, Any]] = []

    def query(self, sql: str, *args: Any, **kwargs: Any) -> Any:
        self.queries.append(sql)
        if "FROM system.tables" in sql:
            tables = [("raw", f"{source}___campaigns") for source in self.campaigns]
            if self.keys is not None:
                tables.append(("marts", "campaign_keys"))
            return SimpleNamespace(result_rows=tables)
        if "FROM marts.campaign_keys" in sql:
            return SimpleNamespace(result_rows=[list(row) for row in self.keys or []])
        for source, rows in self.campaigns.items():
            if f"FROM raw.{source}___campaigns" in sql:
                return SimpleNamespace(result_rows=rows)
        raise AssertionError(f"unexpected query: {sql}")

    def command(self, sql: str, *args: Any, **kwargs: Any) -> None:
        self.writes.append(("command", sql))

    def insert(self, table: str, rows: Any, *args: Any, **kwargs: Any) -> None:
        self.writes.append((table, rows))


@pytest.fixture
def warehouse(monkeypatch: pytest.MonkeyPatch) -> FakeWarehouse:
    fake = FakeWarehouse(
        {
            "meta_ads": [
                ("1", "Widgets Q4"),  # no row yet: add
                ("2", "Renamed Campaign"),  # derived row with the old name: change
                ("3", "Same"),  # derived row that already says the same: unchanged
                ("4", "Hand Set"),  # manual row: kept
                ("5", "!!!"),  # no letter or digit: no key
            ],
            "google_ads": [("g1", "Widgets Q4")],
        },
        keys=[
            ["meta_ads", "2", "old_campaign", "Old Campaign", "derived"],
            ["meta_ads", "3", "same", "Same", "derived"],
            ["meta_ads", "4", "by_hand", "Hand Set", "manual"],
        ],
    )
    monkeypatch.setattr(cli, "pipeline_client", lambda: fake)
    return fake


# --- parsing ----------------------------------------------------------------------------------------------


@pytest.mark.parametrize(
    "argv",
    [
        [],
        ["nope"],
        ["campaign-keys"],
        ["campaign-keys", "nope"],
        ["campaign-keys", "set", "meta_ads", "1"],  # no key
        ["campaign-keys", "list", "--source"],  # option without a value
        ["check", "--source"],
        ["eval"],
        ["eval", "run", "--planner", "nope"],
        ["eval", "run", "--reps", "two"],
        ["eval", "run", "--arms"],
        ["eval", "run", "--transport", "carrier-pigeon"],
    ],
)
def test_a_malformed_command_line_is_a_usage_error_with_exit_2(argv: list[str]) -> None:
    with pytest.raises(SystemExit) as raised:
        cli.main(argv)
    assert raised.value.code == 2


def test_help_exits_0_and_lists_every_command(capsys: pytest.CaptureFixture[str]) -> None:
    with pytest.raises(SystemExit) as raised:
        cli.main(["--help"])
    assert raised.value.code == 0
    out = capsys.readouterr().out
    for command in ("check", "campaign-keys", "eval", "demo", "sync", "schedule", "backup"):
        assert re.search(rf"\b{command}\b", out), command


# --- omw check --------------------------------------------------------------------------------------------


def _patch_check(monkeypatch: pytest.MonkeyPatch, results: list[CheckResult]) -> dict[str, Any]:
    seen: dict[str, Any] = {}
    monkeypatch.setattr(cli, "pipeline_client", lambda: "client")
    monkeypatch.setattr(cli, "apply_ops_sql", lambda client: seen.setdefault("ops_sql", client))
    monkeypatch.setattr(cli, "dlt", SimpleNamespace(config=SimpleNamespace(get=lambda *a, **k: None)))
    monkeypatch.setattr(cli, "checked_sources", lambda budgets: (None, {"meta_ads", "stripe", "ga4"}))
    monkeypatch.setattr(cli, "read_warn_days", lambda: 14)

    def read_expiries(sources: set[str]) -> dict[str, Any]:
        seen["expiry_sources"] = set(sources)
        return {}

    def run_checks(client: Any, **kwargs: Any) -> CheckRun:
        seen.update(kwargs)
        return CheckRun(results=list(results))

    monkeypatch.setattr(cli, "read_expiries", read_expiries)
    monkeypatch.setattr(cli, "run_checks", run_checks)
    return seen


def _result(status: Status, source: str = "meta_ads") -> CheckResult:
    return CheckResult(source, "freshness", "sync", status, 1.0, 30.0, "detail", datetime(2026, 1, 1))


@pytest.mark.parametrize(
    ("statuses", "code"),
    [
        ([], 0),
        ([Status.PASS], 0),
        ([Status.PASS, Status.WARN], 0),  # a warning is not a failure
        ([Status.WARN, Status.FAIL], 1),
        ([Status.FAIL], 1),
    ],
)
def test_check_exits_1_on_any_failure_and_0_otherwise(
    monkeypatch: pytest.MonkeyPatch, statuses: list[Status], code: int
) -> None:
    _patch_check(monkeypatch, [_result(s) for s in statuses])
    assert cli.main(["check"]) == code


def test_check_applies_the_ops_objects_before_it_runs(monkeypatch: pytest.MonkeyPatch) -> None:
    seen = _patch_check(monkeypatch, [])
    assert cli.main(["check"]) == 0
    assert seen["ops_sql"] == "client"


def test_check_with_repeated_sources_checks_only_those_and_their_expiries(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    seen = _patch_check(monkeypatch, [])
    assert cli.main(["check", "--source", "meta_ads", "--source", "twenty"]) == 0
    assert seen["sources"] == {"meta_ads", "twenty"}
    # twenty is not a checked source in this deployment: its expiry is not read
    assert seen["expiry_sources"] == {"meta_ads"}
    assert seen["expiry_warn_days"] == 14


def test_check_without_sources_checks_everything(monkeypatch: pytest.MonkeyPatch) -> None:
    seen = _patch_check(monkeypatch, [])
    assert cli.main(["check"]) == 0
    assert seen["sources"] is None
    assert seen["expiry_sources"] == {"meta_ads", "stripe", "ga4"}


def test_check_logs_each_result_at_its_level(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    _patch_check(
        monkeypatch, [_result(Status.PASS), _result(Status.WARN, "ga4"), _result(Status.FAIL, "stripe")]
    )
    with caplog.at_level(logging.INFO, logger="omw"):
        assert cli.main(["check"]) == 1
    levels = {r.getMessage().split()[0]: r.levelno for r in caplog.records if r.name == "omw"}
    assert levels["PASS"] == logging.INFO
    assert levels["WARN"] == logging.WARNING
    assert levels["FAIL"] == logging.ERROR
    assert any("1 pass, 1 warn, 1 fail" in r.getMessage() for r in caplog.records)


# --- omw campaign-keys sync --dry-run ---------------------------------------------------------------------


def test_dry_run_prints_only_adds_and_changes_and_writes_nothing(
    warehouse: FakeWarehouse,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    caplog: pytest.LogCaptureFixture,
) -> None:
    monkeypatch.setattr(cli, "sync_campaign_keys", lambda *a, **k: pytest.fail("dry run must not sync"))
    with caplog.at_level(logging.INFO, logger="omw"):
        assert cli.main(["campaign-keys", "sync", "--dry-run"]) == 0
    assert warehouse.writes == []
    lines = capsys.readouterr().out.splitlines()
    assert lines == [
        "add\tmeta_ads\t1\t-\twidgets_q4\tWidgets Q4",
        "change\tmeta_ads\t2\told_campaign\trenamed_campaign\tRenamed Campaign",
        "add\tgoogle_ads\tg1\t-\twidgets_q4\tWidgets Q4",
    ]
    counts = [r.getMessage() for r in caplog.records if "dry run" in r.getMessage()]
    assert counts == [
        "meta_ads (dry run, nothing written): 1 to add, 1 to change, 1 unchanged, 1 kept as set by hand, "
        "1 without a usable name",
        "google_ads (dry run, nothing written): 1 to add, 0 to change, 0 unchanged, 0 kept as set by hand, "
        "0 without a usable name",
    ]


def test_dry_run_limited_to_repeated_sources(
    warehouse: FakeWarehouse, capsys: pytest.CaptureFixture[str]
) -> None:
    assert cli.main(["campaign-keys", "sync", "--dry-run", "--source", "google_ads"]) == 0
    assert capsys.readouterr().out.splitlines() == ["add\tgoogle_ads\tg1\t-\twidgets_q4\tWidgets Q4"]
    assert not [q for q in warehouse.queries if "raw.meta_ads___campaigns" in q]
    assert warehouse.writes == []


def test_dry_run_on_an_empty_warehouse_creates_nothing_and_warns(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str], caplog: pytest.LogCaptureFixture
) -> None:
    """Before the first ad sync neither the entity tables nor ``marts.campaign_keys`` exist: the plan is
    empty, the table is not created, and the operator is told why."""
    fake = FakeWarehouse({}, keys=None)
    monkeypatch.setattr(cli, "pipeline_client", lambda: fake)
    with caplog.at_level(logging.WARNING, logger="omw"):
        assert cli.main(["campaign-keys", "sync", "--dry-run"]) == 0
    assert capsys.readouterr().out == ""
    assert fake.writes == []
    assert any("no campaign entities loaded yet" in r.getMessage() for r in caplog.records)


def test_a_rerun_of_the_dry_run_prints_the_same_plan(
    warehouse: FakeWarehouse, capsys: pytest.CaptureFixture[str]
) -> None:
    assert cli.main(["campaign-keys", "sync", "--dry-run"]) == 0
    first = capsys.readouterr().out
    assert cli.main(["campaign-keys", "sync", "--dry-run"]) == 0
    assert capsys.readouterr().out == first and first


# --- omw campaign-keys sync / set / list ------------------------------------------------------------------


def test_sync_passes_the_sources_and_warns_when_nothing_was_loaded(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    seen: list[Any] = []
    monkeypatch.setattr(cli, "pipeline_client", lambda: "client")
    monkeypatch.setattr(cli, "sync_campaign_keys", lambda client, sources: seen.append(sources) or {})
    with caplog.at_level(logging.WARNING, logger="omw"):
        assert cli.main(["campaign-keys", "sync", "--source", "meta_ads", "--source", "meta_ads"]) == 0
    assert seen == [{"meta_ads"}]
    assert any("no campaign entities loaded yet" in r.getMessage() for r in caplog.records)


def test_set_writes_one_manual_row_with_an_empty_name_by_default(monkeypatch: pytest.MonkeyPatch) -> None:
    fake = FakeWarehouse({})
    monkeypatch.setattr(cli, "pipeline_client", lambda: fake)
    assert cli.main(["campaign-keys", "set", "google_ads", "123", "widgets_q4"]) == 0
    assert len(fake.writes) == 1
    table, rows = fake.writes[0]
    assert table == "marts.campaign_keys"
    assert rows[0][:5] == ["google_ads", "123", "widgets_q4", "", "manual"]


@pytest.mark.xfail(
    strict=True, reason="BUG: an empty key raises ValueError out of main (traceback, no exit code)"
)
@pytest.mark.parametrize("key", ["", "   "])
def test_set_with_an_empty_key_fails_with_an_exit_code_not_a_traceback(
    monkeypatch: pytest.MonkeyPatch, key: str
) -> None:
    fake = FakeWarehouse({})
    monkeypatch.setattr(cli, "pipeline_client", lambda: fake)
    try:
        code = cli.main(["campaign-keys", "set", "meta_ads", "1", key])
    except SystemExit as exc:  # an argparse-style usage error is fine too
        code = exc.code  # type: ignore[assignment]
    assert code not in (0, None)
    assert fake.writes == []


@pytest.mark.xfail(strict=True, reason="BUG: `campaign-keys set` accepts any source, though only three exist")
def test_set_rejects_a_source_that_has_no_campaign_table(monkeypatch: pytest.MonkeyPatch) -> None:
    """The help names meta_ads, google_ads and linkedin_ads; a typo (``meta-ads``) writes a manual row that
    no campaign ever matches, and the compiler silently keeps the ``<source>:<id>`` fallback."""
    fake = FakeWarehouse({})
    monkeypatch.setattr(cli, "pipeline_client", lambda: fake)
    with pytest.raises(SystemExit) as raised:
        cli.main(["campaign-keys", "set", "meta-ads", "1", "widgets_q4"])
    assert raised.value.code == 2
    assert fake.writes == []


def test_list_prints_one_tab_separated_row_per_mapping(
    warehouse: FakeWarehouse, capsys: pytest.CaptureFixture[str]
) -> None:
    assert cli.main(["campaign-keys", "list"]) == 0
    assert capsys.readouterr().out.splitlines() == [
        "old_campaign\tmeta_ads\t2\tderived\tOld Campaign",
        "same\tmeta_ads\t3\tderived\tSame",
        "by_hand\tmeta_ads\t4\tmanual\tHand Set",
    ]
    assert warehouse.writes == []
    assert "WHERE" not in warehouse.queries[-1]


@pytest.mark.xfail(strict=True, reason="BUG: list_campaign_keys pastes --source into the SQL unescaped")
def test_list_source_with_a_quote_cannot_change_the_query(warehouse: FakeWarehouse) -> None:
    """``--source`` is user input; a ``'`` in it must stay inside the string literal (escaped, or sent as a
    query parameter), not end it."""
    cli.main(["campaign-keys", "list", "--source", "x' OR 1=1 OR source = 'y"])
    sql = warehouse.queries[-1]
    where = sql.split("WHERE", 1)[1].split("ORDER BY", 1)[0] if "WHERE" in sql else ""
    assert where.replace("\\'", "").replace("''", "").count("'") in (0, 2), sql
