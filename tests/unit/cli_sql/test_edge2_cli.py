"""``omw`` (omw/cli.py), round 2: what the round-1 edge tests left out.

The campaign-key commands run for real (``sync_campaign_keys``, ``plan_campaign_keys``, ``set``, ``list``)
against a stateful in-memory warehouse that answers ``FINAL`` the way ``ReplacingMergeTree(updated_at)``
does: the latest row per ``(source, native_id)`` wins, a tie goes to the row inserted last, and
``updated_at`` is a ``DateTime`` (whole seconds). ``omw check`` runs the real ``checked_sources`` and
``run_checks`` against a warehouse with no tables. Nothing connects anywhere.
"""

from __future__ import annotations

import logging
import re
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from typing import Any

import pytest

from omw import cli
from omw.checks.results import CHECK_RESULT_COLUMNS
from omw.metrics.campaign_keys import CAMPAIGN_TABLES, COLUMNS
from omw.scheduler import jobs
from omw.scheduler.jobs import JOBS, build_plan

KEYS = "marts.campaign_keys"
LITERAL = re.compile(r"'((?:[^'\\]|\\.)*)'", re.DOTALL)


def unescape(body: str) -> str:
    """The value of a ClickHouse string literal body (backslash escapes)."""
    return re.sub(r"\\(.)", r"\1", body, flags=re.DOTALL)


class StatefulWarehouse:
    """Raw campaign tables plus a ``marts.campaign_keys`` that behaves like the real one under ``FINAL``."""

    def __init__(self, campaigns: dict[str, list[tuple[str, str]]], keys_table: bool = False) -> None:
        self.campaigns = campaigns
        self.keys_table = keys_table
        self.rows: list[dict[str, Any]] = []
        self.inserts = 0
        self.list_sources: list[str | None] = []

    # --- the Warehouse protocol ---------------------------------------------------------------------------

    def command(self, sql: str, *args: Any, **kwargs: Any) -> None:
        if f"CREATE TABLE IF NOT EXISTS {KEYS}" in sql:
            self.keys_table = True

    def insert(self, table: str, rows: list[list[Any]], column_names: list[str], **kwargs: Any) -> None:
        assert table == KEYS, table
        if not self.keys_table:
            raise RuntimeError(f"Code: 60. DB::Exception: Table {KEYS} does not exist. (UNKNOWN_TABLE)")
        for row in rows:
            record = dict(zip(column_names, row, strict=True))
            stamp = record["updated_at"]
            assert isinstance(stamp, datetime)
            record["_version"] = stamp.astimezone(UTC).replace(microsecond=0)  # DateTime: whole seconds
            record["_order"] = len(self.rows)
            self.rows.append(record)
        self.inserts += 1

    def query(self, sql: str, *args: Any, **kwargs: Any) -> Any:
        if "FROM system.tables" in sql:
            tables = [("raw", f"{source}___campaigns") for source in self.campaigns]
            if self.keys_table:
                tables.append(("marts", "campaign_keys"))
            return SimpleNamespace(result_rows=tables)
        if f"FROM {KEYS} FINAL" in sql:
            if not self.keys_table:
                raise RuntimeError(f"Code: 60. DB::Exception: Table {KEYS} does not exist. (UNKNOWN_TABLE)")
            return SimpleNamespace(result_rows=self._keys_query(sql))
        for source, rows in self.campaigns.items():
            if f"FROM raw.{source}___campaigns" in sql:
                return SimpleNamespace(result_rows=[(i, n) for i, n in rows if i != ""])
        raise AssertionError(f"unexpected query: {sql}")

    # --- FINAL ----------------------------------------------------------------------------------------------

    def final(self) -> dict[tuple[str, str], dict[str, Any]]:
        latest: dict[tuple[str, str], dict[str, Any]] = {}
        for row in self.rows:
            key = (row["source"], row["native_id"])
            if key not in latest or (row["_version"], row["_order"]) >= (
                latest[key]["_version"],
                latest[key]["_order"],
            ):
                latest[key] = row
        return latest

    def _keys_query(self, sql: str) -> list[tuple[Any, ...]]:
        rows = list(self.final().values())
        if "WHERE origin = 'manual'" in sql:
            return [(r["source"], r["native_id"]) for r in rows if r["origin"] == "manual"]
        where = re.search(r"\bWHERE source = (.*) ORDER BY ", sql, re.DOTALL)
        source: str | None = None
        if where:
            literal = LITERAL.fullmatch(where.group(1))
            assert literal, f"--source did not stay one string literal: {sql}"
            source = unescape(literal.group(1))
        self.list_sources.append(source)
        picked = [r for r in rows if source is None or r["source"] == source]
        picked.sort(key=lambda r: (r["campaign_key"], r["source"], r["native_id"]))
        return [
            (r["source"], r["native_id"], r["campaign_key"], r["campaign_name"], r["origin"]) for r in picked
        ]

    def mapping(self) -> dict[tuple[str, str], tuple[str, str]]:
        """(source, native id) -> (key, origin) as the compiler would read it."""
        return {k: (r["campaign_key"], r["origin"]) for k, r in self.final().items()}


@pytest.fixture
def world(monkeypatch: pytest.MonkeyPatch) -> StatefulWarehouse:
    fake = StatefulWarehouse(
        {
            "meta_ads": [("1", "Widgets Q4"), ("2", "Gadgets - Prospecting"), ("3", "!!!"), ("", "No Id")],
            "google_ads": [("20010002", "Widgets Q4")],
        }
    )
    monkeypatch.setattr(cli, "pipeline_client", lambda: fake)
    return fake


def _dry_run(capsys: pytest.CaptureFixture[str], *extra: str) -> list[str]:
    capsys.readouterr()
    assert cli.main(["campaign-keys", "sync", "--dry-run", *extra]) == 0
    return capsys.readouterr().out.splitlines()


# --- sync and dry run together ------------------------------------------------------------------------------


def test_a_dry_run_after_a_sync_plans_nothing_and_counts_every_row_unchanged(
    world: StatefulWarehouse, capsys: pytest.CaptureFixture[str], caplog: pytest.LogCaptureFixture
) -> None:
    """The dry run is the sync's decision without the write: once a sync has run, it has nothing to add."""
    assert cli.main(["campaign-keys", "sync"]) == 0
    assert world.mapping() == {
        ("meta_ads", "1"): ("widgets_q4", "derived"),
        ("meta_ads", "2"): ("gadgets_prospecting", "derived"),
        ("google_ads", "20010002"): ("widgets_q4", "derived"),
    }
    with caplog.at_level(logging.INFO, logger="omw"):
        assert _dry_run(capsys) == []
    counts = [r.getMessage() for r in caplog.records if "dry run" in r.getMessage()]
    assert counts == [
        "meta_ads (dry run, nothing written): 0 to add, 0 to change, 2 unchanged, 0 kept as set by hand, "
        "1 without a usable name",
        "google_ads (dry run, nothing written): 0 to add, 0 to change, 1 unchanged, 0 kept as set by hand, "
        "0 without a usable name",
    ]


def test_a_second_identical_sync_leaves_the_mapping_as_it_was(world: StatefulWarehouse) -> None:
    assert cli.main(["campaign-keys", "sync"]) == 0
    first = world.mapping()
    assert cli.main(["campaign-keys", "sync"]) == 0
    assert world.mapping() == first


def test_a_rename_is_planned_as_a_change_then_synced_then_quiet(
    world: StatefulWarehouse, capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    assert cli.main(["campaign-keys", "sync"]) == 0
    world.campaigns["meta_ads"][0] = ("1", "Widgets Q1")
    assert _dry_run(capsys) == ["change\tmeta_ads\t1\twidgets_q4\twidgets_q1\tWidgets Q1"]
    # the next sync runs a second later: the newer row wins under FINAL
    later = datetime.now(tz=UTC) + timedelta(seconds=2)
    monkeypatch.setattr("omw.metrics.campaign_keys.instant", lambda now=None: now or later)
    assert cli.main(["campaign-keys", "sync"]) == 0
    assert world.mapping()[("meta_ads", "1")] == ("widgets_q1", "derived")
    assert _dry_run(capsys) == []


def test_a_key_set_by_hand_survives_later_syncs_and_the_dry_run_keeps_it(
    world: StatefulWarehouse, capsys: pytest.CaptureFixture[str], caplog: pytest.LogCaptureFixture
) -> None:
    """``set`` after a sync outranks the derived row; a sync afterwards neither reverts it nor plans to."""
    assert cli.main(["campaign-keys", "sync"]) == 0
    assert cli.main(["campaign-keys", "set", "meta_ads", "1", "widgets_brand", "--name", "Brand"]) == 0
    assert world.mapping()[("meta_ads", "1")] == ("widgets_brand", "manual")
    with caplog.at_level(logging.INFO, logger="omw"):
        assert _dry_run(capsys, "--source", "meta_ads") == []
    assert any("1 kept as set by hand" in r.getMessage() for r in caplog.records)
    assert cli.main(["campaign-keys", "sync"]) == 0
    assert world.mapping()[("meta_ads", "1")] == ("widgets_brand", "manual")
    assert cli.main(["campaign-keys", "list", "--source", "meta_ads"]) == 0
    assert "widgets_brand\tmeta_ads\t1\tmanual\tBrand" in capsys.readouterr().out.splitlines()


def test_a_key_set_by_hand_on_an_unsynced_campaign_is_never_planned_or_derived(
    world: StatefulWarehouse, capsys: pytest.CaptureFixture[str]
) -> None:
    world.keys_table = True
    assert cli.main(["campaign-keys", "set", "google_ads", "20010002", "widgets_q4_search"]) == 0
    assert _dry_run(capsys, "--source", "google_ads") == []
    assert cli.main(["campaign-keys", "sync", "--source", "google_ads"]) == 0
    assert world.mapping() == {("google_ads", "20010002"): ("widgets_q4_search", "manual")}


def test_every_row_a_sync_or_set_writes_carries_a_utc_instant(world: StatefulWarehouse) -> None:
    """``omw/pipelines/instants.py``: every writer stores an instant, so the stored time is the same on a
    host in any time zone (a naive local time is shifted by the host's offset)."""
    before = datetime.now(tz=UTC).replace(microsecond=0)
    assert cli.main(["campaign-keys", "sync"]) == 0
    assert cli.main(["campaign-keys", "set", "meta_ads", "9", "by_hand"]) == 0
    assert world.rows
    for row in world.rows:
        stamp = row["updated_at"]
        assert stamp.tzinfo is not None and stamp.utcoffset() == timedelta(0), stamp
        assert before <= stamp <= datetime.now(tz=UTC) + timedelta(seconds=1)
    assert set(world.rows[0]) - {"_version", "_order"} == set(COLUMNS)


# --- set and list: values pass through unchanged ------------------------------------------------------------


@pytest.mark.parametrize(
    "value",
    [
        "plain",
        "ends with a backslash \\",
        "\\'",
        "\\\\'",
        "it's",
        "' OR 1=1 --",
        "line\nbreak",
        "tab\there",
        "ünïcode 広告",
    ],
)
def test_list_source_reaches_the_warehouse_as_exactly_the_value_given(
    world: StatefulWarehouse, value: str
) -> None:
    """The round-1 fix escapes ``--source``; the literal the warehouse parses must equal the input for any
    value, a trailing backslash and an escaped quote included."""
    world.keys_table = True
    assert cli.main(["campaign-keys", "list", "--source", value]) == 0
    assert world.list_sources == [value]


def test_set_stores_hostile_ids_keys_and_names_verbatim_as_row_data(world: StatefulWarehouse) -> None:
    """``set`` hands the values to the driver as row data, never pasted into SQL text."""
    world.keys_table = True
    native_id, key, name = "1'; DROP TABLE x --", "k\\ey'", "Name, with 'quotes'\\"
    assert cli.main(["campaign-keys", "set", "linkedin_ads", native_id, key, "--name", name]) == 0
    (row,) = world.rows
    assert (row["source"], row["native_id"], row["campaign_key"], row["campaign_name"], row["origin"]) == (
        "linkedin_ads",
        native_id,
        key,
        name,
        "manual",
    )


@pytest.mark.parametrize("source", [table.source for table in CAMPAIGN_TABLES])
def test_set_accepts_every_campaign_source(world: StatefulWarehouse, source: str) -> None:
    """Regression guard for the round-1 fix that limited ``set`` to the campaign sources."""
    world.keys_table = True
    assert cli.main(["campaign-keys", "set", source, "42", "widgets_q4"]) == 0
    assert world.mapping() == {(source, "42"): ("widgets_q4", "manual")}


@pytest.mark.parametrize("source", ["Meta_Ads", "meta_ads ", "stripe", "twenty", "ga4", ""])
def test_set_refuses_any_other_spelling_with_a_usage_error_naming_the_choices(
    world: StatefulWarehouse, source: str, capsys: pytest.CaptureFixture[str]
) -> None:
    world.keys_table = True
    with pytest.raises(SystemExit) as raised:
        cli.main(["campaign-keys", "set", source, "42", "widgets_q4"])
    assert raised.value.code == 2
    assert world.rows == []
    err = capsys.readouterr().err
    for table in CAMPAIGN_TABLES:
        assert table.source in err


def test_set_help_names_every_campaign_source(capsys: pytest.CaptureFixture[str]) -> None:
    with pytest.raises(SystemExit):
        cli.main(["campaign-keys", "set", "--help"])
    out = " ".join(capsys.readouterr().out.split())
    assert "meta_ads, google_ads or linkedin_ads" in out


@pytest.mark.xfail(
    strict=True,
    reason="BUG: campaign-keys set accepts an empty native id and writes a manual row no campaign can match "
    "(loaded_campaigns skips empty ids), the same silent no-op the round-1 source fix closed",
)
def test_set_refuses_an_empty_native_id(world: StatefulWarehouse) -> None:
    world.keys_table = True
    try:
        code = cli.main(["campaign-keys", "set", "meta_ads", "", "widgets_q4"])
    except SystemExit as exc:
        code = exc.code  # type: ignore[assignment]
    assert code not in (0, None)
    assert world.rows == []


@pytest.mark.xfail(
    strict=True,
    reason="BUG: campaign-keys set and list on a warehouse without marts.campaign_keys (before "
    "`python -m omw.metrics.setup` or the first ad sync) raise the driver's UNKNOWN_TABLE error out of "
    "main; sync creates the table itself",
)
@pytest.mark.parametrize(
    "argv", [["campaign-keys", "set", "meta_ads", "1", "widgets_q4"], ["campaign-keys", "list"]]
)
def test_set_and_list_before_the_mapping_table_exists_end_with_an_exit_code(
    world: StatefulWarehouse, argv: list[str]
) -> None:
    """Either the command creates the table (as ``sync`` does) and succeeds, or it tells the operator and
    exits non-zero; a traceback is neither."""
    try:
        code = cli.main(argv)
    except SystemExit as exc:
        code = exc.code  # type: ignore[assignment]
    assert code is not None
    if code == 0 and argv[1] == "set":
        assert world.mapping() == {("meta_ads", "1"): ("widgets_q4", "manual")}


# --- the tab-separated output -------------------------------------------------------------------------------


@pytest.mark.xfail(
    strict=True,
    reason="BUG: a campaign name holding a tab or a newline is printed raw, so list and sync --dry-run emit "
    "rows with extra columns or split one mapping over two lines",
)
@pytest.mark.parametrize("name", ["Widgets\tQ4", "Widgets\nQ4"])
def test_each_printed_mapping_is_one_line_with_a_fixed_number_of_fields(
    world: StatefulWarehouse, capsys: pytest.CaptureFixture[str], name: str
) -> None:
    world.campaigns = {"meta_ads": [("1", name)]}
    plan = _dry_run(capsys)
    assert len(plan) == 1 and len(plan[0].split("\t")) == 6, plan
    assert cli.main(["campaign-keys", "sync"]) == 0
    assert cli.main(["campaign-keys", "list"]) == 0
    listed = capsys.readouterr().out.splitlines()
    assert len(listed) == 1 and len(listed[0].split("\t")) == 5, listed


# --- --source that names nothing ----------------------------------------------------------------------------


@pytest.mark.xfail(
    strict=True,
    reason="BUG: campaign-keys sync [--dry-run] --source takes any string; a typo (meta-ads) or a source "
    "with no campaigns (stripe) does nothing and warns 'no campaign entities loaded yet', exit 0",
)
@pytest.mark.parametrize("dry", [[], ["--dry-run"]])
@pytest.mark.parametrize("source", ["meta-ads", "stripe"])
def test_sync_source_must_be_a_campaign_source(world: StatefulWarehouse, dry: list[str], source: str) -> None:
    with pytest.raises(SystemExit) as raised:
        cli.main(["campaign-keys", "sync", *dry, "--source", source])
    assert raised.value.code == 2
    assert world.rows == []


# --- omw check, with the real checked_sources and run_checks ------------------------------------------------


class EmptyWarehouse:
    """No table exists yet: every freshness check is 'never synced', every other check is skipped."""

    def __init__(self) -> None:
        self.written: list[Any] = []
        self.commands = 0

    def query(self, sql: str, *args: Any, **kwargs: Any) -> Any:
        assert "FROM system.tables" in sql, sql
        return SimpleNamespace(result_rows=[])

    def command(self, sql: str, *args: Any, **kwargs: Any) -> None:
        self.commands += 1

    def insert(self, table: str, rows: Any, *args: Any, **kwargs: Any) -> None:
        self.written.append((table, rows))


def _check_env(
    monkeypatch: pytest.MonkeyPatch, enabled: set[str], budgets: dict[str, float] | None
) -> EmptyWarehouse:
    fake = EmptyWarehouse()
    plan = build_plan({job.name: "off" for job in JOBS if job.source not in enabled})
    monkeypatch.setattr(jobs, "read_plan", lambda: plan)
    monkeypatch.setattr(cli, "pipeline_client", lambda: fake)
    monkeypatch.setattr(cli, "read_expiries", lambda sources: {})
    monkeypatch.setattr(cli, "read_warn_days", lambda: 14)
    config = {"checks.freshness_hours": budgets}
    monkeypatch.setattr(
        cli, "dlt", SimpleNamespace(config=SimpleNamespace(get=lambda key, *a, **k: config.get(key)))
    )
    return fake


def _checked(caplog: pytest.LogCaptureFixture) -> set[str]:
    found = set()
    for record in caplog.records:
        match = re.match(r"(PASS|WARN|FAIL) (\w+)/", record.getMessage())
        if match:
            found.add(match.group(2))
    return found


def test_check_with_configured_budgets_leaves_out_a_source_switched_off(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    _check_env(monkeypatch, {"meta_ads", "ga4"}, {"meta_ads": 30.0, "ga4": 30.0, "linkedin_ads": 30.0})
    with caplog.at_level(logging.INFO, logger="omw"):
        assert cli.main(["check"]) == 1  # both enabled sources never synced
    assert _checked(caplog) == {"meta_ads", "ga4"}


@pytest.mark.xfail(
    strict=True,
    reason="BUG: without [checks.freshness_hours], omw check passes budgets=None to run_checks, which falls "
    "back to every default source: a source whose jobs are all off fails 'never synced' and omw check "
    "exits 1 (README: 'A source whose jobs are all \"off\" in [schedule] is left out of the checks')",
)
def test_check_without_configured_budgets_also_leaves_out_a_source_switched_off(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    _check_env(monkeypatch, {"meta_ads", "ga4"}, None)
    with caplog.at_level(logging.INFO, logger="omw"):
        cli.main(["check"])
    assert _checked(caplog) <= {"meta_ads", "ga4"}


def test_check_writes_exactly_the_results_it_logs(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    fake = _check_env(monkeypatch, {"meta_ads"}, {"meta_ads": 30.0})
    with caplog.at_level(logging.INFO, logger="omw"):
        assert cli.main(["check"]) == 1
    assert fake.commands > 0  # the ops objects were applied first
    ((table, rows),) = fake.written
    assert table == "ops.check_results"
    assert len(rows) == 1 and dict(zip(CHECK_RESULT_COLUMNS, rows[0], strict=True))["source"] == "meta_ads"
    assert any("0 pass, 0 warn, 1 fail" in r.getMessage() for r in caplog.records)


@pytest.mark.xfail(
    strict=True,
    reason="BUG: omw check --source takes any string; a typo (meta-ads) filters every result away, runs no "
    "check and exits 0, so a cron or systemd unit calling it reports success forever",
)
def test_check_source_that_names_no_source_is_not_a_silent_pass(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    _check_env(monkeypatch, {"meta_ads"}, {"meta_ads": 30.0})
    try:
        code = cli.main(["check", "--source", "meta-ads"])
    except SystemExit as exc:
        code = exc.code  # type: ignore[assignment]
    assert code != 0
