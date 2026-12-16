"""The deploy shell scripts, round 2: the round-1 password fix against hostile values it did not try, a second
identical bootstrap, how the client is invoked, and ``profiles-env.sh`` on a file that already exists.
Everything runs against stubs: no Docker, no ClickHouse, no network."""

from __future__ import annotations

import os
import re
import shutil
import subprocess
from pathlib import Path

import pytest

REPO = Path(__file__).resolve().parents[3]
BOOTSTRAP = REPO / "deploy/clickhouse/initdb/00_omw_bootstrap.sh"
REQUIRE_ENV = REPO / "deploy/require-env.sh"
PROFILES_ENV = REPO / "deploy/profiles-env.sh"
SEPARATOR = "-- ==== stub call ===="

pytestmark = pytest.mark.skipif(shutil.which("bash") is None, reason="needs bash")


def _bootstrap(
    tmp_path: Path, sql_dir: Path = REPO / "sql", **env: str
) -> tuple[subprocess.CompletedProcess[str], list[str], list[list[str]]]:
    """Run the bootstrap with a ``clickhouse-client`` stub; returns the result, the SQL of each call and the
    arguments of each call (one per line, so an argument with a space stays whole)."""
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir(exist_ok=True)
    log, argv_log = tmp_path / "client.log", tmp_path / "argv.log"
    for path in (log, argv_log):
        path.unlink(missing_ok=True)
    stub = bin_dir / "clickhouse-client"
    stub.write_text(
        "#!/bin/bash\n"
        f'echo "{SEPARATOR}" >> "$OMW_STUB_LOG"\n'
        'cat >> "$OMW_STUB_LOG"\n'
        'printf "%s\\x1f" "$@" >> "$OMW_STUB_ARGV"; printf "\\x1e" >> "$OMW_STUB_ARGV"\n'
    )
    stub.chmod(0o755)
    base = {
        "PATH": f"{bin_dir}{os.pathsep}/usr/bin{os.pathsep}/bin",
        "HOME": str(tmp_path),
        "OMW_STUB_LOG": str(log),
        "OMW_STUB_ARGV": str(argv_log),
        "OMW_SQL_DIR": str(sql_dir),
        "OMW_PIPELINE_PASSWORD": "pipeline-secret",
        "OMW_AGENT_PASSWORD": "agent-secret",
    }
    base.update(env)
    done = subprocess.run(  # noqa: S603 - our own script
        ["bash", str(BOOTSTRAP)], env=base, capture_output=True, text=True, timeout=30, check=False
    )
    calls = log.read_text().split(SEPARATOR)[1:] if log.exists() else []
    argvs = (
        [call.split("\x1f")[:-1] for call in argv_log.read_text().split("\x1e")[:-1]]
        if argv_log.exists()
        else []
    )
    return done, calls, argvs


def _passwords(sql: str, user: str) -> list[str]:
    """The value of every ``BY '...'`` literal set for ``user``, unescaped."""
    found = re.findall(
        rf"^(?:CREATE USER IF NOT EXISTS|ALTER USER) {user} IDENTIFIED WITH \w+ BY '((?:[^'\\]|\\.)*)';$",
        sql,
        re.MULTILINE | re.DOTALL,
    )
    return [re.sub(r"\\(.)", r"\1", value, flags=re.DOTALL) for value in found]


# --- the round-1 password fix, against more values ----------------------------------------------------------


@pytest.mark.parametrize(
    "password",
    [
        pytest.param("$(touch PWNED)`touch PWNED2`${HOME}", id="shell-expansion"),
        pytest.param("*?[a-z]", id="glob"),
        pytest.param("a\\'b", id="backslash-quote"),
        pytest.param("ends-in-backslash\\", id="trailing-backslash"),
        pytest.param("  spaced  out  ", id="spaces"),
        pytest.param("tab\there", id="tab"),
        pytest.param("ünïcode-密码", id="unicode"),
        pytest.param("x" * 4096, id="long"),
        pytest.param("&&\\1\\0%s", id="replacement-syntax"),
    ],
)
def test_bootstrap_sets_both_passwords_exactly_and_runs_nothing_in_them(
    tmp_path: Path, password: str
) -> None:
    done, calls, _ = _bootstrap(tmp_path, OMW_PIPELINE_PASSWORD=password, OMW_AGENT_PASSWORD=password[::-1])
    assert done.returncode == 0, done.stderr
    sql = "".join(calls)
    assert _passwords(sql, "pipeline") == [password, password]
    assert _passwords(sql, "agent") == [password[::-1], password[::-1]]
    assert not list(tmp_path.glob("PWNED*")) and not list(Path.cwd().glob("PWNED*"))


@pytest.mark.xfail(
    strict=True,
    reason="BUG: the bootstrap substitutes the pipeline password first and then replaces "
    "__OMW_AGENT_PASSWORD__ everywhere, so a pipeline password that holds that text gets the agent "
    "password spliced into it",
)
def test_a_password_that_holds_the_other_placeholder_is_kept_as_given(tmp_path: Path) -> None:
    password = "p__OMW_AGENT_PASSWORD__q"
    done, calls, _ = _bootstrap(tmp_path, OMW_PIPELINE_PASSWORD=password, OMW_AGENT_PASSWORD="AG")
    assert done.returncode == 0, done.stderr
    assert _passwords("".join(calls), "pipeline") == [password, password]


@pytest.mark.xfail(
    strict=True,
    reason="BUG: sql_string runs in a command substitution, which strips trailing newlines: a password "
    "ending in a newline reaches the server shortened, and one made only of newlines passes the non-empty "
    "check and becomes an empty password",
)
@pytest.mark.parametrize("password", ["secret\n", "\n\n"], ids=["trailing-newline", "only-newlines"])
def test_a_password_ending_in_a_newline_is_set_exactly_or_refused(tmp_path: Path, password: str) -> None:
    done, calls, _ = _bootstrap(tmp_path, OMW_AGENT_PASSWORD=password)
    if done.returncode != 0:
        assert calls == []
        return
    assert _passwords("".join(calls), "agent") == [password, password]


# --- a second run, and how the client is called -----------------------------------------------------------


def test_a_second_bootstrap_sends_exactly_what_the_first_sent(tmp_path: Path) -> None:
    """``make bootstrap`` re-applies the files to a live server: the same input must give the same SQL."""
    first_dir, second_dir = tmp_path / "one", tmp_path / "two"
    first_dir.mkdir()
    second_dir.mkdir()
    done1, first, _ = _bootstrap(first_dir)
    done2, second, _ = _bootstrap(second_dir)
    assert done1.returncode == done2.returncode == 0
    assert first == second and len(first) == 5


def test_the_client_gets_host_user_and_password_as_whole_arguments(tmp_path: Path) -> None:
    done, _, argvs = _bootstrap(
        tmp_path,
        OMW_BOOTSTRAP_HOST="clickhouse.invalid",
        CLICKHOUSE_USER="admin user",
        CLICKHOUSE_PASSWORD="pa ss 'word' $HOME",
    )
    assert done.returncode == 0, done.stderr
    assert len(argvs) == 5
    for argv in argvs:
        assert argv == [
            "--multiquery",
            "--host",
            "clickhouse.invalid",
            "--user",
            "admin user",
            "--password",
            "pa ss 'word' $HOME",
        ]


def test_the_client_defaults_to_the_local_default_user_with_an_empty_password(tmp_path: Path) -> None:
    done, _, argvs = _bootstrap(tmp_path)
    assert done.returncode == 0, done.stderr
    assert argvs[0] == ["--multiquery", "--host", "127.0.0.1", "--user", "default", "--password", ""]


def test_a_sql_directory_with_spaces_and_glob_characters_in_its_path(tmp_path: Path) -> None:
    odd = tmp_path / "my sql [v1] *"
    odd.mkdir()
    for source in sorted((REPO / "sql").glob("00_*.sql")):
        (odd / source.name).write_text(source.read_text())
    (odd / "00_99_stray.sql.bak").write_text("DROP DATABASE raw;\n")  # not a .sql file: never applied
    (odd / "10_marts.sql").write_text("DROP DATABASE marts;\n")  # not a bootstrap file
    done, calls, _ = _bootstrap(tmp_path, sql_dir=odd)
    assert done.returncode == 0, done.stderr
    assert len(calls) == 5
    assert "DROP" not in "".join(calls)


def test_a_bootstrap_file_without_a_final_newline_is_sent_whole(tmp_path: Path) -> None:
    sql_dir = tmp_path / "sql"
    sql_dir.mkdir()
    (sql_dir / "00_01_only.sql").write_text(
        "CREATE USER IF NOT EXISTS agent IDENTIFIED WITH sha256_password BY '__OMW_AGENT_PASSWORD__';"
    )
    done, calls, _ = _bootstrap(tmp_path, sql_dir=sql_dir)
    assert done.returncode == 0, done.stderr
    assert calls == ["\nCREATE USER IF NOT EXISTS agent IDENTIFIED WITH sha256_password BY 'agent-secret';"]


# --- require-env.sh -------------------------------------------------------------------------------------


def _require(env_file: Path, *names: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(  # noqa: S603 - our own script
        ["bash", str(REQUIRE_ENV), str(env_file), *names],
        env={"PATH": f"/usr/bin{os.pathsep}/bin"},
        capture_output=True,
        text=True,
        timeout=30,
        check=False,
    )


@pytest.mark.parametrize(
    "line",
    [
        "A=abc==",  # base64 padding: the value holds '='
        "A=x=y=z",
        'A="quoted value with spaces"',
        "A=0",
        "A=-",
    ],
)
def test_require_env_accepts_any_non_empty_value(tmp_path: Path, line: str) -> None:
    env = tmp_path / ".env"
    env.write_text(line + "\n")
    assert _require(env, "A").returncode == 0


def test_require_env_reads_a_path_with_spaces(tmp_path: Path) -> None:
    env = tmp_path / "my env" / ".env"
    env.parent.mkdir()
    env.write_text("A=1\n")
    assert _require(env, "A").returncode == 0
    env.write_text("A=\n")
    assert _require(env, "A").returncode == 1


# --- profiles-env.sh ------------------------------------------------------------------------------------

needs_openssl = pytest.mark.skipif(shutil.which("openssl") is None, reason="needs openssl")


def _profiles_env(target: Path, cwd: Path) -> subprocess.CompletedProcess[str]:
    return subprocess.run(  # noqa: S603 - our own script
        ["bash", str(PROFILES_ENV), str(target)],
        env={"PATH": os.environ.get("PATH", "/usr/bin:/bin"), "HOME": str(cwd)},
        cwd=cwd,
        capture_output=True,
        text=True,
        timeout=30,
        check=False,
    )


def _keys(path: Path) -> dict[str, str]:
    return dict(line.split("=", 1) for line in path.read_text().splitlines() if re.match(r"^\w+=", line))


@needs_openssl
def test_profiles_env_keeps_every_other_key_at_its_example_value(tmp_path: Path) -> None:
    target = tmp_path / "with space" / ".env"
    target.parent.mkdir()
    done = _profiles_env(target, tmp_path)
    assert done.returncode == 0, done.stderr
    example, written = _keys(REPO / ".env.example"), _keys(target)
    changed = {name for name in written if written[name] != example.get(name)}
    assert changed and all(name.startswith(("LIBRECHAT_", "LANGFUSE_")) for name in changed), changed
    assert set(example) <= set(written)
    for name in changed:
        assert re.fullmatch(r"[0-9a-f]+", written[name]), name


@needs_openssl
@pytest.mark.xfail(
    strict=True,
    reason="BUG: profiles-env.sh starts by copying .env.example over the target, so running it on an "
    "existing .env (README: 'first boot: fills the LIBRECHAT_* and LANGFUSE_* secrets') resets every "
    "other key, the OMW passwords and API keys included, to the example values",
)
def test_profiles_env_on_an_existing_env_keeps_the_values_already_set(tmp_path: Path) -> None:
    target = tmp_path / ".env"
    target.write_text(
        (REPO / ".env.example")
        .read_text()
        .replace("OMW_PIPELINE_PASSWORD=pipeline-dev-password", "OMW_PIPELINE_PASSWORD=kept-pipeline")
        .replace("ANTHROPIC_API_KEY=", "ANTHROPIC_API_KEY=kept-key")
    )
    done = _profiles_env(target, tmp_path)
    if done.returncode != 0:  # refusing to touch an existing file is fine too
        assert "kept-pipeline" in target.read_text()
        return
    written = _keys(target)
    assert written["OMW_PIPELINE_PASSWORD"] == "kept-pipeline"
    assert written["ANTHROPIC_API_KEY"] == "kept-key"
    assert written["LANGFUSE_SALT"]
