"""The deploy shell scripts run for real, against stubs: no Docker, no ClickHouse, no network.

``00_omw_bootstrap.sh`` pipes each ``sql/00_*.sql`` into ``clickhouse-client``; a stub on ``PATH`` records
what it would have sent. ``require-env.sh`` and ``profiles-env.sh`` only read and write files.
"""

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


def _stub_client(tmp_path: Path) -> tuple[Path, Path]:
    """A ``clickhouse-client`` that appends its stdin to a log, one block per call."""
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    log = tmp_path / "client.log"
    stub = bin_dir / "clickhouse-client"
    stub.write_text(f'#!/bin/bash\necho "{SEPARATOR} $*" >> "$OMW_STUB_LOG"\ncat >> "$OMW_STUB_LOG"\n')
    stub.chmod(0o755)
    return bin_dir, log


def _bootstrap(
    tmp_path: Path, sql_dir: Path = REPO / "sql", **env: str
) -> tuple[subprocess.CompletedProcess[str], list[str]]:
    bin_dir, log = _stub_client(tmp_path)
    base = {
        "PATH": f"{bin_dir}{os.pathsep}/usr/bin{os.pathsep}/bin",
        "HOME": str(tmp_path),
        "OMW_STUB_LOG": str(log),
        "OMW_SQL_DIR": str(sql_dir),
        "OMW_PIPELINE_PASSWORD": "pipeline-secret",
        "OMW_AGENT_PASSWORD": "agent-secret",
    }
    base.update(env)
    base = {key: value for key, value in base.items() if value != "<unset>"}
    done = subprocess.run(  # noqa: S603 - our own script
        ["bash", str(BOOTSTRAP)], env=base, capture_output=True, text=True, timeout=30, check=False
    )
    calls = log.read_text().split(SEPARATOR)[1:] if log.exists() else []
    return done, calls


# --- 00_omw_bootstrap.sh ------------------------------------------------------------------------------


def test_bootstrap_applies_the_five_files_in_order_and_nothing_else(tmp_path: Path) -> None:
    done, calls = _bootstrap(tmp_path)
    assert done.returncode == 0, done.stderr
    applied = re.findall(r"applying \S+/(\S+\.sql)", done.stdout)
    assert applied == [
        "00_01_databases.sql",
        "00_02_users.sql",
        "00_03_profile_agent.sql",
        "00_04_quota_agent.sql",
        "00_05_grants.sql",
    ]
    assert len(calls) == 5
    assert "CREATE DATABASE IF NOT EXISTS raw" in calls[0]
    assert "GRANT SELECT ON marts.* TO agent;" in calls[4]
    assert not any("CREATE OR REPLACE VIEW" in call for call in calls)  # the marts files are not bootstrap
    assert all("--multiquery" in call.splitlines()[0] for call in calls)


def test_bootstrap_substitutes_every_placeholder(tmp_path: Path) -> None:
    done, calls = _bootstrap(tmp_path)
    assert done.returncode == 0, done.stderr
    sent = "".join(calls)
    assert "__OMW_" not in sent  # no placeholder reaches the server
    assert sent.count("BY 'pipeline-secret'") == 2 and sent.count("BY 'agent-secret'") == 2


@pytest.mark.parametrize("missing", ["OMW_PIPELINE_PASSWORD", "OMW_AGENT_PASSWORD"])
@pytest.mark.parametrize("value", ["<unset>", ""])
def test_bootstrap_refuses_without_a_password_and_sends_nothing(
    tmp_path: Path, missing: str, value: str
) -> None:
    done, calls = _bootstrap(tmp_path, **{missing: value})
    assert done.returncode != 0
    assert missing in done.stderr
    assert calls == []


def test_bootstrap_fails_when_the_sql_directory_has_no_bootstrap_files(tmp_path: Path) -> None:
    empty = tmp_path / "sql"
    empty.mkdir()
    (empty / "10_not_bootstrap.sql").write_text("CREATE OR REPLACE VIEW marts.x AS SELECT 1;\n")
    done, calls = _bootstrap(tmp_path, sql_dir=empty)
    assert done.returncode == 1
    assert "no " in done.stderr and "00_*.sql" in done.stderr
    assert calls == []


def test_bootstrap_stops_at_the_first_file_the_server_rejects(tmp_path: Path) -> None:
    """``set -euo pipefail``: a failed file must not let later ones (grants on a user that was never
    created) run."""
    bin_dir, log = _stub_client(tmp_path)
    failing = bin_dir / "clickhouse-client"
    failing.write_text(
        f'#!/bin/bash\necho "{SEPARATOR}" >> "$OMW_STUB_LOG"\ncat >> "$OMW_STUB_LOG"\n'
        'grep -q "CREATE USER" "$OMW_STUB_LOG" && exit 70\nexit 0\n'
    )
    env = {
        "PATH": f"{bin_dir}{os.pathsep}/usr/bin{os.pathsep}/bin",
        "HOME": str(tmp_path),
        "OMW_STUB_LOG": str(log),
        "OMW_SQL_DIR": str(REPO / "sql"),
        "OMW_PIPELINE_PASSWORD": "p",
        "OMW_AGENT_PASSWORD": "a",
    }
    done = subprocess.run(  # noqa: S603 - our own script
        ["bash", str(BOOTSTRAP)], env=env, capture_output=True, text=True, timeout=30, check=False
    )
    assert done.returncode != 0
    assert "omw bootstrap: done" not in done.stdout
    sent = log.read_text()
    assert "CREATE USER" in sent and "SETTINGS PROFILE" not in sent and "GRANT" not in sent


_SED_BUG = pytest.mark.xfail(
    strict=True, reason="BUG: bootstrap substitutes passwords with sed; & | \\ in a password are mangled"
)


@pytest.mark.parametrize(
    "password",
    [
        "plain-Secret-123",
        "with/slash",
        pytest.param("with&ampersand", marks=_SED_BUG, id="ampersand"),
        pytest.param("with|pipe", marks=_SED_BUG, id="pipe"),
        pytest.param("with\\backslash", marks=_SED_BUG, id="backslash"),
    ],
)
def test_bootstrap_sets_the_password_exactly_as_given(tmp_path: Path, password: str) -> None:
    """The same ``OMW_PIPELINE_PASSWORD`` is handed to the scheduler and dlt by compose; the server must get
    that exact value, or the pipeline cannot log in. ``&`` turns into the placeholder text, ``|`` ends the
    sed expression, a backslash escapes the next character."""
    done, calls = _bootstrap(tmp_path, OMW_PIPELINE_PASSWORD=password)
    assert done.returncode == 0, done.stderr
    users = calls[1]
    for statement in ("CREATE USER IF NOT EXISTS pipeline", "ALTER USER pipeline"):
        line = next(line for line in users.splitlines() if line.startswith(statement))
        literal = re.search(r"BY '((?:[^'\\]|\\.)*)';", line)
        assert literal, line
        assert re.sub(r"\\(.)", r"\1", literal.group(1)) == password, line


@pytest.mark.xfail(
    strict=True, reason="BUG: bootstrap pastes the password into a SQL literal without escaping '"
)
def test_bootstrap_escapes_a_quote_in_a_password_or_refuses_it(tmp_path: Path) -> None:
    """A ``'`` in the password must reach the server escaped (``\\'``), or the script must refuse before
    sending anything; pasted as is, it ends the literal and the rest of the value becomes SQL."""
    password = "x' SETTINGS readonly = 0 --"
    done, calls = _bootstrap(tmp_path, OMW_AGENT_PASSWORD=password)
    if done.returncode != 0:
        assert calls == []
        return
    users = calls[1]
    for line in users.splitlines():
        if line.startswith(("CREATE USER IF NOT EXISTS agent", "ALTER USER agent")):
            literal = re.fullmatch(r".* BY '((?:[^'\\]|\\.)*)';", line)
            assert literal, line
            assert re.sub(r"\\(.)", r"\1", literal.group(1)) == password


# --- require-env.sh -----------------------------------------------------------------------------------


def _require(env_file: Path, *names: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(  # noqa: S603 - our own script
        ["bash", str(REQUIRE_ENV), str(env_file), *names],
        env={"PATH": f"/usr/bin{os.pathsep}/bin"},
        capture_output=True,
        text=True,
        timeout=30,
        check=False,
    )


def test_require_env_fails_on_a_missing_file(tmp_path: Path) -> None:
    done = _require(tmp_path / ".env", "A")
    assert done.returncode == 1 and "not found" in done.stderr


def test_require_env_passes_when_every_name_has_a_value(tmp_path: Path) -> None:
    env = tmp_path / ".env"
    env.write_text("A=1\nB=\"two\"\nC='three'\n")
    assert _require(env, "A", "B", "C").returncode == 0
    assert _require(env).returncode == 0  # nothing required


@pytest.mark.parametrize(
    ("content", "why"),
    [
        ("A=\n", "empty"),
        ('A=""\n', "quoted empty"),
        ("A=''\n", "single-quoted empty"),
        ("A=1\nA=\n", "a later empty line overrides the earlier value"),
        ("# A=1\n", "commented out"),
        ("A_OLD=1\nOLD_A=1\n", "another name that contains A"),
        ("", "absent"),
    ],
)
def test_require_env_reports_a_name_without_a_value(tmp_path: Path, content: str, why: str) -> None:
    env = tmp_path / ".env"
    env.write_text(content + "B=ok\n")
    done = _require(env, "A", "B")
    assert done.returncode == 1, why
    assert done.stderr.strip().endswith("first: A"), (why, done.stderr)


def test_require_env_lists_every_missing_name_at_once(tmp_path: Path) -> None:
    env = tmp_path / ".env"
    env.write_text("A=\nB=ok\nC=\n")
    done = _require(env, "A", "B", "C", "D")
    assert done.returncode == 1
    assert done.stderr.strip().endswith("first: A C D")


# --- profiles-env.sh + require-env.sh -----------------------------------------------------------------


@pytest.mark.skipif(shutil.which("openssl") is None, reason="needs openssl")
def test_profiles_env_writes_secrets_that_satisfy_the_makefile_requirements(tmp_path: Path) -> None:
    """The CI path: ``profiles-env.sh .env`` then the Makefile's ``require-env.sh`` for chat and observability
    must pass; every key keeps exactly one line, and the two runs never share a secret."""
    makefile = (REPO / "Makefile").read_text()
    required: list[str] = []
    for variable in ("CHAT_SECRETS", "OBS_SECRETS"):
        block = re.search(rf"^{variable}\s*:=\s*((?:.*\\\n)*.*)$", makefile, re.MULTILINE)
        assert block, variable
        required += block.group(1).replace("\\\n", " ").split()
    assert required

    def write(target: Path) -> dict[str, str]:
        done = subprocess.run(  # noqa: S603 - our own script
            ["bash", str(PROFILES_ENV), str(target)],
            env={"PATH": os.environ.get("PATH", "/usr/bin:/bin"), "HOME": str(tmp_path)},
            capture_output=True,
            text=True,
            timeout=30,
            check=False,
        )
        assert done.returncode == 0, done.stderr
        lines = [line for line in target.read_text().splitlines() if re.match(r"^\w+=", line)]
        keys = [line.split("=", 1)[0] for line in lines]
        assert len(keys) == len(set(keys)), "a key was appended twice"
        return dict(line.split("=", 1) for line in lines)

    first, second = write(tmp_path / "a.env"), write(tmp_path / "b.env")
    assert _require(tmp_path / "a.env", *required).returncode == 0
    for name in required:
        assert first[name] and first[name] != second[name], name
    assert re.fullmatch(r"[0-9a-f]{64}", first["LIBRECHAT_CREDS_KEY"])  # 32 bytes, hex
    assert re.fullmatch(r"[0-9a-f]{32}", first["LIBRECHAT_CREDS_IV"])  # 16 bytes, hex
    assert not list(tmp_path.glob("*.bak"))  # sed -i.bak leaves nothing behind
