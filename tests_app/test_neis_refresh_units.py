"""deploy/systemd/dask-neis-refresh.{service,timer}.in and deploy/neis.env.example.

The units are templates (`@DASK_USER@`, `@DASK_GROUP@`). These tests pin the contract the
operations procedure relies on and, where `systemd-analyze` exists, have systemd itself
parse the rendered files. Nothing here installs, starts or contacts anything.
"""

from __future__ import annotations

import getpass
import grp
import importlib.util
import os
import re
import shutil
import subprocess
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
SERVICE = (ROOT / "deploy" / "systemd" / "dask-neis-refresh.service.in").read_text(encoding="utf-8")
TIMER = (ROOT / "deploy" / "systemd" / "dask-neis-refresh.timer.in").read_text(encoding="utf-8")
DASK_SERVICE = (ROOT / "deploy" / "systemd" / "dask.service.in").read_text(encoding="utf-8")
ENV_EXAMPLE = (ROOT / "deploy" / "neis.env.example").read_text(encoding="utf-8")
README = (ROOT / "deploy" / "README.md").read_text(encoding="utf-8")
SCRIPT = ROOT / "scripts" / "neis_refresh.py"


def directive(text: str, name: str) -> list[str]:
    return re.findall(rf"^{name}=(.*)$", text, flags=re.MULTILINE)


def one(text: str, name: str) -> str:
    (value,) = directive(text, name)
    return value


def cli_module():
    spec = importlib.util.spec_from_file_location("neis_refresh_units_cli", SCRIPT)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


# ----------------------------------------------------------------------------- service


def test_the_service_is_a_oneshot_run_by_the_existing_service_account() -> None:
    assert one(SERVICE, "Type") == "oneshot"
    assert one(SERVICE, "User") == one(DASK_SERVICE, "User") == "@DASK_USER@"
    assert one(SERVICE, "Group") == one(DASK_SERVICE, "Group") == "@DASK_GROUP@"
    assert directive(SERVICE, "Restart") == [], "a failed refresh waits for the next slot"


def test_the_sandbox_directives_the_task_requires() -> None:
    assert one(SERVICE, "ProtectSystem") == "strict"
    assert one(SERVICE, "ReadWritePaths") == "/var/lib/dask/neis-cache"  # the only writable path
    assert one(SERVICE, "NoNewPrivileges") == "true"
    assert one(SERVICE, "PrivateTmp") == "true"
    assert one(SERVICE, "ProtectHome") == "true"
    assert one(SERVICE, "UMask") == "0077"


def test_the_run_has_a_time_limit_that_covers_the_worst_case_and_no_more() -> None:
    value = one(SERVICE, "TimeoutStartSec")
    assert value.endswith("min")
    minutes = int(value[: -len("min")])
    # 2 datasets x max_pages(30) x timeout(10 s) = 10 minutes of pure timeouts
    assert 10 < minutes <= 30


def test_the_command_uses_the_current_release_and_the_snapshot_path() -> None:
    (exec_start,) = directive(SERVICE, "ExecStart")
    python, script, *args = exec_start.split()
    assert python == "/opt/dask/current/.venv/bin/python"
    assert script == "/opt/dask/current/scripts/neis_refresh.py"
    assert args == ["refresh", "--cache-dir", "/var/lib/dask/neis-cache"]
    assert one(SERVICE, "WorkingDirectory") == "/opt/dask/current"


def test_the_key_comes_from_its_own_file_and_never_from_the_command_line() -> None:
    assert directive(SERVICE, "EnvironmentFile") == ["/etc/dask/neis.env"]  # no "-": missing file fails
    assert "dask.env" not in "\n".join(directive(SERVICE, "EnvironmentFile"))
    assert "EnvironmentFile=/etc/dask/neis.env" not in DASK_SERVICE  # the web service never loads it
    executable = "\n".join(directive(SERVICE, "ExecStart") + directive(SERVICE, "Environment"))
    assert "NEIS_API_KEY" not in executable and "--api-key" not in executable


def test_a_skipped_run_is_a_failed_unit_because_only_exit_0_is_success() -> None:
    module = cli_module()
    assert module.EXIT_LOCKED == 3  # the code itself is unchanged
    assert {module.EXIT_OK, module.EXIT_REFRESH_FAILED, module.EXIT_CONFIG, module.EXIT_LOCKED} == {0, 1, 2, 3}
    # Nothing may reclassify 3 (or any other code) as success, or make systemd retry/ignore it.
    for name in ("SuccessExitStatus", "RestartPreventExitStatus", "RestartForceExitStatus", "Restart"):
        assert directive(SERVICE, name) == [], name
    assert not re.search(r"^\s*SuccessExitStatus\s*=", SERVICE, flags=re.MULTILINE)


def test_the_service_does_not_touch_the_running_web_service() -> None:
    for name in ("Requires", "BindsTo", "PartOf", "Before", "OnSuccess", "ExecStartPost", "ExecStop"):
        assert directive(SERVICE, name) == [], name
    assert "systemctl" not in SERVICE and "restart" not in SERVICE.lower().replace("# restart", "")
    assert not directive(SERVICE, "WantedBy")  # only the timer starts it


# ------------------------------------------------------------------------------- timer


def test_the_timer_runs_at_0600_and_1800_seoul_and_catches_up() -> None:
    assert one(TIMER, "OnCalendar") == "*-*-* 06,18:00:00 Asia/Seoul"
    assert one(TIMER, "Persistent") == "true"
    assert one(TIMER, "Unit") == "dask-neis-refresh.service"
    assert one(TIMER, "WantedBy") == "timers.target"


def test_the_random_delay_is_short() -> None:
    seconds = int(one(TIMER, "RandomizedDelaySec").rstrip("s"))
    assert 0 < seconds <= 600


@pytest.mark.skipif(shutil.which("systemd-analyze") is None, reason="systemd-analyze not installed")
def test_systemd_computes_the_two_daily_slots() -> None:
    done = subprocess.run(
        ["systemd-analyze", "calendar", one(TIMER, "OnCalendar"), "--iterations=4"],
        capture_output=True, text=True, timeout=30, check=False,
    )
    assert done.returncode == 0, done.stderr
    slots = re.findall(r"(?:Next elapse|Iter\. #\d+): \w+ \d{4}-\d\d-\d\d (\d\d:\d\d:\d\d) (\w+)", done.stdout)
    times = [t for t, _ in slots]
    assert len(times) == 4 and set(times) == {"06:00:00", "18:00:00"}
    assert all(a != b for a, b in zip(times, times[1:]))  # strictly alternating
    assert {zone for _, zone in slots} == {"KST"}


# ------------------------------------------------------- systemd parses the rendered files


@pytest.mark.skipif(shutil.which("systemd-analyze") is None, reason="systemd-analyze not installed")
def test_systemd_analyze_verify_accepts_the_rendered_units(tmp_path) -> None:
    user = getpass.getuser()
    group = grp.getgrgid(os.getgid()).gr_name
    substitutions = {
        "@DASK_USER@": user,
        "@DASK_GROUP@": group,
        # the verifier checks that ExecStart's binary exists; the release path only exists on the host
        "/opt/dask/current/.venv/bin/python": sys.executable,
        "WorkingDirectory=/opt/dask/current": f"WorkingDirectory={ROOT}",
    }
    unit_dir = tmp_path / "units"
    unit_dir.mkdir()
    for suffix, text in (("service", SERVICE), ("timer", TIMER)):
        for old, new in substitutions.items():
            text = text.replace(old, new)
        (unit_dir / f"dask-neis-refresh.{suffix}").write_text(text, encoding="utf-8")
    done = subprocess.run(
        ["systemd-analyze", "verify", "dask-neis-refresh.service", "dask-neis-refresh.timer"],
        cwd=unit_dir, capture_output=True, text=True, timeout=60, check=False,
    )
    # Host-wide noise (other units the verifier loads) is not ours; anything naming our units is.
    ours = [ln for ln in (done.stdout + done.stderr).splitlines() if "dask-neis-refresh" in ln]
    assert ours == [], "\n".join(ours)
    assert done.returncode == 0, done.stderr


# ------------------------------------------------------------------------------ env file


def test_the_env_example_holds_no_secret_and_only_neis_settings() -> None:
    active = [ln for ln in ENV_EXAMPLE.splitlines() if ln and not ln.startswith("#")]
    assert active == ["NEIS_API_KEY="], "the example must ship an empty key"
    assert "dask.env" in ENV_EXAMPLE and "NEVER" in ENV_EXAMPLE
    assert not re.search(r"[0-9a-f]{32}", ENV_EXAMPLE)  # NEIS keys are 32 hex characters


def test_dask_env_example_does_not_carry_the_key() -> None:
    assert "NEIS_API_KEY" not in (ROOT / "deploy" / "dask.env.example").read_text(encoding="utf-8")


def test_the_readme_documents_the_procedure_and_the_exit_codes() -> None:
    for needle in (
        "dask-neis-refresh.timer", "/etc/dask/neis.env", "root:<service-group>", "0640",
        "exits `3`", "systemd-analyze verify", ".refresh.lock", "no `dask.service` restart",
        "no** `SuccessExitStatus`", "<redacted>", "There is no `--api-key` option",
    ):
        assert needle in README, needle
