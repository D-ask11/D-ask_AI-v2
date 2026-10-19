"""The independent-verification job (M8-8): its comparison logic, its safety rules, its inputs.

`.github/workflows/postgres-e2e.yml` runs the whole `tests_app` suite against a throwaway
PostgreSQL on a GitHub-hosted machine. What it concludes is decided by
`scripts/ci/compare_junit_baseline.py` and the committed list of known failures, so those are
tested here, as are the properties of the workflow that keep it away from anything operating.
No database and no network is needed.
"""

from __future__ import annotations

import importlib.util
import re
import subprocess
import sys
import textwrap
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
SCRIPT = ROOT / "scripts" / "ci" / "compare_junit_baseline.py"
START = ROOT / "scripts" / "ci" / "start_test_postgres.sh"
WORKFLOW = ROOT / ".github" / "workflows" / "postgres-e2e.yml"
BASELINE = ROOT / ".github" / "ci" / "tests_app-known-failures.txt"

_spec = importlib.util.spec_from_file_location("compare_junit_baseline", SCRIPT)
assert _spec is not None and _spec.loader is not None
compare = importlib.util.module_from_spec(_spec)
sys.modules[_spec.name] = compare
_spec.loader.exec_module(compare)


def junit(tmp_path: Path, cases: list[tuple[str, str, str, str]]) -> Path:
    """cases: (classname, name, outcome, message) with outcome in passed|failure|error|skipped."""
    body = []
    for classname, name, outcome, message in cases:
        inner = "" if outcome == "passed" else f'<{outcome} message="{message}"/>'
        body.append(f'<testcase classname="{classname}" name="{name}">{inner}</testcase>')
    path = tmp_path / "junit.xml"
    path.write_text(f'<testsuites><testsuite name="pytest">{"".join(body)}</testsuite></testsuites>', encoding="utf-8")
    return path


def run(tmp_path: Path, cases, baseline: str = "", *extra: str) -> tuple[int, str]:
    base = tmp_path / "baseline.txt"
    base.write_text(baseline, encoding="utf-8")
    done = subprocess.run(
        [sys.executable, str(SCRIPT), "--junit", str(junit(tmp_path, cases)), "--baseline", str(base), *extra],
        capture_output=True, text=True, timeout=60,
    )
    return done.returncode, done.stdout


# ------------------------------------------------------------- the comparison


def test_node_ids_follow_pytests_spelling() -> None:
    assert compare.node_id("tests_app.test_x", "test_y[a-b]") == ("tests_app/test_x.py::test_y[a-b]", "test_x")
    assert compare.node_id("tests_app.test_x.TestC", "test_y") == ("tests_app/test_x.py::TestC::test_y", "test_x")


def test_a_failure_that_is_not_in_the_baseline_is_a_regression(tmp_path: Path) -> None:
    cases = [("tests_app.test_a", "test_one", "failure", "boom"), ("tests_app.test_a", "test_two", "passed", "")]
    code, out = run(tmp_path, cases)
    assert code == 1 and "Regressions" in out and "tests_app/test_a.py::test_one" in out


def test_an_error_is_a_failure_too(tmp_path: Path) -> None:
    code, out = run(tmp_path, [("tests_app.test_a", "test_one", "error", "fixture failed")])
    assert code == 1 and "Regressions" in out


def test_a_known_failure_is_reported_not_hidden_and_does_not_fail_the_job(tmp_path: Path) -> None:
    baseline = "tests_app/test_a.py::test_one  # defect: why\n"
    code, out = run(tmp_path, [("tests_app.test_a", "test_one", "failure", "boom")], baseline)
    assert code == 0 and "Known failures" in out and "tests_app/test_a.py::test_one" in out
    assert "Regressions" not in out


def test_a_baseline_entry_that_now_passes_is_stale_but_does_not_fail(tmp_path: Path) -> None:
    baseline = "tests_app/test_a.py::test_one  # defect: fixed since\ntests_app/test_a.py::test_gone  # gone\n"
    code, out = run(tmp_path, [("tests_app.test_a", "test_one", "passed", "")], baseline)
    assert code == 0 and "now passing" in out and "no such test in this run" in out


def test_a_skipped_postgres_test_fails_the_job_unless_the_reason_is_allowed(tmp_path: Path) -> None:
    cases = [
        ("tests_app.test_postgres_x", "test_db", "skipped", "DASK_TEST_DATABASE_URL is not set"),
        ("tests_app.test_postgres_y", "test_systemd", "skipped", "no reachable systemd user manager"),
    ]
    allow = ("--must-run", "test_postgres_*", "--allowed-skip", "no reachable systemd user manager")
    code, out = run(tmp_path, cases, "", *allow)
    assert code == 1 and "test_postgres_x.py::test_db" in out and "test_systemd" not in out.split("Known")[0]
    ok, _ = run(tmp_path, cases[1:], "", *allow)
    assert ok == 0


def test_a_must_run_pattern_that_matches_nothing_fails_the_job(tmp_path: Path) -> None:
    code, out = run(tmp_path, [("tests_app.test_a", "test_one", "passed", "")], "", "--must-run", "test_postgres_*")
    assert code == 1 and "matched no test" in out


def test_a_missing_or_empty_report_is_unusable_input_not_success(tmp_path: Path) -> None:
    base = tmp_path / "b.txt"
    base.write_text("", encoding="utf-8")
    absent = str(tmp_path / "none.xml")
    missing = subprocess.run([sys.executable, str(SCRIPT), "--junit", absent, "--baseline", str(base)],
                             capture_output=True, text=True)
    assert missing.returncode != 0 and "cannot read" in (missing.stderr + missing.stdout)
    empty = tmp_path / "empty.xml"
    empty.write_text("<testsuites><testsuite name='pytest'/></testsuites>", encoding="utf-8")
    none = subprocess.run([sys.executable, str(SCRIPT), "--junit", str(empty), "--baseline", str(base)],
                          capture_output=True, text=True)
    assert none.returncode != 0 and "no test cases" in (none.stderr + none.stdout)


# ---------------------------------------------------------------- the baseline file


def _entries() -> list[tuple[str, str]]:
    found = []
    for line in BASELINE.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if line and not line.startswith("#"):
            ident, _, comment = line.partition(" #")
            found.append((ident.strip(), comment.strip()))
    return found


def test_every_baseline_entry_names_an_existing_test_and_gives_a_category() -> None:
    entries = _entries()
    assert entries, "an empty baseline should be a deleted file, not a placeholder"
    assert len({ident for ident, _ in entries}) == len(entries), "duplicate baseline entries"
    for ident, comment in entries:
        path, _, rest = ident.partition("::")
        function = re.split(r"[\[:]", rest.split("::")[-1])[0]
        source = (ROOT / path).read_text(encoding="utf-8")
        assert re.search(rf"def {re.escape(function)}\b", source), f"{ident} names no test"
        assert comment.split(":")[0] in ("defect", "artifact"), f"{ident} has no category"
        assert len(comment) > 30, f"{ident} gives no reason"


def test_the_baseline_never_lists_a_test_that_this_work_added() -> None:
    # The PostgreSQL work must pass without exemption; an entry for it would hide a regression.
    forbidden = ("test_postgres_", "test_admin_recover_turn", "test_recover_turn_runbook",
                 "test_serving_response_delivery", "test_ci_postgres_e2e", "test_conversation_repository_contract")
    for ident, _ in _entries():
        assert not any(name in ident for name in forbidden), f"{ident} is exempted"


# ------------------------------------------------------------- the workflow's safety


def workflow() -> str:
    return WORKFLOW.read_text(encoding="utf-8")


def test_the_workflow_cannot_reach_an_operating_database() -> None:
    text = workflow()
    assert not re.search(r"\b543[23]\b", re.sub(r"#[^\n]*", "", text)), "an operating port appears outside comments"
    assert 'PG_PORT: "54390"' in text
    assert "secrets." not in text, "the job needs no secret"
    assert "DASK_DATABASE_URL" not in text, "that variable selects a store for the service; the suite reads DASK_TEST_*"
    assert "start_test_postgres.sh" in text and "ubuntu:22.04" in text
    assert "services:" not in text, "a service container is not loopback; the suite refuses it"


def test_the_workflow_installs_exactly_what_the_lock_says_and_keeps_the_results() -> None:
    text = workflow()
    assert "uv sync --frozen --extra postgres" in text and "--no-sync" in text
    assert "--junitxml=reports/junit.xml" in text and "reports/pytest.log" in text
    upload = text[text.index("actions/upload-artifact"):]
    assert "path: reports/" in upload
    assert re.search(r"Upload test results and logs\n\s+if: always\(\)", text), "results must be kept on failure too"


def test_the_workflow_does_not_hide_failures() -> None:
    text = workflow()
    stripped = re.sub(r"#[^\n]*", "", text)
    for banned in ("continue-on-error", "--deselect", "--ignore", "xfail", "-k ", "|| true\n          uv run"):
        assert banned not in stripped, f"the workflow contains {banned!r}"
    assert "compare_junit_baseline.py" in text and "pytest.exitcode" in text
    # Only 0 and 1 are acceptable pytest outcomes; a crash is a failure of the job.
    assert '[ "$status" != "0" ] && [ "$status" != "1" ]' in text


def test_the_must_run_modules_cover_every_postgres_test_module() -> None:
    text = workflow()
    declared = set(re.findall(r"--must-run '?([\w*]+)'?", text))
    modules = {p.stem for p in (ROOT / "tests_app").glob("test_*.py")}
    needs_db = {
        p.stem for p in (ROOT / "tests_app").glob("test_*.py")
        if re.search(r"^@requires_postgres\b", p.read_text(encoding="utf-8"), re.MULTILINE)
    }
    import fnmatch

    uncovered = {m for m in needs_db if not any(fnmatch.fnmatch(m, g) for g in declared)}
    assert not uncovered, f"modules that skip without a database but are not must-run: {sorted(uncovered)}"
    assert declared and all(any(fnmatch.fnmatch(m, g) for m in modules) for g in declared)


# ----------------------------------------------------------------- the start script


@pytest.mark.skipif(sys.platform != "linux", reason="bash script for Linux hosts")
@pytest.mark.parametrize("port", ["5432", "5433", "", "abc", "-1"])
def test_the_start_script_refuses_operating_and_invalid_ports(tmp_path: Path, port: str) -> None:
    done = subprocess.run(["bash", str(START), str(tmp_path / "data"), port],
                          capture_output=True, text=True, timeout=30)
    assert done.returncode != 0
    assert not (tmp_path / "data").exists(), "a refused start must not create anything"


@pytest.mark.skipif(sys.platform != "linux", reason="bash script for Linux hosts")
@pytest.mark.parametrize("path", ["/var/lib/postgresql/14/main", "/etc/postgresql/14/main", "/usr/lib/postgresql"])
def test_the_start_script_refuses_the_locations_of_an_installed_postgresql_by_name(path: str) -> None:
    done = subprocess.run(["bash", str(START), path, "54391"], capture_output=True, text=True, timeout=30)
    assert done.returncode == 2 and "installed PostgreSQL" in done.stderr


@pytest.mark.skipif(sys.platform != "linux", reason="bash script for Linux hosts")
def test_the_start_script_accepts_only_an_empty_inspectable_directory(tmp_path: Path) -> None:
    holder = tmp_path / "taken"
    holder.mkdir()
    (holder / "PG_VERSION").write_text("14", encoding="utf-8")
    (tmp_path / "plain").mkdir()
    (tmp_path / "plain" / "file").write_text("x", encoding="utf-8")
    for target in (holder, tmp_path / "plain"):
        done = subprocess.run(["bash", str(START), str(target), "54391"], capture_output=True, text=True, timeout=30)
        assert done.returncode == 2 and "empty directory" in done.stderr, target


def test_the_start_script_only_ever_creates_the_test_database() -> None:
    text = START.read_text(encoding="utf-8")
    assert "CREATE DATABASE dask_test" in text
    assert not re.search(r"CREATE DATABASE (?!dask_test)", text)
    assert "listen_addresses=127.0.0.1" in text and "DROP" not in text
    assert textwrap.dedent("set -euo pipefail") in text
