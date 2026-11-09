"""scripts/neis_refresh.py: exit codes, key handling, and its three subcommands."""

from __future__ import annotations

import fcntl
import importlib.util
import json
import logging
import os
import stat
from pathlib import Path

import pytest

from dask.structured_lookup import MEALS, SCHEDULE, JsonSnapshotStore, NeisClient
from tests_app.neis_support import KEY, FakeTransport, meal_row, ok, schedule_row, timeout_error

SCRIPT = Path(__file__).resolve().parent.parent / "scripts" / "neis_refresh.py"


@pytest.fixture
def cli(monkeypatch):
    spec = importlib.util.spec_from_file_location("neis_refresh_cli", SCRIPT)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)

    def install(*answers):
        transport = FakeTransport(*answers)
        monkeypatch.setattr(
            module, "NeisClient", lambda cfg: NeisClient(cfg, transport=transport, sleep=lambda _s: None)
        )
        return transport

    module.install = install
    return module


def test_refresh_without_a_key_exits_2_and_makes_no_request(cli, tmp_path, monkeypatch, capsys) -> None:
    monkeypatch.delenv("NEIS_API_KEY", raising=False)
    transport = cli.install()
    assert cli.main(["refresh", "--cache-dir", str(tmp_path)]) == 2
    assert transport.urls == [] and "NEIS_API_KEY" in capsys.readouterr().err


def test_refresh_all_writes_both_datasets_and_never_prints_the_key(cli, tmp_path, monkeypatch, capsys) -> None:
    monkeypatch.setenv("NEIS_API_KEY", KEY)
    cli.install(
        ok("mealServiceDietInfo", [meal_row("20261019")]),
        ok("SchoolSchedule", [schedule_row("20261019", "신입생 원서접수")]),
    )
    assert cli.main(["refresh", "--cache-dir", str(tmp_path)]) == 0
    out = capsys.readouterr()
    assert KEY not in out.out + out.err
    assert sorted(p.name for p in tmp_path.iterdir()) == [
        ".refresh.lock", "meals.json", "meals.status.json", "schedule.json", "schedule.status.json",
    ]
    assert [json.loads(line)["status"] for line in out.out.splitlines()] == ["UPDATED", "UPDATED"]


def test_a_failed_refresh_exits_1_and_keeps_the_cache(cli, tmp_path, monkeypatch) -> None:
    monkeypatch.setenv("NEIS_API_KEY", KEY)
    cli.install(ok("mealServiceDietInfo", [meal_row("20261019")]))
    assert cli.main(["refresh", "--cache-dir", str(tmp_path), "--dataset", "meals"]) == 0
    before = (tmp_path / "meals.json").read_bytes()
    cli.install(timeout_error())
    assert cli.main(["refresh", "--cache-dir", str(tmp_path), "--dataset", "meals"]) == 1
    assert (tmp_path / "meals.json").read_bytes() == before


def test_reconcile_needs_a_snapshot_and_then_reports(cli, tmp_path, monkeypatch, capsys) -> None:
    assert cli.main(["reconcile", "--cache-dir", str(tmp_path)]) == 2
    monkeypatch.setenv("NEIS_API_KEY", KEY)
    cli.install(ok("SchoolSchedule", [schedule_row("20261019", "신입생 원서접수")]))
    cli.main(["refresh", "--cache-dir", str(tmp_path), "--dataset", "schedule"])
    capsys.readouterr()
    assert cli.main(["reconcile", "--cache-dir", str(tmp_path), "--format", "json"]) == 0
    report = json.loads(capsys.readouterr().out)
    assert report["counts"]["MATCH"] == 1 and report["counts"]["PDF_ONLY"] > 0


def test_meals_prints_a_status_even_without_a_cache(cli, tmp_path, capsys) -> None:
    assert cli.main(["meals", "--cache-dir", str(tmp_path), "--date", "2026-10-19"]) == 0
    assert "CACHE_UNAVAILABLE" in capsys.readouterr().out
    assert cli.main(["meals", "--cache-dir", str(tmp_path), "--date", "19-10-2026"]) == 2


# ---------------------------------------------------------------- helpers for the cases below

MEAL_OK = ok("mealServiceDietInfo", [meal_row("20261019")])
SCHEDULE_OK = ok("SchoolSchedule", [schedule_row("20261019", "신입생 원서접수")])


def seed(cli, cache, monkeypatch) -> dict[str, bytes]:
    """A first good refresh of both datasets; returns the snapshot bytes."""
    monkeypatch.setenv("NEIS_API_KEY", KEY)
    cli.install(MEAL_OK, SCHEDULE_OK)
    assert cli.main(["refresh", "--cache-dir", str(cache)]) == 0
    return {n: (cache / f"{n}.json").read_bytes() for n in ("meals", "schedule")}


def lines(capsys) -> list[dict]:
    return [json.loads(x) for x in capsys.readouterr().out.splitlines()]


def fail_writes_of(monkeypatch, *names: str, error: OSError | None = None) -> None:
    """Make `_atomic_write` raise for the named files only; every other write is real."""
    real = JsonSnapshotStore._atomic_write
    boom = error or OSError(28, "No space left on device")

    def write(self, path, document):  # noqa: ANN001
        if path.name in names:
            raise boom
        return real(self, path, document)

    monkeypatch.setattr(JsonSnapshotStore, "_atomic_write", write)


def hold_lock(cache: Path) -> int:
    cache.mkdir(parents=True, exist_ok=True)
    fd = os.open(cache / ".refresh.lock", os.O_RDWR | os.O_CREAT, 0o600)
    fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    return fd


def lock_is_free(cache: Path) -> bool:
    fd = os.open(cache / ".refresh.lock", os.O_RDWR)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        return True
    except BlockingIOError:
        return False
    finally:
        os.close(fd)


# ------------------------------------------------------------------------- key handling


def test_a_missing_key_fails_before_anything_is_created(cli, tmp_path, monkeypatch) -> None:
    monkeypatch.delenv("NEIS_API_KEY", raising=False)
    cache = tmp_path / "cache"
    transport = cli.install()
    assert cli.main(["refresh", "--cache-dir", str(cache)]) == 2
    assert transport.urls == [] and not cache.exists()  # no lock file, no directory


def test_a_blank_key_is_a_configuration_error(cli, tmp_path, monkeypatch) -> None:
    monkeypatch.setenv("NEIS_API_KEY", "   ")
    transport = cli.install()
    assert cli.main(["refresh", "--cache-dir", str(tmp_path)]) == 2 and transport.urls == []


@pytest.mark.parametrize("flag", ["--api-key", "--key", "--neis-api-key"])
def test_the_key_cannot_be_passed_as_an_argument(cli, tmp_path, flag, capsys) -> None:
    # Rejected by argparse (exit 2) before any client, lock or request exists, and the value the
    # operator typed is not echoed back (see the redaction cases below).
    transport = cli.install()
    with pytest.raises(SystemExit) as stop:
        cli.main(["refresh", "--cache-dir", str(tmp_path / "c"), flag, KEY])
    assert stop.value.code == 2 and transport.urls == [] and not (tmp_path / "c").exists()
    err = capsys.readouterr().err
    assert KEY not in err and "unrecognized arguments" in err


def test_no_subcommand_offers_an_api_key_option(cli, capsys) -> None:
    for command in ("refresh", "reconcile", "meals"):
        with pytest.raises(SystemExit) as stop:
            cli.main([command, "--help"])
        assert stop.value.code == 0
        assert "api" not in capsys.readouterr().out.lower()


# --- argparse quotes the command line back in its errors; a key typed by mistake must not appear

SECRET_SHAPES = {
    "unknown option and value": lambda d: ["refresh", "--cache-dir", d, "--api-key", KEY],
    "unknown option=value": lambda d: ["refresh", "--cache-dir", d, f"--api-key={KEY}"],
    "bare positional": lambda d: ["refresh", "--cache-dir", d, KEY],
    "key as the dataset": lambda d: ["refresh", "--cache-dir", d, "--dataset", KEY],
    "key as dataset=value": lambda d: ["refresh", "--cache-dir", d, f"--dataset={KEY}"],
    "abbreviated option=value": lambda d: ["refresh", "--cache-dir", d, f"--d={KEY}"],
    "key as the sub-command": lambda d: [KEY, "--cache-dir", d],
    "key before the sub-command": lambda d: ["--api-key", KEY, "refresh", "--cache-dir", d],
    "ambiguous abbreviation": lambda d: ["meals", "--cache-dir", d, f"--to={KEY}"],
    "bad choice for reconcile": lambda d: ["reconcile", "--cache-dir", d, "--format", KEY],
    "option for another command": lambda d: ["refresh", "--cache-dir", d, "--date", KEY],
    "missing cache dir plus key": lambda d: ["refresh", "--api-key", KEY],
    "key spelled into a flag name": lambda d: ["refresh", "--cache-dir", d, f"--{KEY}"],
}


@pytest.mark.parametrize("shape", sorted(SECRET_SHAPES))
def test_a_command_line_error_never_echoes_the_key(cli, tmp_path, monkeypatch, capsys, caplog, shape) -> None:
    monkeypatch.delenv("NEIS_API_KEY", raising=False)
    transport = cli.install()
    argv = SECRET_SHAPES[shape](str(tmp_path / "c"))
    with caplog.at_level(logging.DEBUG), pytest.raises(SystemExit) as stop:
        cli.main(argv)
    out = capsys.readouterr()
    assert stop.value.code == 2
    assert KEY not in out.out + out.err + caplog.text
    assert KEY[:12] not in out.out + out.err  # not even a fragment
    assert "error:" in out.err and transport.urls == [] and not (tmp_path / "c").exists()


def test_redaction_keeps_the_messages_that_hold_no_typed_value(cli, tmp_path, capsys) -> None:
    with pytest.raises(SystemExit):
        cli.main(["refresh"])  # the option names are the parser's own, not what was typed
    assert "--cache-dir" in capsys.readouterr().err
    with pytest.raises(SystemExit):
        cli.main(["refresh", "--cache-dir", str(tmp_path), "--api-key", KEY])
    err = capsys.readouterr().err
    assert "unrecognized arguments: <redacted> <redacted>" in err


def test_a_valid_command_line_is_not_touched_by_the_redaction(cli, tmp_path, monkeypatch, capsys) -> None:
    seed(cli, tmp_path, monkeypatch)
    capsys.readouterr()
    assert cli.main(["meals", "--cache-dir", str(tmp_path), "--date", "2026-10-19"]) == 0
    assert "2026-10-19" in capsys.readouterr().out


def test_the_script_run_as_a_process_does_not_echo_the_key(tmp_path) -> None:
    # The real stderr of the real file. argparse exits before a client exists: no request is possible.
    import subprocess
    import sys

    env = {k: v for k, v in os.environ.items() if not k.startswith("NEIS_")}
    done = subprocess.run(
        [sys.executable, "-I", str(SCRIPT), "refresh", "--cache-dir", str(tmp_path / "c"), f"--api-key={KEY}", KEY],
        capture_output=True, text=True, timeout=60, env=env, check=False,
    )
    assert done.returncode == 2
    assert KEY not in done.stdout + done.stderr and "<redacted>" in done.stderr
    assert not (tmp_path / "c").exists()


# ------------------------------------------------------------------ outages keep the snapshot


def test_an_outage_of_both_datasets_exits_1_and_keeps_both_snapshots(cli, tmp_path, monkeypatch, capsys) -> None:
    before = seed(cli, tmp_path, monkeypatch)
    capsys.readouterr()
    cli.install(timeout_error(), timeout_error())
    assert cli.main(["refresh", "--cache-dir", str(tmp_path)]) == 1
    reports = lines(capsys)
    assert [r["status"] for r in reports] == ["FAILED", "FAILED"]
    assert {r["error_code"] for r in reports} == {"NEIS_TRANSPORT"}
    assert {n: (tmp_path / f"{n}.json").read_bytes() for n in before} == before
    for name in before:
        assert JsonSnapshotStore(tmp_path, {"meals": MEALS, "schedule": SCHEDULE}[name]).load_status()[
            "last_outcome"
        ] == "FAILED"


def test_meals_succeed_and_schedule_fails(cli, tmp_path, monkeypatch, capsys) -> None:
    before = seed(cli, tmp_path, monkeypatch)
    capsys.readouterr()
    new_meals = ok("mealServiceDietInfo", [meal_row("20261019"), meal_row("20261020")])
    cli.install(new_meals, timeout_error())
    assert cli.main(["refresh", "--cache-dir", str(tmp_path)]) == 1  # the unit shows failed
    assert [(r["dataset"], r["status"]) for r in lines(capsys)] == [("meals", "UPDATED"), ("schedule", "FAILED")]
    assert (tmp_path / "meals.json").read_bytes() != before["meals"]
    assert (tmp_path / "schedule.json").read_bytes() == before["schedule"]
    assert JsonSnapshotStore(tmp_path, MEALS).load_status()["last_error"] is None
    assert JsonSnapshotStore(tmp_path, SCHEDULE).load_status()["last_error"]["code"] == "NEIS_TRANSPORT"


def test_meals_fail_and_schedule_still_refreshes(cli, tmp_path, monkeypatch, capsys) -> None:
    before = seed(cli, tmp_path, monkeypatch)
    capsys.readouterr()
    cli.install(timeout_error(), ok("SchoolSchedule", [schedule_row("20261020", "중간고사")]))
    assert cli.main(["refresh", "--cache-dir", str(tmp_path)]) == 1
    assert [(r["dataset"], r["status"]) for r in lines(capsys)] == [("meals", "FAILED"), ("schedule", "UPDATED")]
    assert (tmp_path / "meals.json").read_bytes() == before["meals"]


# ----------------------------------------------------------------------- OSError while saving


def test_a_write_failure_in_meals_does_not_stop_schedule(cli, tmp_path, monkeypatch, capsys) -> None:
    before = seed(cli, tmp_path, monkeypatch)
    capsys.readouterr()
    fail_writes_of(monkeypatch, "meals.json")
    cli.install(
        ok("mealServiceDietInfo", [meal_row("20261019"), meal_row("20261020")]),
        ok("SchoolSchedule", [schedule_row("20261020", "중간고사")]),
    )
    assert cli.main(["refresh", "--cache-dir", str(tmp_path)]) == 1
    meals_report, schedule_report = lines(capsys)
    assert meals_report["status"] == "FAILED" and meals_report["error_code"] == "SNAPSHOT_WRITE_FAILED"
    assert meals_report["error"] == "OSError (errno 28)"
    assert schedule_report["status"] == "UPDATED"
    assert (tmp_path / "meals.json").read_bytes() == before["meals"]  # the good snapshot survives
    assert (tmp_path / "schedule.json").read_bytes() != before["schedule"]
    assert not [p for p in tmp_path.iterdir() if p.name.endswith(".tmp")]
    status = JsonSnapshotStore(tmp_path, MEALS).load_status()  # the failure and its type are recorded
    assert status["last_outcome"] == "FAILED" and status["last_error"]["code"] == "SNAPSHOT_WRITE_FAILED"


def test_every_write_failing_still_ends_in_exit_1_without_a_traceback(cli, tmp_path, monkeypatch, capsys) -> None:
    before = seed(cli, tmp_path, monkeypatch)
    capsys.readouterr()
    fail_writes_of(
        monkeypatch, "meals.json", "meals.status.json", "schedule.json", "schedule.status.json",
        error=PermissionError(13, "Permission denied"),
    )
    cli.install(
        ok("mealServiceDietInfo", [meal_row("20261019"), meal_row("20261020")]),
        ok("SchoolSchedule", [schedule_row("20261020", "중간고사")]),
    )
    assert cli.main(["refresh", "--cache-dir", str(tmp_path)]) == 1  # returned, not raised
    reports = lines(capsys)
    assert [r["error"] for r in reports] == ["PermissionError (errno 13)"] * 2
    assert {n: (tmp_path / f"{n}.json").read_bytes() for n in before} == before


def test_an_oserror_that_escapes_refresh_is_contained_per_dataset(cli, tmp_path, monkeypatch, capsys) -> None:
    seed(cli, tmp_path, monkeypatch)
    capsys.readouterr()
    real = cli.refresh

    def refresh(client, store, spec, **kw):  # noqa: ANN001
        if spec is MEALS:
            raise OSError(5, f"I/O error {KEY}")
        return real(client, store, spec, **kw)

    monkeypatch.setattr(cli, "refresh", refresh)
    cli.install(SCHEDULE_OK)
    assert cli.main(["refresh", "--cache-dir", str(tmp_path)]) == 1
    meals_report, schedule_report = lines(capsys)
    assert meals_report["error_code"] == "STORAGE_ERROR" and meals_report["error"] == "OSError (errno 5)"
    assert schedule_report["status"] == "UNCHANGED"


# --------------------------------------------------------------------------------- locking


def test_a_second_refresh_is_skipped_with_exit_3_and_changes_nothing(cli, tmp_path, monkeypatch, caplog, capsys) -> None:
    before = seed(cli, tmp_path, monkeypatch)
    capsys.readouterr()
    statuses = {n: (tmp_path / f"{n}.status.json").read_bytes() for n in before}
    transport = cli.install()  # any request would raise AssertionError
    holder = hold_lock(tmp_path)
    try:
        with caplog.at_level(logging.WARNING):
            assert cli.main(["refresh", "--cache-dir", str(tmp_path)]) == 3
    finally:
        os.close(holder)
    assert transport.urls == []
    assert {n: (tmp_path / f"{n}.json").read_bytes() for n in before} == before
    assert {n: (tmp_path / f"{n}.status.json").read_bytes() for n in before} == statuses  # not an attempt
    assert "refresh skipped" in caplog.text and KEY not in caplog.text
    assert capsys.readouterr().out == ""  # stdout stays the per-dataset report stream


def test_the_lock_is_released_after_success_failure_and_skip(cli, tmp_path, monkeypatch) -> None:
    monkeypatch.setenv("NEIS_API_KEY", KEY)
    cli.install(MEAL_OK, SCHEDULE_OK)
    assert cli.main(["refresh", "--cache-dir", str(tmp_path)]) == 0 and lock_is_free(tmp_path)
    cli.install(timeout_error(), timeout_error())
    assert cli.main(["refresh", "--cache-dir", str(tmp_path)]) == 1 and lock_is_free(tmp_path)
    cli.install(MEAL_OK, SCHEDULE_OK)
    assert cli.main(["refresh", "--cache-dir", str(tmp_path)]) == 0  # not stuck after a failure


def test_the_lock_is_released_when_a_refresh_raises_unexpectedly(cli, tmp_path, monkeypatch) -> None:
    monkeypatch.setenv("NEIS_API_KEY", KEY)
    cli.install()
    monkeypatch.setattr(cli, "refresh", lambda *a, **k: (_ for _ in ()).throw(RuntimeError("bug")))
    with pytest.raises(RuntimeError):
        cli.main(["refresh", "--cache-dir", str(tmp_path)])
    assert lock_is_free(tmp_path)


def test_the_lock_file_is_private_and_does_not_disturb_readers(cli, tmp_path, monkeypatch) -> None:
    seed(cli, tmp_path, monkeypatch)
    assert stat.S_IMODE((tmp_path / ".refresh.lock").stat().st_mode) == 0o600
    assert JsonSnapshotStore(tmp_path, MEALS).load() is not None  # readers never look at it


def test_a_lock_that_cannot_be_taken_exits_1_without_a_request(cli, tmp_path, monkeypatch, capsys) -> None:
    monkeypatch.setenv("NEIS_API_KEY", KEY)
    blocker = tmp_path / "not-a-directory"
    blocker.write_text("x")
    transport = cli.install()
    assert cli.main(["refresh", "--cache-dir", str(blocker)]) == 1
    err = capsys.readouterr().err
    assert transport.urls == [] and "cannot take the refresh lock" in err and KEY not in err


def test_reading_commands_ignore_the_lock(cli, tmp_path, monkeypatch, capsys) -> None:
    seed(cli, tmp_path, monkeypatch)
    capsys.readouterr()
    holder = hold_lock(tmp_path)
    try:
        assert cli.main(["meals", "--cache-dir", str(tmp_path), "--date", "2026-10-19"]) == 0
        assert cli.main(["reconcile", "--cache-dir", str(tmp_path), "--format", "json"]) == 0
    finally:
        os.close(holder)


# ----------------------------------------------------------------------- nothing leaks the key


@pytest.mark.parametrize(
    "scenario", ["ok", "outage", "bad-json", "api-error", "write-error", "escaped-oserror", "locked", "lock-error"]
)
def test_the_key_never_reaches_stdout_stderr_logs_or_files(cli, tmp_path, monkeypatch, capsys, caplog, scenario) -> None:
    monkeypatch.setenv("NEIS_API_KEY", KEY)
    cache = tmp_path / "cache"
    expected = 1
    if scenario == "ok":
        cli.install(MEAL_OK, SCHEDULE_OK)
        expected = 0
    elif scenario == "outage":
        cli.install(timeout_error(), timeout_error())
    elif scenario == "bad-json":
        cli.install(b"not json", b"<html>")
    elif scenario == "api-error":
        from tests_app.neis_support import result_only

        cli.install(result_only("ERROR-290", "invalid key"), result_only("ERROR-300", "missing"))
    elif scenario == "write-error":
        fail_writes_of(monkeypatch, "meals.json", "schedule.json", error=OSError(28, f"full {KEY}"))
        cli.install(MEAL_OK, SCHEDULE_OK)
    elif scenario == "escaped-oserror":
        monkeypatch.setattr(cli, "refresh", lambda *a, **k: (_ for _ in ()).throw(OSError(5, f"io {KEY}")))
        cli.install()
    elif scenario == "locked":
        cli.install()
        holder = hold_lock(cache)
        expected = 3
    else:  # lock-error
        cache.write_text("x")
        cli.install()
    with caplog.at_level(logging.DEBUG):
        code = cli.main(["refresh", "--cache-dir", str(cache)])
    out = capsys.readouterr()
    assert code == expected
    assert KEY not in out.out + out.err + caplog.text
    if cache.is_dir():
        for path in cache.iterdir():
            assert KEY.encode() not in path.read_bytes(), path.name
    if scenario == "locked":
        os.close(holder)
