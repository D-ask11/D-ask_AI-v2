"""scripts/neis_refresh.py and the timetable: named explicitly, never part of `all`, never in the way.

The invariants of the data layer's first step:

  * `refresh` and `refresh --dataset all` refresh meals and schedule — and only those: they never ask for
    a timetable, never create a timetable file, and print exactly what they printed before;
  * the timetable is refreshed only by `--dataset timetable`, with its own window and its own files;
  * a timetable that fails (or is refused) changes nothing in the meals and schedule snapshots, and a
    meals / schedule outage changes nothing in the timetable's.
"""

from __future__ import annotations

import datetime as dt
import fcntl
import importlib.util
import json
import os
from pathlib import Path

import pytest

from dask.structured_lookup import NeisClient
from tests_app.neis_support import (
    KEY,
    SEOUL,
    FakeTransport,
    meal_row,
    ok,
    result_only,
    schedule_row,
    timeout_error,
    timetable_row,
)

SCRIPT = Path(__file__).resolve().parent.parent / "scripts" / "neis_refresh.py"
NOW = dt.datetime(2026, 11, 11, 6, 0, tzinfo=SEOUL)
MEAL_OK = ok("mealServiceDietInfo", [meal_row("20261112")])
SCHEDULE_OK = ok("SchoolSchedule", [schedule_row("20261112", "신입생 원서접수")])
TIMETABLE_OK = ok("hisTimetable", [timetable_row("20261112", period=str(n)) for n in range(1, 4)])
EMPTY = result_only("INFO-200")
OLD_REPORT_KEYS = {"dataset", "status", "records", "added", "removed", "modified", "examples", "error_code", "error"}
OLD_STATUS_KEYS = {"schema_version", "last_attempt_at", "last_outcome", "last_error"}


@pytest.fixture
def cli(monkeypatch):
    spec = importlib.util.spec_from_file_location("neis_refresh_cli_timetable", SCRIPT)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    monkeypatch.setattr(module, "_now", lambda: NOW)
    monkeypatch.setenv("NEIS_API_KEY", KEY)

    def install(*answers):
        transport = FakeTransport(*answers)
        monkeypatch.setattr(
            module, "NeisClient", lambda cfg: NeisClient(cfg, transport=transport, sleep=lambda _s: None)
        )
        return transport

    module.install = install
    return module


def lines(capsys) -> list[dict]:
    return [json.loads(x) for x in capsys.readouterr().out.splitlines()]


def endpoints(transport: FakeTransport) -> list[str]:
    return [url.split("/hub/")[1].split("?")[0] for url in transport.urls]


def read(cache: Path, *names: str) -> dict[str, bytes]:
    return {n: (cache / n).read_bytes() for n in names}


OLD_FILES = ("meals.json", "meals.status.json", "schedule.json", "schedule.status.json")


# ------------------------------------------------------------------ `all` is meals and schedule only


@pytest.mark.parametrize("extra", [[], ["--dataset", "all"]], ids=["default", "explicit all"])
def test_refresh_without_a_dataset_never_touches_the_timetable(cli, tmp_path, capsys, extra) -> None:
    transport = cli.install(MEAL_OK, SCHEDULE_OK)
    assert cli.main(["refresh", "--cache-dir", str(tmp_path), *extra]) == 0
    assert endpoints(transport) == ["mealServiceDietInfo", "SchoolSchedule"]
    assert sorted(p.name for p in tmp_path.iterdir()) == [".refresh.lock", *OLD_FILES]
    reports = lines(capsys)
    assert [r["dataset"] for r in reports] == ["meals", "schedule"]
    assert all(set(r) == OLD_REPORT_KEYS for r in reports)  # no new key: the output is what it was


def test_all_is_not_every_dataset(cli) -> None:
    """Adding a dataset to the table must not change what the timer refreshes."""
    assert cli._DEFAULT_DATASETS == ("meals", "schedule")
    assert set(cli._SPECS) == {"meals", "schedule", "timetable"}


def test_the_older_datasets_keep_the_academic_year_window(cli, tmp_path) -> None:
    transport = cli.install(MEAL_OK, SCHEDULE_OK)
    cli.main(["refresh", "--cache-dir", str(tmp_path)])
    meals, schedule = transport.urls
    assert "MLSV_FROM_YMD=20260301" in meals and "MLSV_TO_YMD=20270228" in meals
    assert "AA_FROM_YMD=20260301" in schedule and "AA_TO_YMD=20270228" in schedule


def test_the_status_files_of_the_older_datasets_keep_their_keys(cli, tmp_path) -> None:
    cli.install(MEAL_OK, SCHEDULE_OK)
    cli.main(["refresh", "--cache-dir", str(tmp_path)])
    for name in ("meals", "schedule"):
        assert set(json.loads((tmp_path / f"{name}.status.json").read_text(encoding="utf-8"))) == OLD_STATUS_KEYS


# ------------------------------------------------------------------------ the timetable by name


def test_the_timetable_is_refreshed_only_when_it_is_named(cli, tmp_path, capsys) -> None:
    transport = cli.install(TIMETABLE_OK)
    assert cli.main(["refresh", "--cache-dir", str(tmp_path), "--dataset", "timetable"]) == 0
    assert endpoints(transport) == ["hisTimetable"]
    [url] = transport.urls
    assert "TI_FROM_YMD=20261104" in url and "TI_TO_YMD=20261216" in url
    assert sorted(p.name for p in tmp_path.iterdir()) == [".refresh.lock", "timetable.json", "timetable.status.json"]
    [report] = lines(capsys)
    assert report["dataset"] == "timetable" and report["status"] == "UPDATED" and report["records"] == 3
    assert set(report) == OLD_REPORT_KEYS | {"observations"}
    assert report["observations"]["records"] == 3 and report["observations"]["multi_record_slots"] == 0


def test_the_key_is_never_printed_and_the_observations_hold_no_subject(cli, tmp_path, capsys) -> None:
    """`examples` names the rows that changed, as the schedule's names its events; the counts do not."""
    cli.install(ok("hisTimetable", [timetable_row("20261112", subject="비밀과목이름")]))
    cli.main(["refresh", "--cache-dir", str(tmp_path), "--dataset", "timetable"])
    out = capsys.readouterr()
    assert KEY not in out.out + out.err
    [report] = [json.loads(x) for x in out.out.splitlines()]
    assert "비밀과목이름" not in json.dumps(report["observations"], ensure_ascii=False)
    status = (tmp_path / "timetable.status.json").read_text(encoding="utf-8")
    assert KEY not in status and "비밀과목이름" not in status


def test_the_timetable_needs_the_key_like_the_others(cli, tmp_path, monkeypatch, capsys) -> None:
    monkeypatch.delenv("NEIS_API_KEY")
    transport = cli.install()
    assert cli.main(["refresh", "--cache-dir", str(tmp_path), "--dataset", "timetable"]) == 2
    assert transport.urls == [] and "NEIS_API_KEY" in capsys.readouterr().err


def test_the_timetable_takes_the_same_lock_as_the_others(cli, tmp_path) -> None:
    fd = os.open(tmp_path / ".refresh.lock", os.O_RDWR | os.O_CREAT, 0o600)
    fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    try:
        transport = cli.install()
        assert cli.main(["refresh", "--cache-dir", str(tmp_path), "--dataset", "timetable"]) == 3
        assert transport.urls == [] and not (tmp_path / "timetable.json").exists()
    finally:
        os.close(fd)


# -------------------------------------------------------------- one does not get in the way of another


def seed_all(cli, cache: Path) -> dict[str, bytes]:
    cli.install(MEAL_OK, SCHEDULE_OK)
    assert cli.main(["refresh", "--cache-dir", str(cache)]) == 0
    cli.install(TIMETABLE_OK)
    assert cli.main(["refresh", "--cache-dir", str(cache), "--dataset", "timetable"]) == 0
    return read(cache, *OLD_FILES, "timetable.json", "timetable.status.json")


@pytest.mark.parametrize(
    "failure",
    [timeout_error(), result_only("ERROR-500", "x"), b"not json", ok("hisTimetable", []), EMPTY],
    ids=["timeout", "api error", "garbage", "no rows", "empty over data"],
)
def test_a_timetable_that_fails_changes_nothing_in_meals_and_schedule(cli, tmp_path, capsys, failure) -> None:
    before = seed_all(cli, tmp_path)
    capsys.readouterr()
    cli.install(failure)
    assert cli.main(["refresh", "--cache-dir", str(tmp_path), "--dataset", "timetable"]) == 1
    after = read(tmp_path, *OLD_FILES)
    assert after == {n: before[n] for n in OLD_FILES}  # meals and schedule: snapshots and statuses, byte for byte
    assert (tmp_path / "timetable.json").read_bytes() == before["timetable.json"]
    [report] = lines(capsys)
    assert report["dataset"] == "timetable" and report["status"] == "FAILED"


def test_an_outage_of_meals_and_schedule_changes_nothing_in_the_timetable(cli, tmp_path, capsys) -> None:
    before = seed_all(cli, tmp_path)
    capsys.readouterr()
    transport = cli.install(timeout_error(), timeout_error())
    assert cli.main(["refresh", "--cache-dir", str(tmp_path)]) == 1
    assert endpoints(transport) == ["mealServiceDietInfo", "SchoolSchedule"]  # no request for the timetable
    assert read(tmp_path, "timetable.json", "timetable.status.json") == {
        n: before[n] for n in ("timetable.json", "timetable.status.json")
    }


def test_a_refresh_of_all_does_not_rewrite_a_good_timetable(cli, tmp_path) -> None:
    before = seed_all(cli, tmp_path)
    cli.install(MEAL_OK, SCHEDULE_OK)
    assert cli.main(["refresh", "--cache-dir", str(tmp_path)]) == 0
    assert read(tmp_path, "timetable.json", "timetable.status.json") == {
        n: before[n] for n in ("timetable.json", "timetable.status.json")
    }


# ------------------------------------------------------------------------- the empty answers, by CLI


def test_an_empty_answer_over_data_in_the_window_exits_1_and_reports_why(cli, tmp_path, capsys) -> None:
    seed_all(cli, tmp_path)
    capsys.readouterr()
    cli.install(EMPTY)
    assert cli.main(["refresh", "--cache-dir", str(tmp_path), "--dataset", "timetable"]) == 1
    [report] = lines(capsys)
    assert report["error_code"] == "EMPTY_REPLACEMENT_REFUSED"
    assert report["observations"]["empty_response"] is True and report["observations"]["previous_records_in_window"] == 3


def test_an_empty_answer_after_the_term_is_stored_and_exits_0(cli, tmp_path, monkeypatch, capsys) -> None:
    seed_all(cli, tmp_path)
    capsys.readouterr()
    monkeypatch.setattr(cli, "_now", lambda: NOW + dt.timedelta(days=30))
    cli.install(EMPTY)
    assert cli.main(["refresh", "--cache-dir", str(tmp_path), "--dataset", "timetable"]) == 0
    [report] = lines(capsys)
    assert report["status"] == "UPDATED" and report["records"] == 0
    assert report["observations"]["empty_response"] is True and report["observations"]["previous_records_in_window"] == 0


def test_an_outage_is_a_failure_with_no_observations(cli, tmp_path, capsys) -> None:
    cli.install(timeout_error())
    assert cli.main(["refresh", "--cache-dir", str(tmp_path), "--dataset", "timetable"]) == 1
    [report] = lines(capsys)
    assert report["error_code"] == "NEIS_TRANSPORT" and "observations" not in report
    assert not (tmp_path / "timetable.json").exists()


def test_a_bad_dataset_name_is_still_refused_without_echoing_it(cli, tmp_path, capsys) -> None:
    transport = cli.install()
    with pytest.raises(SystemExit) as exit_info:
        cli.main(["refresh", "--cache-dir", str(tmp_path), "--dataset", KEY])
    assert exit_info.value.code == 2 and transport.urls == []
    assert KEY not in capsys.readouterr().err


# ------------------------------------------------------------------------- `--allow-empty` by CLI


@pytest.mark.parametrize(
    "failure",
    [timeout_error(), result_only("ERROR-500", "x"), b"not json", ok("hisTimetable", []),
     ok("hisTimetable", [timetable_row("20261112", school="9999999")])],
    ids=["timeout", "api error", "garbage", "no rows", "other school"],
)
def test_allow_empty_on_the_command_line_does_not_store_a_failure(cli, tmp_path, capsys, failure) -> None:
    before = seed_all(cli, tmp_path)
    capsys.readouterr()
    cli.install(failure)
    assert cli.main(["refresh", "--cache-dir", str(tmp_path), "--dataset", "timetable", "--allow-empty"]) == 1
    assert (tmp_path / "timetable.json").read_bytes() == before["timetable.json"]
    assert read(tmp_path, *OLD_FILES) == {n: before[n] for n in OLD_FILES}
    [report] = lines(capsys)
    assert report["status"] == "FAILED" and "empty_response" not in report.get("observations", {})


def test_allow_empty_on_the_command_line_does_replace_data_with_neis_saying_no_data(cli, tmp_path, capsys) -> None:
    before = seed_all(cli, tmp_path)
    capsys.readouterr()
    cli.install(EMPTY)
    assert cli.main(["refresh", "--cache-dir", str(tmp_path), "--dataset", "timetable", "--allow-empty"]) == 0
    [report] = lines(capsys)
    assert report["status"] == "UPDATED" and report["records"] == 0 and report["observations"]["empty_response"] is True
    assert read(tmp_path, *OLD_FILES) == {n: before[n] for n in OLD_FILES}
