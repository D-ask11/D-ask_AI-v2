"""`scripts/timetable_compare.py` — the operator's command line over the comparison.

Synthetic throughout: the snapshot comes from the real refresh over invented rows, the "official" timetable is a CSV
this test writes, and the "approvers" are made-up names. Nothing here is a real verification, and nothing here calls NEIS.
What is pinned: exit codes, that `compare` changes nothing, that `record` writes only from a clean comparison and
never over an existing record, that files are written whole or not at all, and that the tool keeps clear of NEIS,
the key and the repository.
"""

from __future__ import annotations

import ast
import csv
import datetime as dt
import hashlib
import importlib.util
import io
import json
import os
import stat
from pathlib import Path

import pytest

from dask.structured_lookup import NeisClient, TimetableLookup, load_verification_record
from dask.structured_lookup.timetable_lookup import TimetableDayStatus
from dask.structured_lookup.timetable_verification import (
    GateReason,
    GateView,
    select_cell,
)
from tests_app.timetable_lookup_support import LOOK, make_store

ROOT = Path(__file__).resolve().parents[1]
SCRIPT = ROOT / "scripts" / "timetable_compare.py"
D = dt.date
NOW = dt.datetime(2026, 11, 11, 9, 0, tzinfo=LOOK.tzinfo)  # the tool's clock: the day after the verification day below

spec = importlib.util.spec_from_file_location("timetable_compare_under_test", SCRIPT)
cli = importlib.util.module_from_spec(spec)
spec.loader.exec_module(cli)


@pytest.fixture(autouse=True)
def clock(monkeypatch):
    monkeypatch.setattr(cli, "_now", lambda: NOW)
    monkeypatch.delenv("NEIS_API_KEY", raising=False)


def run(argv: list[str]) -> int:
    """The command line, with NEIS made unreachable while it runs (the snapshot fixtures use the client, so the
    guard is not on for the whole test)."""

    def forbidden(*_a, **_k):
        raise AssertionError("the comparison tool must not build or use a NEIS client")

    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(NeisClient, "__init__", forbidden)
        return cli.main(argv)


@pytest.fixture
def cache(tmp_path: Path) -> Path:
    make_store(tmp_path / "cache")  # classes 2-1, 2-2, 3-1; 11-04..12-05 without Sundays; collected 2026-11-11 06:00 KST
    return tmp_path / "cache"


def official_csv(rows: list[tuple]) -> bytes:
    out = io.StringIO()
    writer = csv.writer(out, lineterminator="\n")
    writer.writerow(["date", "grade", "class", "kind", "period", "subject"])
    writer.writerows(rows)
    return out.getvalue().encode("utf-8")


MONDAY, SUNDAY = D(2026, 11, 9), D(2026, 11, 15)


def week_like_neis(cache: Path, grade=2, name="1", first=MONDAY, last=SUNDAY) -> list[tuple]:
    from dask.structured_lookup import TIMETABLE, JsonSnapshotStore

    rows = []
    for day in TimetableLookup(JsonSnapshotStore(cache, TIMETABLE), clock=lambda: LOOK).for_range(first, last, grade, name).days:
        if day.status is TimetableDayStatus.OK:
            rows += [(day.date.isoformat(), grade, name, "LESSON", e.period, e.subject) for e in day.entries]
        elif day.status is TimetableDayStatus.NO_DATA:
            rows.append((day.date.isoformat(), grade, name, "NO_LESSON", "", ""))
    return rows


def write(directory: Path, name: str, data: bytes) -> Path:
    directory.mkdir(parents=True, exist_ok=True)
    path = directory / name
    path.write_bytes(data)
    return path


def tree(directory: Path) -> dict[str, bytes]:
    return {str(p.relative_to(directory)): p.read_bytes() for p in sorted(directory.rglob("*")) if p.is_file()}


def record_args(cache: Path, official: Path, work: Path, **extra) -> list[str]:
    args = [
        "record", "--cache-dir", str(cache), "--official", str(official),
        "--report-out", str(work / "report.json"), "--out", str(work / "record.json"),
        "--approver", "기술 담당", "--approver", "데이터 담당",
        "--official-kind", "SCHOOL_SCREEN", "--official-description", "합성 주간 시간표",
        "--official-provided-by", "교무부", "--official-provided-on", "2026-11-09", "--verified-on", "2026-11-10",
    ]
    for key, value in extra.items():
        args += [f"--{key.replace('_', '-')}", *([] if value is True else [str(value)])]
    return args


@pytest.fixture
def official(tmp_path: Path, cache: Path) -> Path:
    return write(tmp_path / "evidence", "official.csv", official_csv(week_like_neis(cache)))


# ================================================================== compare


def test_a_matching_week_is_reported_and_nothing_is_written(tmp_path: Path, cache: Path, official: Path, capsys) -> None:
    before = tree(tmp_path)
    assert run(["compare", "--cache-dir", str(cache), "--official", str(official)]) == 0
    out = capsys.readouterr().out
    assert "class-days compared: 7  matched: 7  explained: 0  unexplained: 0" in out and "RESULT: every covered day matched" in out
    assert tree(tmp_path) == before  # not the cache, not the evidence, not anywhere


def test_a_difference_is_listed_with_its_id_and_exit_code_one(tmp_path: Path, cache: Path, capsys) -> None:
    rows = week_like_neis(cache)
    rows[1] = (rows[1][0], 2, "1", "LESSON", 2, "공식이 다르게 적은 과목")
    path = write(tmp_path / "evidence", "official.csv", official_csv(rows))
    assert run(["compare", "--cache-dir", str(cache), "--official", str(path)]) == 1
    out = capsys.readouterr().out
    assert "UNEXPLAINED: " in out and "SUBJECT_DIFFERENT" in out and "differences remain" in out
    assert len([line for line in out.splitlines() if line.startswith("UNEXPLAINED")]) == 1


def test_the_json_format_is_the_report_and_it_can_be_saved(tmp_path: Path, cache: Path, official: Path, capsys) -> None:
    saved = tmp_path / "evidence" / "report.json"
    assert run(["compare", "--cache-dir", str(cache), "--official", str(official), "--format", "json", "--report-out", str(saved)]) == 0
    printed = capsys.readouterr().out
    assert printed.encode() == saved.read_bytes() and json.loads(printed)["summary"]["passed"] is True
    assert stat.S_IMODE(saved.stat().st_mode) == 0o640


def test_a_day_the_file_does_not_mention_is_not_compared(tmp_path: Path, cache: Path, capsys) -> None:
    path = write(tmp_path / "evidence", "official.csv", official_csv(week_like_neis(cache, first=D(2026, 11, 11), last=D(2026, 11, 11))))
    assert run(["compare", "--cache-dir", str(cache), "--official", str(path), "--format", "json"]) == 0
    assert json.loads(capsys.readouterr().out)["summary"]["cells"] == 1


def test_explanations_need_approvers_and_a_confirmed_count_and_are_never_applied_on_their_own(tmp_path: Path, cache: Path, capsys) -> None:
    rows = week_like_neis(cache)
    rows[1] = (rows[1][0], 2, "1", "LESSON", 2, "공식이 다르게 적은 과목")
    path = write(tmp_path / "evidence", "official.csv", official_csv(rows))
    base = ["compare", "--cache-dir", str(cache), "--official", str(path), "--format", "json", "--verified-on", "2026-11-10"]
    run(base)
    (listed,) = json.loads(capsys.readouterr().out)["mismatches"]
    explain = write(tmp_path / "evidence", "explain.csv", f"mismatch_id,reason,approved_by,approved_on\n{listed['mismatch_id']},표기 차이,데이터 담당,2026-11-10\n".encode())
    with_file = [*base, "--explain", str(explain), "--approver", "기술 담당", "--approver", "데이터 담당"]
    assert run(with_file) == 2 and "--confirm-explained 1" in capsys.readouterr().err  # the file alone approves nothing
    assert run([*with_file, "--confirm-explained", "2"]) == 2
    capsys.readouterr()
    assert run([*with_file, "--confirm-explained", "1"]) == 0
    assert json.loads(capsys.readouterr().out)["summary"] == {"cells": 7, "matched": 6, "explained": 1, "unexplained": 0, "passed": True}
    assert run([*base, "--explain", str(explain), "--approver", "기술 담당", "--approver", "다른 사람", "--confirm-explained", "1"]) == 2


def test_a_count_without_explanations_is_an_error(tmp_path: Path, cache: Path, official: Path, capsys) -> None:
    assert run(["compare", "--cache-dir", str(cache), "--official", str(official), "--confirm-explained", "3"]) == 2
    assert "without --explain" in capsys.readouterr().err


@pytest.mark.parametrize("raw", [b"", b"date,grade\n", b"\xff\xfe"], ids=["empty", "short header", "not utf-8"])
def test_a_bad_official_file_is_an_input_error(tmp_path: Path, cache: Path, raw: bytes, capsys) -> None:
    path = write(tmp_path / "evidence", "official.csv", raw)
    assert run(["compare", "--cache-dir", str(cache), "--official", str(path)]) == 2
    assert capsys.readouterr().err.startswith("error: ")


def test_a_missing_snapshot_and_a_missing_file_are_input_errors(tmp_path: Path, cache: Path, official: Path, capsys) -> None:
    assert run(["compare", "--cache-dir", str(tmp_path / "nothing"), "--official", str(official)]) == 2
    assert "no timetable snapshot" in capsys.readouterr().err
    assert run(["compare", "--cache-dir", str(cache), "--official", str(tmp_path / "evidence" / "gone.csv")]) == 2
    assert "cannot be read" in capsys.readouterr().err


def test_the_arguments_are_required() -> None:
    with pytest.raises(SystemExit) as caught:
        run(["compare"])
    assert caught.value.code == 2
    with pytest.raises(SystemExit):
        run(["record", "--cache-dir", "x", "--official", "y"])


# ================================================================== record


def test_a_clean_comparison_is_recorded_with_its_report(tmp_path: Path, cache: Path, official: Path, capsys) -> None:
    work = tmp_path / "out"
    cache_before = tree(cache)
    assert run(record_args(cache, official, work)) == 0
    out = capsys.readouterr().out
    report, record_file = (work / "report.json"), (work / "record.json")
    assert "recorded verification" in out and hashlib.sha256(report.read_bytes()).hexdigest() in out
    record = load_verification_record(record_file)
    (entry,) = record.entries
    assert entry.report_sha256 == hashlib.sha256(report.read_bytes()).hexdigest()
    assert entry.source_file_sha256 == hashlib.sha256(official.read_bytes()).hexdigest()
    assert entry.approvers == ("기술 담당", "데이터 담당") and entry.verified_on == D(2026, 11, 10) and len(entry.cells) == 7
    assert sorted(p.name for p in work.iterdir()) == ["record.json", "report.json"]  # no temporary file is left
    assert all(stat.S_IMODE(p.stat().st_mode) == 0o640 for p in work.iterdir())
    assert tree(cache) == cache_before  # the cache directory is only ever read


def test_what_was_recorded_is_what_the_gate_judges_a_day_by(tmp_path: Path, cache: Path, official: Path) -> None:
    run(record_args(cache, official, tmp_path / "out"))
    record = load_verification_record(tmp_path / "out" / "record.json")
    view = GateView(record, D(2026, 11, 11))
    held = ((1, "2-1 1111 P1"), (2, "2-1 1111 P2"), (3, "2-1 1111 P3"))

    def judge(day, status, entries):
        return view.after_lookup(2, "1", day, day, [(day, status, tuple(entries))])

    assert judge(D(2026, 11, 11), "OK", held) is None
    assert judge(D(2026, 11, 11), "OK", held[:2]) is GateReason.DATA_CHANGED
    assert judge(D(2026, 11, 17), "OK", held) is GateReason.DATE_NOT_VERIFIED  # next week: never compared
    assert judge(D(2026, 11, 15), "NO_DATA", ()) is None  # the Sunday the official file marked NO_LESSON
    assert judge(D(2026, 11, 22), "NO_DATA", ()) is GateReason.DATE_NOT_VERIFIED  # a Sunday it did not mention
    assert select_cell(record, D(2026, 11, 11), 2, "1", D(2026, 11, 15)).official == "NO_LESSON"


def test_nothing_is_recorded_while_a_difference_is_unexplained(tmp_path: Path, cache: Path, capsys) -> None:
    rows = week_like_neis(cache)
    rows[0] = (rows[0][0], 2, "1", "LESSON", 1, "다르게 적은 과목")
    path = write(tmp_path / "evidence", "official.csv", official_csv(rows))
    assert run(record_args(cache, path, tmp_path / "out")) == 1
    assert "no record was written" in capsys.readouterr().err
    assert not (tmp_path / "out").exists()


def test_a_record_needs_two_approvers_and_a_day_not_after_today(tmp_path: Path, cache: Path, official: Path, capsys) -> None:
    one = record_args(cache, official, tmp_path / "out")
    first = one.index("--approver")
    second = one.index("--approver", first + 1)
    del one[second : second + 2]  # drops the second `--approver NAME`
    assert run(one) == 2 and "approvers" in capsys.readouterr().err
    late = record_args(cache, official, tmp_path / "out2")
    late[late.index("--verified-on") + 1] = "2026-12-24"
    assert run(late) == 2 and "after today" in capsys.readouterr().err
    assert not (tmp_path / "out").exists() and not (tmp_path / "out2").exists()


def test_an_existing_record_is_never_overwritten_but_can_be_extended(tmp_path: Path, cache: Path, official: Path, capsys) -> None:
    work = tmp_path / "out"
    assert run(record_args(cache, official, work)) == 0
    first = (work / "record.json").read_bytes()
    assert run(record_args(cache, official, work)) == 2 and "never overwritten" in capsys.readouterr().err
    assert (work / "record.json").read_bytes() == first
    later = record_args(cache, official, work, ledger=work / "record.json")
    later[later.index("--verified-on") + 1] = "2026-11-11"
    later[later.index("--official-provided-on") + 1] = "2026-11-11"
    assert run(later) == 0
    assert [e.verified_on for e in load_verification_record(work / "record.json").entries] == [D(2026, 11, 10), D(2026, 11, 11)]


def test_a_ledger_to_extend_must_be_a_valid_record_for_the_same_school(tmp_path: Path, cache: Path, official: Path, capsys) -> None:
    junk = write(tmp_path / "out", "old.json", b'{"schema_version": 1}')
    args = record_args(cache, official, tmp_path / "out", ledger=junk)
    args[args.index("--out") + 1] = str(junk)
    assert run(args) == 2 and "cannot be extended" in capsys.readouterr().err
    assert junk.read_bytes() == b'{"schema_version": 1}'


def test_a_failed_write_leaves_the_old_file_whole_and_no_temporary_file(tmp_path: Path, cache: Path, official: Path, monkeypatch, capsys) -> None:
    work = tmp_path / "out"
    assert run(record_args(cache, official, work)) == 0
    before = tree(work)
    args = record_args(cache, official, work, ledger=work / "record.json")
    args[args.index("--verified-on") + 1] = "2026-11-11"
    args[args.index("--official-provided-on") + 1] = "2026-11-11"

    def broken(*_a, **_k):
        raise OSError(28, "No space left on device")

    monkeypatch.setattr(os, "replace", broken)
    assert run(args) == 2 and "file operation failed" in capsys.readouterr().err
    assert tree(work) == before  # the record as it was, and no half-written neighbour


def test_the_reader_of_a_file_being_replaced_never_sees_it_half_written(tmp_path: Path) -> None:
    target = tmp_path / "out" / "record.json"
    target.parent.mkdir()
    for size in (10, 200_000, 50, 300_000):
        cli._write_atomically(target, b"x" * size)
        assert len(target.read_bytes()) == size
    assert sorted(p.name for p in target.parent.iterdir()) == ["record.json"]


# ================================================================== keeping clear of the repository, NEIS and the key


def test_files_inside_the_repository_are_refused(tmp_path: Path, cache: Path, official: Path, capsys) -> None:
    inside = ROOT / "docs" / "timetable-evidence-should-not-exist.json"
    args = record_args(cache, official, tmp_path / "out")
    args[args.index("--report-out") + 1] = str(inside)
    assert run(args) == 2 and "outside the repository" in capsys.readouterr().err
    assert run(["compare", "--cache-dir", str(cache), "--official", str(ROOT / "README.md")]) == 2
    assert "outside the repository" in capsys.readouterr().err
    assert not inside.exists()


def test_the_tool_does_not_read_the_environment_or_reach_neis() -> None:
    forbidden_imports = ("neis_client", "NeisClient", "NeisConfig", "urllib", "http", "requests", "httpx", "socket", "subprocess")
    for path in (SCRIPT, ROOT / "src/dask/structured_lookup/timetable_comparison.py"):
        tree_ = ast.parse(path.read_text(encoding="utf-8"))
        names: set[str] = set()
        calls: set[str] = set()
        for node in ast.walk(tree_):
            if isinstance(node, ast.Import):
                names.update(alias.name for alias in node.names)
            elif isinstance(node, ast.ImportFrom):
                names.add(node.module or "")
                names.update(f"{node.module}.{alias.name}" for alias in node.names)
            elif isinstance(node, ast.Call):
                calls.add(node.func.attr if isinstance(node.func, ast.Attribute) else getattr(node.func, "id", ""))
        assert not [n for n in names if any(part in n.split(".") or n.endswith(part) for part in forbidden_imports)], (path.name, names)
        assert not {"getenv", "environ", "refresh", "urlopen"} & calls, path.name
        assert "NEIS_API_KEY" not in path.read_text(encoding="utf-8").replace("`NEIS_API_KEY`", "")
