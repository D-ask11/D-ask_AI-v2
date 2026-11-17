#!/usr/bin/env python3
"""Compare NEIS's timetable snapshot with the school's official timetable, and record a comparison that passed.

    timetable_compare.py compare --cache-dir DIR --official OFFICIAL.csv
                                 [--explain EXPLANATIONS.csv --approver NAME ... --confirm-explained N]
                                 [--report-out REPORT.json] [--format text|json]
    timetable_compare.py record  --cache-dir DIR --official OFFICIAL.csv --report-out REPORT.json --out RECORD.json
                                 --approver NAME --approver NAME ... --official-kind KIND
                                 --official-description TEXT --official-provided-by WHO --official-provided-on YYYY-MM-DD
                                 [--explain EXPLANATIONS.csv --confirm-explained N] [--ledger EXISTING.json]
                                 [--verified-on YYYY-MM-DD] [--keep-expired]

It reads the local snapshot (`DIR/timetable.json`) and files the operator brings. It never calls NEIS, never reads
`NEIS_API_KEY`, never writes into the cache directory and does not need the lock of `neis_refresh.py`.

The official file (UTF-8 CSV) has the header `date,grade,class,kind,period,subject`: one `LESSON` row per lesson
(`period` and `subject` given) and, for a class-day the school says has **no lessons**, one `NO_LESSON` row with
`period` and `subject` empty. A class-day the file does not mention is outside the verification: it is not compared
and never read as "no lessons". Text is compared exactly.

`compare` prints every difference with its `mismatch_id`; it changes nothing. A difference is *explained* only by a
row in the explanations file (`mismatch_id,reason,approved_by,approved_on`) whose `approved_by` is one of the
`--approver`s, and only when `--confirm-explained N` says N, the number of explanations the operator reviewed. The
file alone approves nothing.

`record` repeats the comparison and, only if every covered day matched or was explained and approved, writes the
report (`--report-out`, whose SHA-256 goes into the record) and the record (`--out`): one verification, added to
`--ledger` when given (verifications older than the record's shelf life are dropped unless `--keep-expired`).
`--out` is never overwritten unless it is the `--ledger` being extended. The record is checked with the parser the
server uses before it is written, and both files are written atomically (temporary file in the same directory,
fsync, rename; mode 0640).

Files named on the command line must lie **outside** this repository: an official timetable and the evidence of a
comparison are not committed. Whether anything compared was *really* the school's official timetable is the
operator's claim; the tool can only hold the files together and refuse to say "verified" without the people, the
source and a clean comparison.

Exit codes: 0 done (compare: nothing unexplained; record: written), 1 differences remain (nothing written),
2 usage, input or configuration error.
"""

from __future__ import annotations

import argparse
import datetime as dt
import os
import sys
import tempfile
from pathlib import Path

from dask.structured_lookup import TIMETABLE, JsonSnapshotStore
from dask.structured_lookup.timetable_comparison import (
    MAX_OFFICIAL_BYTES,
    Comparison,
    ComparisonError,
    Explanation,
    Resolution,
    build_entry,
    build_report,
    compare_official,
    merge_into_ledger,
    parse_explanations_csv,
    parse_official_csv,
    read_file,
    report_bytes,
    resolve_explanations,
    serialize_record,
)
from dask.structured_lookup.timetable_verification import (
    KST,
    VerificationRecordError,
    load_verification_record,
)

EXIT_OK = 0
EXIT_DIFFERENCES = 1
EXIT_INPUT = 2

REPOSITORY = Path(__file__).resolve().parents[1]


def _now() -> dt.datetime:
    """The tool's clock, in one place so that a test can set it."""
    return dt.datetime.now(KST)


class _Failure(Exception):
    """Something the operator has to fix; the message is printed and the exit code is 2."""


def _outside_repository(path: Path, what: str) -> Path:
    resolved = path.expanduser().resolve()
    if resolved == REPOSITORY or REPOSITORY in resolved.parents:
        raise _Failure(f"{what} must be outside the repository (it is evidence, not source): {path}")
    return resolved


def _date(text: str, what: str) -> dt.date:
    try:
        return dt.date.fromisoformat(text)
    except ValueError:
        raise _Failure(f"{what} must be YYYY-MM-DD") from None


def _write_atomically(path: Path, data: bytes) -> None:
    """Temporary file in the same directory, fsync, rename: a reader sees the old file or the new one."""
    directory = path.parent
    directory.mkdir(parents=True, exist_ok=True)
    handle, temporary = tempfile.mkstemp(prefix=f".{path.name}.", dir=directory)
    try:
        with os.fdopen(handle, "wb") as out:
            os.fchmod(out.fileno(), 0o640)
            out.write(data)
            out.flush()
            os.fsync(out.fileno())
        os.replace(temporary, path)
    except BaseException:
        try:
            os.unlink(temporary)
        except FileNotFoundError:
            pass
        raise
    fd = os.open(directory, os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def _approvers(args: argparse.Namespace) -> list[str]:
    return list(args.approver or [])


def _explanations(args: argparse.Namespace) -> tuple[Explanation, ...]:
    if args.explain is None:
        if args.confirm_explained not in (None, 0):
            raise _Failure("--confirm-explained was given without --explain")
        return ()
    return parse_explanations_csv(read_file(_outside_repository(args.explain, "the explanation file"), MAX_OFFICIAL_BYTES))


def _compare(args: argparse.Namespace, verified_on: dt.date) -> tuple[Comparison, Resolution]:
    official_path = _outside_repository(args.official, "the official file")
    comparison = compare_official(
        JsonSnapshotStore(args.cache_dir, TIMETABLE),
        parse_official_csv(read_file(official_path, MAX_OFFICIAL_BYTES)),
        now=_now(),
    )
    explanations = _explanations(args)
    resolution = resolve_explanations(
        comparison,
        explanations,
        approvers=_approvers(args),
        verified_on=verified_on,
        confirm_explained=args.confirm_explained,
    )
    return comparison, resolution


def _print_text(comparison: Comparison, resolution: Resolution) -> None:
    summary = build_report(comparison, resolution)["summary"]
    print(
        f"class-days compared: {summary['cells']}  matched: {summary['matched']}  "
        f"explained: {summary['explained']}  unexplained: {summary['unexplained']}"
    )
    explained = {m.mismatch_id for m, _ in resolution.explained}
    for mismatch in comparison.mismatches:
        mark = "explained" if mismatch.mismatch_id in explained else "UNEXPLAINED"
        where = f"{mismatch.grade}-{mismatch.class_name} {mismatch.date.isoformat()}"
        period = "" if mismatch.period is None else f" period {mismatch.period}"
        print(
            f"{mark}: {mismatch.mismatch_id} {mismatch.kind.value} {where}{period} "
            f"official={list(mismatch.official)} neis={list(mismatch.neis)}"
        )
    print("RESULT: " + ("every covered day matched or was explained and approved" if resolution.passed else "differences remain"))


def _cmd_compare(args: argparse.Namespace) -> int:
    verified_on = _date(args.verified_on, "--verified-on") if args.verified_on else _now().date()
    comparison, resolution = _compare(args, verified_on)
    report = build_report(comparison, resolution)
    if args.report_out is not None:
        _write_atomically(_outside_repository(args.report_out, "the report"), report_bytes(report))
    if args.format == "json":
        sys.stdout.write(report_bytes(report).decode("utf-8"))
    else:
        _print_text(comparison, resolution)
    return EXIT_OK if resolution.passed else EXIT_DIFFERENCES


def _cmd_record(args: argparse.Namespace) -> int:
    today = _now().date()
    verified_on = _date(args.verified_on, "--verified-on") if args.verified_on else today
    if verified_on > today:
        raise _Failure("--verified-on must not be after today")
    out = _outside_repository(args.out, "the record")
    ledger_path = None if args.ledger is None else _outside_repository(args.ledger, "the ledger")
    if out.exists() and out != ledger_path:
        raise _Failure("the record file exists: give it as --ledger to extend it (an existing record is never overwritten)")
    report_path = _outside_repository(args.report_out, "the report")
    comparison, resolution = _compare(args, verified_on)
    if not resolution.passed:
        _print_text(comparison, resolution)
        print("no record was written", file=sys.stderr)
        return EXIT_DIFFERENCES
    existing = None
    if ledger_path is not None:
        try:
            existing = load_verification_record(ledger_path)
        except VerificationRecordError as error:
            raise _Failure(f"the ledger cannot be extended: {error}") from None
    report = report_bytes(build_report(comparison, resolution))
    entry = build_entry(
        comparison,
        resolution,
        report=report,
        verified_on=verified_on,
        approvers=_approvers(args),
        source_kind=args.official_kind,
        source_description=args.official_description,
        source_provided_by=args.official_provided_by,
        source_provided_on=_date(args.official_provided_on, "--official-provided-on"),
    )
    document = merge_into_ledger(
        entry,
        atpt_code=comparison.atpt_code,
        school_code=comparison.school_code,
        existing=existing,
        today=today,
        keep_expired=args.keep_expired,
    )
    _write_atomically(report_path, report)
    _write_atomically(out, serialize_record(document).encode("utf-8"))
    print(f"recorded verification {entry['verification_id']}: {len(entry['cells'])} class-days, "
          f"{len(entry['comparison']['explained_mismatches'])} explained differences")
    print(f"report sha256: {entry['comparison']['report_sha256']}")
    return EXIT_OK


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="timetable_compare.py", description="Compare NEIS's timetable with the official one.")
    sub = parser.add_subparsers(dest="command", required=True)
    for name in ("compare", "record"):
        p = sub.add_parser(name)
        p.add_argument("--cache-dir", type=Path, required=True)
        p.add_argument("--official", type=Path, required=True)
        p.add_argument("--explain", type=Path)
        p.add_argument("--confirm-explained", type=int)
        p.add_argument("--approver", action="append")
        p.add_argument("--verified-on")
        p.add_argument("--report-out", type=Path, required=(name == "record"))
        if name == "compare":
            p.add_argument("--format", choices=["text", "json"], default="text")
        else:
            p.add_argument("--out", type=Path, required=True)
            p.add_argument("--ledger", type=Path)
            p.add_argument("--keep-expired", action="store_true")
            p.add_argument("--official-kind", required=True)
            p.add_argument("--official-description", required=True)
            p.add_argument("--official-provided-by", required=True)
            p.add_argument("--official-provided-on", required=True)
    return parser


def main(argv: list[str] | None = None) -> int:
    args = _parser().parse_args(argv)
    try:
        return _cmd_compare(args) if args.command == "compare" else _cmd_record(args)
    except (_Failure, ComparisonError) as error:
        print(f"error: {error}", file=sys.stderr)
        return EXIT_INPUT
    except OSError as error:
        print(f"error: a file operation failed ({type(error).__name__}, errno {error.errno})", file=sys.stderr)
        return EXIT_INPUT


if __name__ == "__main__":
    sys.exit(main())
