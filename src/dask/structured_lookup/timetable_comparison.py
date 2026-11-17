"""Compare NEIS's timetable with the school's official one, day by day, and make the verification record from it.

Nothing here calls NEIS or needs `NEIS_API_KEY`: it reads the local snapshot (`<cache>/timetable.json`) and an
official timetable the operator brings. The pieces, in the order the tool uses them:

1. `parse_official_csv` — the official timetable, one row per lesson. Header exactly
   `date,grade,class,kind,period,subject`. `kind` is `LESSON` (period and subject given) or `NO_LESSON` (both empty):
   **the official timetable saying, explicitly, that the class has no lessons that day.** A class-day the file does
   not mention is *outside the verification* — it is never read as "no lessons", and the snapshot is not compared for
   it. Text is exact: nothing is trimmed or normalised, so a difference in spelling is a difference.
2. `compare_official` — for each class-day the official file covers, what the snapshot (read through the same
   `TimetableLookup` the chat path uses, so a class and a day resolve exactly as they are served) holds, and every
   difference, each with a stable `mismatch_id`. A day NEIS cannot answer for (not registered yet, outside its window,
   no such class) is a difference nobody can explain away.
3. `resolve_explanations` — a difference becomes *explained* only through a row in the explanation file naming its
   `mismatch_id`, with a reason, **a person who approved it who is also an approver of the verification**, and the
   day they did. Some differences are the nature of the day and cannot be accepted by anyone: NEIS cannot answer
   for it, has no such class, has rows on a day the school says has no lessons, or none on a day it says has
   lessons (a lookup would serve a day the official timetable contradicts). The file's existence approves nothing; an explanation that fits no current difference (the data
   moved on) is an error; and the operator must state how many explanations they reviewed (`confirm_explained`) —
   a number that is not the number of explanations is refused.
4. `build_report` / `build_entry` / `merge_into_ledger` — the deterministic report (its SHA-256 goes into the record),
   the verification, and the ledger it is added to (older verifications that expired are dropped, the others kept).

A record is only made when every covered day matched or was explained *and approved*: `build_entry` refuses
otherwise, and the result is parsed back with the same parser the server uses before it is written.
"""

from __future__ import annotations

import csv
import datetime as dt
import hashlib
import io
import json
import re
from collections import defaultdict
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from dask.structured_lookup.errors import SnapshotCorruptError
from dask.structured_lookup.snapshot import TIMETABLE, JsonSnapshotStore, Snapshot
from dask.structured_lookup.timetable_lookup import (
    TimetableDayStatus,
    TimetableLookup,
    TimetableStatus,
    normalize_class_name,
)
from dask.structured_lookup.timetable_verification import (
    MAX_CELLS,
    MAX_ENTRIES,
    MAX_EXPLAINED,
    MAX_VERIFICATION_AGE_DAYS,
    MIN_APPROVERS,
    SCHEMA_VERSION,
    MismatchKind,
    TimetableVerification,
    cell_digest,
    parse_verification_record,
)

__all__ = [
    "OFFICIAL_COLUMNS",
    "CellComparison",
    "Comparison",
    "ComparisonError",
    "Explanation",
    "Mismatch",
    "OfficialCell",
    "OfficialTimetable",
    "Resolution",
    "build_entry",
    "build_report",
    "compare_official",
    "merge_into_ledger",
    "parse_explanations_csv",
    "parse_official_csv",
    "read_file",
    "report_bytes",
    "resolve_explanations",
    "serialize_record",
]

OFFICIAL_COLUMNS = ("date", "grade", "class", "kind", "period", "subject")
EXPLANATION_COLUMNS = ("mismatch_id", "reason", "approved_by", "approved_on")
MAX_OFFICIAL_BYTES = 5 * 1024 * 1024
MAX_OFFICIAL_ROWS = 50_000
MAX_PERIOD = 15
REPORT_SCHEMA = 1
_SHA256 = re.compile(r"^[0-9a-f]{64}$")


class ComparisonError(ValueError):
    """The comparison cannot be made or recorded. Messages name the rule (and a line number), not secrets."""


# ------------------------------------------------------------------------------------ the official file


@dataclass(frozen=True, slots=True)
class OfficialCell:
    """One class on one day as the official timetable states it. `entries` is empty exactly for `NO_LESSON`."""

    grade: int
    class_name: str
    date: dt.date
    no_lesson: bool
    entries: tuple[tuple[int, str], ...]  # (period, subject), every row kept, sorted

    @property
    def key(self) -> tuple[int, str, dt.date]:
        return (self.grade, self.class_name, self.date)

    @property
    def official(self) -> str:
        return "NO_LESSON" if self.no_lesson else "LESSONS"


@dataclass(frozen=True, slots=True)
class OfficialTimetable:
    cells: tuple[OfficialCell, ...]
    sha256: str  # of the file's bytes
    rows: int


def _lines(text: str) -> list[list[str]]:
    try:
        return list(csv.reader(io.StringIO(text, newline="")))
    except csv.Error:
        raise ComparisonError("the official file is not valid CSV") from None


def parse_official_csv(raw: bytes) -> OfficialTimetable:
    """The official timetable. Every rule failing is an error; nothing is repaired, trimmed or guessed."""
    if len(raw) > MAX_OFFICIAL_BYTES:
        raise ComparisonError(f"the official file is larger than {MAX_OFFICIAL_BYTES} bytes")
    try:
        text = raw.decode("utf-8-sig")
    except UnicodeDecodeError:
        raise ComparisonError("the official file is not UTF-8") from None
    lines = _lines(text)
    if not lines or tuple(lines[0]) != OFFICIAL_COLUMNS:
        raise ComparisonError(f"the official file's header must be exactly {','.join(OFFICIAL_COLUMNS)}")
    body = lines[1:]
    if not body:
        raise ComparisonError("the official file has no rows")
    if len(body) > MAX_OFFICIAL_ROWS:
        raise ComparisonError(f"the official file has more than {MAX_OFFICIAL_ROWS} rows")

    lessons: dict[tuple[int, str, dt.date], list[tuple[int, str]]] = defaultdict(list)
    off_days: set[tuple[int, str, dt.date]] = set()
    for number, row in enumerate(body, start=2):
        if len(row) != len(OFFICIAL_COLUMNS):
            raise ComparisonError(f"line {number}: expected {len(OFFICIAL_COLUMNS)} fields")
        date_text, grade_text, class_text, kind, period_text, subject = row
        try:
            date = dt.date.fromisoformat(date_text)
        except ValueError:
            raise ComparisonError(f"line {number}: date must be YYYY-MM-DD") from None
        if not re.fullmatch(r"\d{4}-\d{2}-\d{2}", date_text):
            raise ComparisonError(f"line {number}: date must be YYYY-MM-DD")
        if not re.fullmatch(r"[1-3]", grade_text):
            raise ComparisonError(f"line {number}: grade must be 1, 2 or 3")
        name = normalize_class_name(class_text)
        if not name:
            raise ComparisonError(f"line {number}: class must not be blank")
        key = (int(grade_text), name, date)
        if kind == "NO_LESSON":
            if period_text or subject:
                raise ComparisonError(f"line {number}: NO_LESSON takes no period and no subject")
            off_days.add(key)
        elif kind == "LESSON":
            if not re.fullmatch(r"\d{1,2}", period_text) or int(period_text) > MAX_PERIOD:
                raise ComparisonError(f"line {number}: period must be a number from 0 to {MAX_PERIOD}")
            if not subject.strip() or "\x00" in subject:
                raise ComparisonError(f"line {number}: a lesson needs a subject")
            lessons[key].append((int(period_text), subject))  # verbatim
        else:
            raise ComparisonError(f"line {number}: kind must be LESSON or NO_LESSON")
    if off_days & set(lessons):
        raise ComparisonError("a class-day is both NO_LESSON and has lessons")
    cells = [
        OfficialCell(*key, no_lesson=False, entries=tuple(sorted(entries))) for key, entries in lessons.items()
    ] + [OfficialCell(*key, no_lesson=True, entries=()) for key in off_days]
    cells.sort(key=lambda cell: cell.key)
    return OfficialTimetable(tuple(cells), hashlib.sha256(raw).hexdigest(), len(body))


# ------------------------------------------------------------------------------------ the comparison


@dataclass(frozen=True, slots=True)
class Mismatch:
    kind: MismatchKind
    grade: int
    class_name: str
    date: dt.date
    period: int | None
    official: tuple[str, ...]  # the official subjects (of the period, or of the day for OFFICIAL_NO_LESSON: none)
    neis: tuple[str, ...]      # what NEIS holds, same scope

    @property
    def mismatch_id(self) -> str:
        """Stable name of exactly this difference: another value on the same day is another id, so an
        explanation cannot cover something it was not written for."""
        payload = {
            "kind": self.kind.value, "grade": self.grade, "class_name": self.class_name,
            "date": self.date.isoformat(), "period": self.period,
            "official": list(self.official), "neis": list(self.neis),
        }
        text = json.dumps(payload, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
        return hashlib.sha256(text.encode("utf-8")).hexdigest()


@dataclass(frozen=True, slots=True)
class CellComparison:
    official: OfficialCell
    neis_entries: tuple[tuple[int, str], ...] | None  # None: NEIS cannot answer for the day
    mismatches: tuple[Mismatch, ...]

    @property
    def neis_sha256(self) -> str | None:
        if self.neis_entries is None:
            return None
        return cell_digest(self.official.grade, self.official.class_name, self.official.date, self.neis_entries)


@dataclass(frozen=True, slots=True)
class Comparison:
    official: OfficialTimetable
    cells: tuple[CellComparison, ...]
    atpt_code: str
    school_code: str
    snapshot_created_at: dt.datetime
    snapshot_last_success_at: dt.datetime
    snapshot_content_sha256: str

    @property
    def mismatches(self) -> tuple[Mismatch, ...]:
        return tuple(m for cell in self.cells for m in cell.mismatches)


def _by_period(entries: Iterable[tuple[int, str]]) -> dict[int, list[str]]:
    grouped: dict[int, list[str]] = defaultdict(list)
    for period, subject in entries:
        grouped[period].append(subject)
    return {period: sorted(subjects) for period, subjects in grouped.items()}


def _compare_cell(official: OfficialCell, neis: tuple[tuple[int, str], ...]) -> tuple[Mismatch, ...]:
    g, c, d = official.grade, official.class_name, official.date
    if official.no_lesson:
        if neis:
            return (Mismatch(MismatchKind.OFFICIAL_NO_LESSON, g, c, d, None, (), tuple(s for _, s in sorted(neis))),)
        return ()
    if not neis:  # the school has lessons that day and NEIS has none: the day itself differs, not one period of it
        return (Mismatch(MismatchKind.NEIS_NO_ROWS, g, c, d, None, tuple(s for _, s in official.entries), ()),)
    want, have = _by_period(official.entries), _by_period(neis)
    found: list[Mismatch] = []
    for period in sorted(set(want) | set(have)):
        left, right = want.get(period, []), have.get(period, [])
        if left == right:
            continue
        kind = (
            MismatchKind.ONLY_IN_OFFICIAL if not right
            else MismatchKind.ONLY_IN_NEIS if not left
            else MismatchKind.SUBJECT_DIFFERENT
        )
        found.append(Mismatch(kind, g, c, d, period, tuple(left), tuple(right)))
    return tuple(found)


def _unknown(official: OfficialCell, kind: MismatchKind) -> CellComparison:
    mismatch = Mismatch(kind, official.grade, official.class_name, official.date, None, tuple(s for _, s in official.entries), ())
    return CellComparison(official, None, (mismatch,))


def compare_official(
    store: JsonSnapshotStore, official: OfficialTimetable, *, now: dt.datetime
) -> Comparison:
    """Compare every class-day `official` covers with the snapshot in `store`, read as the chat path reads it.

    A snapshot that cannot be served (missing, corrupt, older than the lookup's refusal limit) is an error: a
    comparison against data nobody would be served proves nothing.
    """
    if now.tzinfo is None:
        raise ValueError("now must be timezone-aware")
    try:
        snapshot: Snapshot | None = store.load()
    except (SnapshotCorruptError, UnicodeDecodeError, RecursionError):
        raise ComparisonError("the timetable snapshot is corrupt") from None
    if snapshot is None or snapshot.dataset != TIMETABLE.name:
        raise ComparisonError("there is no timetable snapshot to compare")
    lookup = TimetableLookup(store, clock=lambda: now)

    cells: list[CellComparison] = []
    by_class: dict[tuple[int, str], list[OfficialCell]] = defaultdict(list)
    for cell in official.cells:
        by_class[(cell.grade, cell.class_name)].append(cell)
    for (grade, name), wanted in sorted(by_class.items()):
        dates = sorted(cell.date for cell in wanted)
        needed = {cell.date: cell for cell in wanted}
        # The lookup answers at most 31 days at a time; ask for each stretch that holds wanted days.
        first = dates[0]
        while first <= dates[-1]:
            last = min(first + dt.timedelta(days=30), dates[-1])
            result = lookup.for_range(first, last, grade, name)
            if result.status in (TimetableStatus.CACHE_UNAVAILABLE, TimetableStatus.STALE_REFUSED):
                raise ComparisonError(f"the timetable snapshot cannot be served ({result.status.value})")
            if result.status is TimetableStatus.CLASS_NOT_FOUND:
                cells.extend(_unknown(needed[d], MismatchKind.CLASS_NOT_IN_NEIS) for d in dates if first <= d <= last)
            else:
                for day in result.days:
                    cell = needed.get(day.date)
                    if cell is None:
                        continue
                    if day.status is TimetableDayStatus.OK:
                        neis = tuple(sorted((e.period, e.subject) for e in day.entries))
                        cells.append(CellComparison(cell, neis, _compare_cell(cell, neis)))
                    elif day.status is TimetableDayStatus.NO_DATA:
                        cells.append(CellComparison(cell, (), _compare_cell(cell, ())))
                    else:  # not registered yet, or outside the window: NEIS cannot answer
                        cells.append(_unknown(cell, MismatchKind.NEIS_UNKNOWN))
            first = last + dt.timedelta(days=1)
    cells.sort(key=lambda c: c.official.key)
    return Comparison(
        official=official,
        cells=tuple(cells),
        atpt_code=snapshot.atpt_code,
        school_code=snapshot.school_code,
        snapshot_created_at=snapshot.created_at,
        snapshot_last_success_at=snapshot.last_success_at,
        snapshot_content_sha256=snapshot.content_sha256,
    )


# ------------------------------------------------------------------------------------ explanations


@dataclass(frozen=True, slots=True)
class Explanation:
    mismatch_id: str
    reason: str
    approved_by: str
    approved_on: dt.date


def parse_explanations_csv(raw: bytes) -> tuple[Explanation, ...]:
    """The explanation file: header `mismatch_id,reason,approved_by,approved_on`, one row per difference."""
    try:
        text = raw.decode("utf-8-sig")
    except UnicodeDecodeError:
        raise ComparisonError("the explanation file is not UTF-8") from None
    lines = _lines(text)
    if not lines or tuple(lines[0]) != EXPLANATION_COLUMNS:
        raise ComparisonError(f"the explanation file's header must be exactly {','.join(EXPLANATION_COLUMNS)}")
    found: list[Explanation] = []
    for number, row in enumerate(lines[1:], start=2):
        if len(row) != len(EXPLANATION_COLUMNS):
            raise ComparisonError(f"explanation line {number}: expected {len(EXPLANATION_COLUMNS)} fields")
        mismatch_id, reason, approved_by, approved_on = row
        if not _SHA256.match(mismatch_id):
            raise ComparisonError(f"explanation line {number}: mismatch_id must be a lower-case hex SHA-256")
        if not reason.strip() or len(reason) > 200 or not approved_by.strip() or len(approved_by) > 200:
            raise ComparisonError(f"explanation line {number}: a reason and an approver (at most 200 characters) are required")
        try:
            day = dt.date.fromisoformat(approved_on)
        except ValueError:
            raise ComparisonError(f"explanation line {number}: approved_on must be YYYY-MM-DD") from None
        found.append(Explanation(mismatch_id, reason, approved_by, day))
    if len(found) > MAX_EXPLAINED:
        raise ComparisonError(f"at most {MAX_EXPLAINED} explanations")
    return tuple(found)


@dataclass(frozen=True, slots=True)
class Resolution:
    explained: tuple[tuple[Mismatch, Explanation], ...]
    unexplained: tuple[Mismatch, ...]

    @property
    def passed(self) -> bool:
        return not self.unexplained


def resolve_explanations(
    comparison: Comparison,
    explanations: Sequence[Explanation],
    *,
    approvers: Sequence[str],
    verified_on: dt.date,
    confirm_explained: int | None,
) -> Resolution:
    """Which differences are explained *and approved*. A mistake in the explanations is an error, not a pass:
    an unknown id, an id twice, a difference nobody can explain, an approver who is not an approver of the
    verification, an approval dated after the verification or before the official source, and a confirmed count
    that is not the number of explanations."""
    by_id = {m.mismatch_id: m for m in comparison.mismatches}
    approver_names = {a.strip().casefold() for a in approvers}
    seen: set[str] = set()
    pairs: list[tuple[Mismatch, Explanation]] = []
    for explanation in explanations:
        mismatch = by_id.get(explanation.mismatch_id)
        if mismatch is None:
            raise ComparisonError("an explanation names a difference that does not exist now (the data or the file changed)")
        if explanation.mismatch_id in seen:
            raise ComparisonError("a difference is explained twice")
        seen.add(explanation.mismatch_id)
        if not mismatch.kind.explainable:
            raise ComparisonError(f"a difference of kind {mismatch.kind.value} cannot be explained")
        if explanation.approved_by.strip().casefold() not in approver_names:
            raise ComparisonError("an explanation is approved by someone who is not an approver of the verification")
        if explanation.approved_on > verified_on:
            raise ComparisonError("an explanation is approved after the verification day")
        pairs.append((mismatch, explanation))
    if pairs and confirm_explained != len(pairs):
        raise ComparisonError(
            f"{len(pairs)} explained differences must each be reviewed: pass --confirm-explained {len(pairs)}"
        )
    unexplained = tuple(m for m in comparison.mismatches if m.mismatch_id not in seen)
    return Resolution(tuple(pairs), unexplained)


# ------------------------------------------------------------------------------------ the report


def _mismatch_json(mismatch: Mismatch, explanation: Explanation | None) -> dict[str, Any]:
    return {
        "mismatch_id": mismatch.mismatch_id,
        "kind": mismatch.kind.value,
        "grade": mismatch.grade,
        "class_name": mismatch.class_name,
        "date": mismatch.date.isoformat(),
        "period": mismatch.period,
        "official": list(mismatch.official),
        "neis": list(mismatch.neis),
        "status": "UNEXPLAINED" if explanation is None else "EXPLAINED",
        "explanation": None
        if explanation is None
        else {
            "reason": explanation.reason,
            "approved_by": explanation.approved_by,
            "approved_on": explanation.approved_on.isoformat(),
        },
    }


def build_report(comparison: Comparison, resolution: Resolution) -> dict[str, Any]:
    """The evidence. Deterministic: the same inputs give the same bytes (no clock in it)."""
    explained = {m.mismatch_id: e for m, e in resolution.explained}
    cells = []
    for cell in comparison.cells:
        ids = {m.mismatch_id for m in cell.mismatches}
        status = "MATCH" if not ids else ("EXPLAINED" if ids <= explained.keys() else "MISMATCH")
        cells.append(
            {
                "grade": cell.official.grade, "class_name": cell.official.class_name,
                "date": cell.official.date.isoformat(), "official": cell.official.official,
                "neis_entries_sha256": cell.neis_sha256, "status": status,
            }
        )
    mismatches = [_mismatch_json(m, explained.get(m.mismatch_id)) for m in comparison.mismatches]
    return {
        "report_schema_version": REPORT_SCHEMA,
        "official_file": {"sha256": comparison.official.sha256, "rows": comparison.official.rows},
        "snapshot": {
            "atpt_code": comparison.atpt_code, "school_code": comparison.school_code,
            "created_at": comparison.snapshot_created_at.isoformat(),
            "last_success_at": comparison.snapshot_last_success_at.isoformat(),
            "content_sha256": comparison.snapshot_content_sha256,
        },
        "summary": {
            "cells": len(cells),
            "matched": sum(c["status"] == "MATCH" for c in cells),
            "explained": len(resolution.explained),
            "unexplained": len(resolution.unexplained),
            "passed": resolution.passed,
        },
        "cells": cells,
        "mismatches": mismatches,
    }


def report_bytes(report: Mapping[str, Any]) -> bytes:
    return (json.dumps(report, ensure_ascii=False, sort_keys=True, indent=1) + "\n").encode("utf-8")


# ------------------------------------------------------------------------------------ the record


def build_entry(
    comparison: Comparison,
    resolution: Resolution,
    *,
    report: bytes,
    verified_on: dt.date,
    approvers: Sequence[str],
    source_kind: str,
    source_description: str,
    source_provided_by: str,
    source_provided_on: dt.date,
    verification_id: str | None = None,
) -> dict[str, Any]:
    """One verification as the record holds it. Refuses unless every covered day matched or was explained and
    approved, and unless the people and the official source are named: a record is the claim that a comparison
    was made and accepted by two people, so it is not made from less."""
    if not resolution.passed:
        raise ComparisonError(f"{len(resolution.unexplained)} differences are not explained: no record is made")
    if len({a.strip().casefold() for a in approvers}) < MIN_APPROVERS:
        raise ComparisonError(f"at least {MIN_APPROVERS} different approvers are required")
    if not comparison.cells or len(comparison.cells) > MAX_CELLS:
        raise ComparisonError(f"a verification covers 1 to {MAX_CELLS} class-days")
    if any(cell.neis_entries is None for cell in comparison.cells):
        raise ComparisonError("a day NEIS cannot answer for is in the comparison: no record is made")
    report_sha = hashlib.sha256(report).hexdigest()
    identifier = verification_id or f"v{verified_on:%Y%m%d}-{report_sha[:12]}"
    return {
        "verification_id": identifier,
        "result": "PASS",
        "verified_on": verified_on.isoformat(),
        "approvers": list(approvers),
        "official_source": {
            "kind": source_kind,
            "description": source_description,
            "provided_by": source_provided_by,
            "provided_on": source_provided_on.isoformat(),
            "file_sha256": comparison.official.sha256,
        },
        "comparison": {
            "cells_compared": len(comparison.cells),
            "unexplained_mismatches": 0,
            "explained_mismatches": [
                {
                    "mismatch_id": m.mismatch_id, "kind": m.kind.value, "grade": m.grade, "class_name": m.class_name,
                    "date": m.date.isoformat(), "period": m.period, "reason": e.reason,
                    "approved_by": e.approved_by, "approved_on": e.approved_on.isoformat(),
                }
                for m, e in resolution.explained
            ],
            "report_sha256": report_sha,
        },
        "snapshot": {
            "created_at": comparison.snapshot_created_at.isoformat(),
            "content_sha256": comparison.snapshot_content_sha256,
        },
        "cells": [
            {
                "grade": cell.official.grade, "class_name": cell.official.class_name,
                "date": cell.official.date.isoformat(), "official": cell.official.official,
                "entries_sha256": cell.neis_sha256,
            }
            for cell in comparison.cells
        ],
    }


def merge_into_ledger(
    entry: Mapping[str, Any],
    *,
    atpt_code: str,
    school_code: str,
    existing: TimetableVerification | None,
    today: dt.date,
    keep_expired: bool = False,
) -> dict[str, Any]:
    """The record document with `entry` added to `existing`'s verifications.

    Verifications that have expired are dropped (unless `keep_expired`) so the ledger does not grow without bound;
    a school that differs from the ledger's, a repeated id and a ledger over `MAX_ENTRIES` are errors. The
    document is parsed with the server's parser before it is returned, so what is written is what will be read.
    """
    carried: list[dict[str, Any]] = []
    if existing is not None:
        if not existing.check_school(atpt_code, school_code):
            raise ComparisonError("the existing record was made for another school")
        document = json.loads(serialize_record(_to_document(existing)))
        for old in document["verifications"]:
            age = (today - dt.date.fromisoformat(old["verified_on"])).days
            if keep_expired or age < MAX_VERIFICATION_AGE_DAYS:
                carried.append(old)
        if any(old["verification_id"] == entry["verification_id"] for old in carried):
            raise ComparisonError("the existing record already has this verification_id")
    document = {
        "schema_version": SCHEMA_VERSION,
        "school": {"atpt_code": atpt_code, "school_code": school_code},
        "verifications": [*carried, dict(entry)],
    }
    if len(document["verifications"]) > MAX_ENTRIES:
        raise ComparisonError(f"a record holds at most {MAX_ENTRIES} verifications")
    try:
        parse_verification_record(json.loads(serialize_record(document)))
    except ValueError as error:
        raise ComparisonError(f"the record would not be valid: {error}") from None
    return document


def _to_document(record: TimetableVerification) -> dict[str, Any]:
    return {
        "schema_version": SCHEMA_VERSION,
        "school": {"atpt_code": record.atpt_code, "school_code": record.school_code},
        "verifications": [
            {
                "verification_id": e.verification_id, "result": "PASS", "verified_on": e.verified_on.isoformat(),
                "approvers": list(e.approvers),
                "official_source": {
                    "kind": e.source_kind, "description": e.source_description, "provided_by": e.source_provided_by,
                    "provided_on": e.source_provided_on.isoformat(), "file_sha256": e.source_file_sha256,
                },
                "comparison": {
                    "cells_compared": len(e.cells), "unexplained_mismatches": 0,
                    "explained_mismatches": [
                        {
                            "mismatch_id": x.mismatch_id, "kind": x.kind.value, "grade": x.grade,
                            "class_name": x.class_name, "date": x.date.isoformat(), "period": x.period,
                            "reason": x.reason, "approved_by": x.approved_by, "approved_on": x.approved_on.isoformat(),
                        }
                        for x in e.explained
                    ],
                    "report_sha256": e.report_sha256,
                },
                "snapshot": {"created_at": e.snapshot_created_at.isoformat(), "content_sha256": e.snapshot_content_sha256},
                "cells": [
                    {"grade": c.grade, "class_name": c.class_name, "date": c.date.isoformat(),
                     "official": c.official, "entries_sha256": c.entries_sha256}
                    for c in e.cells
                ],
            }
            for e in record.entries
        ],
    }


def serialize_record(document: Mapping[str, Any]) -> str:
    return json.dumps(document, ensure_ascii=False, sort_keys=True, indent=1) + "\n"


def read_file(path: Path, limit: int) -> bytes:
    """A bounded read of an operator's file."""
    try:
        with open(path, "rb") as handle:
            data = handle.read(limit + 1)
    except OSError:
        raise ComparisonError("a file cannot be read") from None
    if len(data) > limit:
        raise ComparisonError(f"a file is larger than {limit} bytes")
    return data

