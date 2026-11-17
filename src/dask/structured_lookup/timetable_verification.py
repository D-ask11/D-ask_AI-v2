"""The record that NEIS's timetable was compared with the school's official one — and the gate it opens (schema v2).

D-ask serves a class timetable only for the days a person has compared with the school's own timetable and written
down that they agreed. A flag alone must never be enough, and neither must a record that once matched a snapshot
that has since moved on. So the serving path takes a `VerificationGate`, built over a **verification record file**
(`DASK_STRUCTURED_TIMETABLE_VERIFICATION_FILE`), and serves nothing it cannot match to a verified day.

The record is a **ledger**: one or more *verifications*, each the result of one comparison. A verification holds

    verification_id    a name for it (unique in the ledger)
    verified_on        the day the comparison was finished; it expires `MAX_VERIFICATION_AGE_DAYS` later
    approvers          at least two different people who accept it
    official_source    what NEIS was compared with: kind, description, provided_by, provided_on, file_sha256
    comparison         cells compared, unexplained mismatches (must be 0), the explained ones one by one (each
                       with who approved it), and the SHA-256 of the comparison report that holds the evidence
    snapshot           the snapshot the comparison was made on — evidence only, never compared at request time
    cells              the verified days: for each (grade, class, date) whether the official timetable had
                       lessons or said explicitly that there are none, and `entries_sha256`, the digest of what
                       NEIS holds for that day

**What is verified is a day of a class, nothing wider.** A date the official file does not mention is *not in the
scope*: it is never read as "no lessons". Only a day the official file marks `NO_LESSON` is a verified day without
lessons. The digest (`cell_digest`) is over every `(period, subject)` of the day — the content a lookup serves,
duplicates kept, in a fixed order — bound to the grade, class and date, so a digest cannot be moved to another day
and a change to any served value changes it. The snapshot as a whole is not compared: its hash changes whenever the
rolling window moves, and that must not close days whose own content has not changed.

**Only verified days are answered, and only while NEIS still holds what was verified.** A day asked for that no
usable verification holds is `DATE_NOT_VERIFIED` — whether NEIS has rows for it or none, whether it lies inside the
window or outside it: "not covered" is never answered as "nothing there". A day verified as `LESSONS` is answered only
while NEIS holds rows with the verified digest; a day verified as `NO_LESSON` only while NEIS holds no rows for a day
it can answer for. Anything else the gate calls `DATA_CHANGED`. So with the gate in place a lookup is answered with
`OK` (verified lessons) or `NO_DATA` (verified no-lesson day), never with `NOT_YET_PUBLISHED`, `OUT_OF_WINDOW` or
`CLASS_NOT_FOUND`: those describe days nobody could have verified. One day that is not answered closes the request.

**Which verification decides a day.** Only verifications that are *usable today* count (`verified_on` not after today
and less than `MAX_VERIFICATION_AGE_DAYS` days ago — the count is closed: exactly that old is already expired). Among
those that hold the day, the one with the **latest `verified_on`** decides: a newer comparison supersedes an older
one even when the older one agrees with the data as it is now. If several verifications share that latest date and
do not agree on the digest, the day is in **conflict** and closed. A verification that is not usable is ignored
when another one is; when none is, the gate says why (expired, or dated after today).

**The record file is read again whenever it changes** (`VerificationRecordFile`): by inode, modification time and
size, so replacing it atomically takes effect without a restart. A request judges against *one* loaded version of it
(`VerificationGate.view()`), whatever happens to the file meanwhile. A new file that cannot be used closes the gate
(`RECORD_UNUSABLE`, logged once per version of the file); it does not fall back to the version before.

What the record is not. It is a file an operator writes, not a signature: anyone who can write the file can write a
false record. It makes enabling the feature an explicit, auditable act that names its evidence; a typo or a copied
flag cannot do it, and `scripts/timetable_compare.py` produces a record only from a real comparison. Nothing here
checks the evidence report or the official file themselves.

A closed gate is not a failure of a source: the feature is simply not verified for what was asked. The serving
path decides what to say (`GateReason` says why, for the log).
"""

from __future__ import annotations

import datetime as dt
import hashlib
import json
import logging
import os
import re
import threading
from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass
from enum import StrEnum
from typing import Any
from zoneinfo import ZoneInfo

from dask.structured_lookup.timetable_lookup import normalize_class_name

__all__ = [
    "MAX_ENTRIES",
    "MAX_VERIFICATION_AGE_DAYS",
    "MIN_APPROVERS",
    "RECORD_MAX_BYTES",
    "SCHEMA_VERSION",
    "CellSelection",
    "ExplainedMismatch",
    "GateReason",
    "GateView",
    "MismatchKind",
    "TimetableVerification",
    "VerificationEntry",
    "VerificationGate",
    "VerificationRecordError",
    "VerificationRecordFile",
    "VerifiedCell",
    "cell_digest",
    "load_verification_record",
    "parse_verification_record",
    "record_problem",
    "select_cell",
    "usable_entries",
]

_logger = logging.getLogger("dask.structured_lookup.timetable_verification")

KST = ZoneInfo("Asia/Seoul")
SCHEMA_VERSION = 2
MAX_VERIFICATION_AGE_DAYS = 90  # a timetable is per semester and changes within it: a verification has a shelf life
MIN_APPROVERS = 2
RECORD_MAX_BYTES = 512 * 1024
MAX_ENTRIES = 30  # verifications in one ledger; older ones are pruned by the tool
MAX_CELLS = 5000  # days in one verification
MAX_EXPLAINED = 500
_TEXT_MAX = 200

_DATE = re.compile(r"^\d{4}-\d{2}-\d{2}$")
_SHA256 = re.compile(r"^[0-9a-f]{64}$")
_ID = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{7,63}$")
_OFFICIAL = ("LESSONS", "NO_LESSON")


class VerificationRecordError(ValueError):
    """The record cannot be used. Messages name the field and the rule, never a value from the file."""


class MismatchKind(StrEnum):
    """How NEIS and the official timetable differ on one day. Defined here because a record names them."""

    ONLY_IN_OFFICIAL = "ONLY_IN_OFFICIAL"      # the official timetable has a subject in a period NEIS lacks
    ONLY_IN_NEIS = "ONLY_IN_NEIS"              # NEIS has a subject in a period the official timetable lacks
    SUBJECT_DIFFERENT = "SUBJECT_DIFFERENT"    # both have the period, with other subjects (or other numbers of them)
    OFFICIAL_NO_LESSON = "OFFICIAL_NO_LESSON"  # the official timetable says no lessons, NEIS has rows
    NEIS_NO_ROWS = "NEIS_NO_ROWS"              # the official timetable has lessons, NEIS has no rows that day
    NEIS_UNKNOWN = "NEIS_UNKNOWN"              # NEIS cannot answer for the day (not yet registered, or outside its window)
    CLASS_NOT_IN_NEIS = "CLASS_NOT_IN_NEIS"    # NEIS has no such class

    @property
    def explainable(self) -> bool:
        """A difference a person can accept. The nature of the day itself cannot be accepted: NEIS cannot answer
        for it, has no such class, has rows on a day the school says has no lessons, or has none on a day the school
        says has lessons — a lookup would then serve a day the official timetable contradicts."""
        return self not in (
            MismatchKind.OFFICIAL_NO_LESSON,
            MismatchKind.NEIS_NO_ROWS,
            MismatchKind.NEIS_UNKNOWN,
            MismatchKind.CLASS_NOT_IN_NEIS,
        )


class GateReason(StrEnum):
    """Why the gate is closed. A code for the log; the serving path decides what the user is told."""

    RECORD_UNUSABLE = "RECORD_UNUSABLE"  # the file is missing, unreadable or invalid (now)
    EXPIRED = "EXPIRED"
    DATED_IN_THE_FUTURE = "DATED_IN_THE_FUTURE"
    CLASS_NOT_VERIFIED = "CLASS_NOT_VERIFIED"  # no usable verification names the class
    DATE_NOT_VERIFIED = "DATE_NOT_VERIFIED"    # the class is verified, this day of it is not
    DATA_CHANGED = "DATA_CHANGED"              # the day was verified; NEIS holds something else now
    VERIFICATION_CONFLICT = "VERIFICATION_CONFLICT"  # the newest verifications of the day disagree


# ------------------------------------------------------------------------------------------ digests


def cell_digest(grade: int, class_name: str, date: dt.date, entries: Iterable[tuple[int, str]]) -> str:
    """SHA-256 of every `(period, subject)` of one class on one day, bound to the grade, class and date.

    Deterministic: the pairs are sorted by (period, subject) — code point order, nothing normalised, subjects exactly
    as NEIS (or the official file) has them — and **kept as many times as they occur**, so two records of one
    period stay two. The text is JSON with sorted keys and no spaces, in UTF-8. The class is normalised the way the
    lookup normalises it.
    """
    pairs = sorted((int(period), str(subject)) for period, subject in entries)
    payload = {
        "v": 1,
        "grade": int(grade),
        "class_name": normalize_class_name(class_name),
        "date": date.isoformat(),
        "entries": [[period, subject] for period, subject in pairs],
    }
    text = json.dumps(payload, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


# ------------------------------------------------------------------------------------------ the record


@dataclass(frozen=True, slots=True)
class VerifiedCell:
    grade: int
    class_name: str
    date: dt.date
    official: str  # "LESSONS" | "NO_LESSON": what the official timetable said for the day
    entries_sha256: str

    @property
    def key(self) -> tuple[int, str, dt.date]:
        return (self.grade, self.class_name, self.date)


@dataclass(frozen=True, slots=True)
class ExplainedMismatch:
    mismatch_id: str
    kind: MismatchKind
    grade: int
    class_name: str
    date: dt.date
    period: int | None
    reason: str
    approved_by: str
    approved_on: dt.date


@dataclass(frozen=True, slots=True)
class VerificationEntry:
    verification_id: str
    verified_on: dt.date
    approvers: tuple[str, ...]
    source_kind: str
    source_description: str
    source_provided_by: str
    source_provided_on: dt.date
    source_file_sha256: str
    cells: tuple[VerifiedCell, ...]
    explained: tuple[ExplainedMismatch, ...]
    report_sha256: str
    snapshot_created_at: dt.datetime
    snapshot_content_sha256: str

    def problem(self, today: dt.date) -> GateReason | None:
        age = (today - self.verified_on).days
        if age < 0:
            return GateReason.DATED_IN_THE_FUTURE
        if age >= MAX_VERIFICATION_AGE_DAYS:
            return GateReason.EXPIRED
        return None


@dataclass(frozen=True, slots=True)
class TimetableVerification:
    atpt_code: str
    school_code: str
    entries: tuple[VerificationEntry, ...]

    def check_school(self, atpt_code: str, school_code: str) -> bool:
        return (atpt_code, school_code) == (self.atpt_code, self.school_code)


# ------------------------------------------------------------------------------------------ parsing


def _fail(where: str, rule: str) -> VerificationRecordError:
    return VerificationRecordError(f"{where}: {rule}")


def _object(value: Any, where: str, keys: set[str]) -> Mapping[str, Any]:
    if not isinstance(value, Mapping):
        raise _fail(where, "must be an object")
    if set(value) != keys:
        raise _fail(where, f"must have exactly the keys {sorted(keys)}")
    return value


def _text(value: Any, where: str) -> str:
    if not isinstance(value, str) or not value.strip() or len(value) > _TEXT_MAX or "\x00" in value:
        raise _fail(where, f"must be non-blank text of at most {_TEXT_MAX} characters")
    return value


def _date(value: Any, where: str) -> dt.date:
    if not isinstance(value, str) or not _DATE.match(value):
        raise _fail(where, "must be a date YYYY-MM-DD")
    try:
        return dt.date.fromisoformat(value)
    except ValueError:
        raise _fail(where, "must be a real calendar date") from None


def _count(value: Any, where: str, *, minimum: int) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value < minimum:
        raise _fail(where, f"must be an integer of at least {minimum}")
    return value


def _sha256(value: Any, where: str) -> str:
    if not isinstance(value, str) or not _SHA256.match(value):
        raise _fail(where, "must be a lower-case hex SHA-256")
    return value


def _grade(value: Any, where: str) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or not 1 <= value <= 3:
        raise _fail(where, "must be 1, 2 or 3")
    return value


def _class_name(value: Any, where: str) -> str:
    name = normalize_class_name(_text(value, where))
    if not name:
        raise _fail(where, "must not be blank")
    return name


def _parse_explained(item: Any, approvers: tuple[str, ...], verified_on: dt.date, provided_on: dt.date) -> ExplainedMismatch:
    keys = {"mismatch_id", "kind", "grade", "class_name", "date", "period", "reason", "approved_by", "approved_on"}
    data = _object(item, "comparison.explained_mismatches[]", keys)
    try:
        kind = MismatchKind(data["kind"])
    except ValueError:
        raise _fail("comparison.explained_mismatches[].kind", "is not a known kind") from None
    if not kind.explainable:
        raise _fail("comparison.explained_mismatches[].kind", "a difference NEIS cannot answer is never explained")
    period = data["period"]
    if period is not None:
        period = _count(period, "comparison.explained_mismatches[].period", minimum=0)
    approved_by = _text(data["approved_by"], "comparison.explained_mismatches[].approved_by")
    if approved_by.strip().casefold() not in {a.strip().casefold() for a in approvers}:
        raise _fail("comparison.explained_mismatches[].approved_by", "must be one of the approvers of the verification")
    approved_on = _date(data["approved_on"], "comparison.explained_mismatches[].approved_on")
    if not provided_on <= approved_on <= verified_on:
        raise _fail("comparison.explained_mismatches[].approved_on", "must lie between the official source's date and verified_on")
    return ExplainedMismatch(
        mismatch_id=_sha256(data["mismatch_id"], "comparison.explained_mismatches[].mismatch_id"),
        kind=kind,
        grade=_grade(data["grade"], "comparison.explained_mismatches[].grade"),
        class_name=_class_name(data["class_name"], "comparison.explained_mismatches[].class_name"),
        date=_date(data["date"], "comparison.explained_mismatches[].date"),
        period=period,
        reason=_text(data["reason"], "comparison.explained_mismatches[].reason"),
        approved_by=approved_by,
        approved_on=approved_on,
    )


def _parse_entry(data: Any) -> VerificationEntry:
    top = _object(
        data,
        "verifications[]",
        {"verification_id", "result", "verified_on", "approvers", "official_source", "comparison", "snapshot", "cells"},
    )
    identifier = top["verification_id"]
    if not isinstance(identifier, str) or not _ID.match(identifier):
        raise _fail("verification_id", "must be 8 to 64 characters of letters, digits, '.', '_' and '-'")
    if top["result"] != "PASS":
        raise _fail("result", 'must be "PASS"')
    verified_on = _date(top["verified_on"], "verified_on")

    approvers = top["approvers"]
    if not isinstance(approvers, list) or len(approvers) > 20:
        raise _fail("approvers", "must be a list")
    names = tuple(_text(a, "approvers[]") for a in approvers)
    if len({n.strip().casefold() for n in names}) < MIN_APPROVERS:
        raise _fail("approvers", f"must name at least {MIN_APPROVERS} different people")

    source = _object(top["official_source"], "official_source", {"kind", "description", "provided_by", "provided_on", "file_sha256"})
    provided_on = _date(source["provided_on"], "official_source.provided_on")
    if provided_on > verified_on:
        raise _fail("official_source.provided_on", "must not be after verified_on")

    raw_cells = top["cells"]
    if not isinstance(raw_cells, list) or not 1 <= len(raw_cells) <= MAX_CELLS:
        raise _fail("cells", f"must be a list of 1 to {MAX_CELLS} verified days")
    cells: list[VerifiedCell] = []
    for item in raw_cells:
        cell = _object(item, "cells[]", {"grade", "class_name", "date", "official", "entries_sha256"})
        official = cell["official"]
        if official not in _OFFICIAL:
            raise _fail("cells[].official", f"must be one of {list(_OFFICIAL)}")
        verified = VerifiedCell(
            grade=_grade(cell["grade"], "cells[].grade"),
            class_name=_class_name(cell["class_name"], "cells[].class_name"),
            date=_date(cell["date"], "cells[].date"),
            official=official,
            entries_sha256=_sha256(cell["entries_sha256"], "cells[].entries_sha256"),
        )
        # A day without lessons is verified as a day NEIS holds nothing for, a day with lessons as a day it holds
        # something for: a record that says otherwise describes a day no lookup could serve without contradicting it.
        empty = cell_digest(verified.grade, verified.class_name, verified.date, ())
        if (verified.entries_sha256 == empty) is not (official == "NO_LESSON"):
            raise _fail("cells[].entries_sha256", "must be the digest of an empty day exactly for a NO_LESSON day")
        cells.append(verified)
    if len({c.key for c in cells}) != len(cells):
        raise _fail("cells", "must not repeat a day of a class")

    comparison = _object(
        top["comparison"],
        "comparison",
        {"cells_compared", "unexplained_mismatches", "explained_mismatches", "report_sha256"},
    )
    if _count(comparison["cells_compared"], "comparison.cells_compared", minimum=1) != len(cells):
        raise _fail("comparison.cells_compared", "must equal the number of verified days in cells")
    if _count(comparison["unexplained_mismatches"], "comparison.unexplained_mismatches", minimum=0) != 0:
        raise _fail("comparison.unexplained_mismatches", "must be 0: a comparison with an unexplained difference is not a pass")
    raw_explained = comparison["explained_mismatches"]
    if not isinstance(raw_explained, list) or len(raw_explained) > MAX_EXPLAINED:
        raise _fail("comparison.explained_mismatches", f"must be a list of at most {MAX_EXPLAINED}")
    explained = tuple(_parse_explained(i, names, verified_on, provided_on) for i in raw_explained)
    if len({e.mismatch_id for e in explained}) != len(explained):
        raise _fail("comparison.explained_mismatches", "must not repeat a mismatch")
    cell_keys = {c.key for c in cells}
    if any((e.grade, e.class_name, e.date) not in cell_keys for e in explained):
        raise _fail("comparison.explained_mismatches", "may only explain a day that is in cells")

    snapshot = _object(top["snapshot"], "snapshot", {"created_at", "content_sha256"})
    created = snapshot["created_at"]
    try:
        created_at = dt.datetime.fromisoformat(created) if isinstance(created, str) else None
    except ValueError:
        created_at = None
    if created_at is None or created_at.utcoffset() is None:
        raise _fail("snapshot.created_at", "must be an ISO 8601 time with a UTC offset")

    return VerificationEntry(
        verification_id=identifier,
        verified_on=verified_on,
        approvers=names,
        source_kind=_text(source["kind"], "official_source.kind"),
        source_description=_text(source["description"], "official_source.description"),
        source_provided_by=_text(source["provided_by"], "official_source.provided_by"),
        source_provided_on=provided_on,
        source_file_sha256=_sha256(source["file_sha256"], "official_source.file_sha256"),
        cells=tuple(cells),
        explained=explained,
        report_sha256=_sha256(comparison["report_sha256"], "comparison.report_sha256"),
        snapshot_created_at=created_at,
        snapshot_content_sha256=_sha256(snapshot["content_sha256"], "snapshot.content_sha256"),
    )


def parse_verification_record(data: Any) -> TimetableVerification:
    """Validate a decoded JSON record. Every rule failing is an error: nothing is repaired or defaulted."""
    top = _object(data, "record", {"schema_version", "school", "verifications"})
    if top["schema_version"] != SCHEMA_VERSION or isinstance(top["schema_version"], bool):
        raise _fail("schema_version", f"must be {SCHEMA_VERSION}")
    school = _object(top["school"], "school", {"atpt_code", "school_code"})
    raw = top["verifications"]
    if not isinstance(raw, list) or not 1 <= len(raw) <= MAX_ENTRIES:
        raise _fail("verifications", f"must be a list of 1 to {MAX_ENTRIES} verifications")
    entries = tuple(_parse_entry(item) for item in raw)
    if len({e.verification_id for e in entries}) != len(entries):
        raise _fail("verifications", "must not repeat a verification_id")
    return TimetableVerification(
        atpt_code=_text(school["atpt_code"], "school.atpt_code"),
        school_code=_text(school["school_code"], "school.school_code"),
        entries=entries,
    )


def load_verification_record(path: str | os.PathLike[str]) -> TimetableVerification:
    """Read and validate the record at `path`. Raises `VerificationRecordError`; never returns a partial record."""
    try:
        with open(path, "rb") as handle:
            raw = handle.read(RECORD_MAX_BYTES + 1)
    except OSError:
        raise VerificationRecordError("the verification record cannot be read") from None
    return _decode(raw)


def _decode(raw: bytes) -> TimetableVerification:
    if len(raw) > RECORD_MAX_BYTES:
        raise VerificationRecordError(f"the verification record is larger than {RECORD_MAX_BYTES} bytes")
    try:
        data = json.loads(raw.decode("utf-8"))
    except (UnicodeDecodeError, ValueError, RecursionError):
        raise VerificationRecordError("the verification record is not valid UTF-8 JSON") from None
    return parse_verification_record(data)


# ------------------------------------------------------------------------------------------ selection


def usable_entries(record: TimetableVerification, today: dt.date) -> tuple[VerificationEntry, ...]:
    return tuple(e for e in record.entries if e.problem(today) is None)


def record_problem(record: TimetableVerification, today: dt.date) -> GateReason | None:
    """Why the record backs nothing today (`None` when at least one verification is usable).

    Expired outranks dated-in-the-future: with an old verification and a future-dated one, the operator has to
    renew, and the future-dated one is a clock or typing problem the log names separately.
    """
    problems = {e.problem(today) for e in record.entries}
    if None in problems:
        return None
    return GateReason.EXPIRED if GateReason.EXPIRED in problems else GateReason.DATED_IN_THE_FUTURE


@dataclass(frozen=True, slots=True)
class CellSelection:
    """The verification that decides one day: `entries_sha256` is `None` when no usable verification holds the day;
    `conflict` when the newest ones do not agree."""

    entries_sha256: str | None = None
    official: str | None = None  # "LESSONS" | "NO_LESSON": what the official timetable said for the day
    verification_id: str | None = None
    conflict: bool = False


def select_cell(
    record: TimetableVerification, today: dt.date, grade: int, class_name: str, date: dt.date
) -> CellSelection:
    """The newest usable verification of the day decides (see the module docstring). Ties on `verified_on` that
    do not agree on the digest are a conflict — the day is closed rather than guessed."""
    key = (grade, normalize_class_name(class_name), date)
    holders: list[tuple[VerificationEntry, VerifiedCell]] = []
    for entry in usable_entries(record, today):
        for cell in entry.cells:
            if cell.key == key:
                holders.append((entry, cell))
    if not holders:
        return CellSelection()
    newest = max(entry.verified_on for entry, _ in holders)
    latest = [(entry, cell) for entry, cell in holders if entry.verified_on == newest]
    digests = {cell.entries_sha256 for _, cell in latest}
    if len(digests) > 1:
        return CellSelection(conflict=True)
    entry, cell = min(latest, key=lambda pair: pair[0].verification_id)
    return CellSelection(entries_sha256=cell.entries_sha256, official=cell.official, verification_id=entry.verification_id)


# ------------------------------------------------------------------------------------------ the file


@dataclass(frozen=True, slots=True)
class _Loaded:
    record: TimetableVerification | None
    error: str | None


class VerificationRecordFile:
    """The verification record at `path`, read again whenever the file is replaced or rewritten.

    A change is noticed by the file's identity (device, inode), modification time and size, taken with one `stat`
    per call; an atomic replace gives the file a new inode, so it is seen at once. What is returned is one fully
    validated version or the reason there is none; the version before is never kept as a fallback for a file that
    is broken now. Safe to call from several threads.
    """

    def __init__(self, path: str | os.PathLike[str]) -> None:
        self._path = os.fspath(path)
        self._lock = threading.Lock()
        self._signature: tuple[int, int, int, int] | None = None
        self._loaded = _Loaded(None, "the verification record has not been read")

    def current(self) -> _Loaded:
        try:
            stat = os.stat(self._path)
        except OSError:
            return self._remember(None, _Loaded(None, "the verification record cannot be read"))
        signature = (stat.st_dev, stat.st_ino, stat.st_mtime_ns, stat.st_size)
        with self._lock:
            if signature == self._signature:
                return self._loaded
        loaded = self._read()
        return self._remember(signature, loaded)

    def _read(self) -> _Loaded:
        try:
            return _Loaded(load_verification_record(self._path), None)
        except VerificationRecordError as error:
            return _Loaded(None, str(error))

    def _remember(self, signature: tuple[int, int, int, int] | None, loaded: _Loaded) -> _Loaded:
        with self._lock:
            changed = (signature, loaded.error) != (self._signature, self._loaded.error) or loaded.record is not self._loaded.record
            self._signature, self._loaded = signature, loaded
        if changed and loaded.error is not None:
            _logger.error("timetable verification record is not usable", extra={"reason": loaded.error})
        return loaded


# ------------------------------------------------------------------------------------------ the gate


class GateView:
    """One request's view of the record: a single loaded version and one day, whatever happens to the file after.

    `before_lookup` is asked before the snapshot is read (is anything of this class verified?), `after_lookup`
    after (is each day asked for a verified day, and is it still what was verified?). A closed gate returns a
    `GateReason`.
    """

    def __init__(self, record: TimetableVerification | None, today: dt.date) -> None:
        self._record = record
        self._today = today

    @property
    def record(self) -> TimetableVerification | None:
        return self._record

    def before_lookup(self, grade: int, class_name: str) -> GateReason | None:
        if self._record is None:
            return GateReason.RECORD_UNUSABLE
        problem = record_problem(self._record, self._today)
        if problem is not None:
            return problem
        name = normalize_class_name(class_name)
        for entry in usable_entries(self._record, self._today):
            if any(cell.grade == grade and cell.class_name == name for cell in entry.cells):
                return None
        return GateReason.CLASS_NOT_VERIFIED

    def after_lookup(
        self,
        grade: int,
        class_name: str,
        first: dt.date,
        last: dt.date,
        days: Iterable[tuple[dt.date, str, tuple[tuple[int, str], ...]]],
    ) -> GateReason | None:
        """Judge **every day from `first` to `last`**, in date order; the first that is not verified decides.

        `days` is what the lookup answered, as `(date, status, entries)`: `status` one of OK, NO_DATA,
        NOT_YET_PUBLISHED, OUT_OF_WINDOW and `entries` every `(period, subject)` NEIS holds for the day (before any
        period filter). A requested day the lookup did not answer for (the class is not in the snapshot) is judged
        as a day on which NEIS holds nothing it can state.

        Only a verified day is served, and only while NEIS still holds what was verified:

        * not verified, whatever NEIS holds — rows or none, inside the window or outside it — is `DATE_NOT_VERIFIED`;
          silence is not "no lessons" and "NEIS has nothing" is not a verification;
        * verified as `LESSONS`: NEIS must hold rows (`OK`) and their digest must be the verified one;
        * verified as `NO_LESSON`: NEIS must hold no rows for a day it can answer for (`NO_DATA`), and the digest
          is then that of an empty day by construction of the record;
        * anything else — different rows, the rows gone, the day no longer registered, the day outside the window,
          the class gone — is `DATA_CHANGED`: what was verified cannot be shown to be what NEIS holds now.

        One day that is not served closes the whole request.
        """
        if self._record is None:
            return GateReason.RECORD_UNUSABLE
        answered = {date: (status, tuple(entries)) for date, status, entries in days}
        date = first
        while date <= last:
            status, entries = answered.get(date, ("MISSING", ()))
            selected = select_cell(self._record, self._today, grade, class_name, date)
            if selected.conflict:
                return GateReason.VERIFICATION_CONFLICT
            if selected.entries_sha256 is None:
                return GateReason.DATE_NOT_VERIFIED
            expected = "NO_DATA" if selected.official == "NO_LESSON" else "OK"
            if status != expected or selected.entries_sha256 != cell_digest(grade, class_name, date, entries):
                return GateReason.DATA_CHANGED
            date += dt.timedelta(days=1)
        return None


class VerificationGate:
    """What the serving path holds: a record file and a clock. `view()` is one request's judgement."""

    def __init__(self, source: VerificationRecordFile, *, clock: Callable[[], dt.datetime]) -> None:
        self._source = source
        self._clock = clock

    def view(self) -> GateView:
        now = self._clock()
        if now.tzinfo is None:
            raise ValueError("the clock must return a timezone-aware datetime")
        return GateView(self._source.current().record, now.astimezone(KST).date())
