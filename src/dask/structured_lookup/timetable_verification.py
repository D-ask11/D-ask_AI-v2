"""The record that a timetable snapshot was compared with the school's official timetable — and the gate it opens.

D-ask serves a class timetable only after a person has compared NEIS's timetable with the school's own and
written down that they agreed. A flag alone must never be enough: `DASK_STRUCTURED_TIMETABLE_ENABLED=true` with
nothing behind it would publish an unchecked timetable as a fact. So the serving path takes a
`VerificationGate`, built from a **verification record** (a small JSON file, `DASK_STRUCTURED_TIMETABLE_
VERIFICATION_FILE`), and without a record that is valid *today* and *for the snapshot being read* it serves nothing.

What the record says (all fields required, no others accepted — a record is never guessed at):

    result              "PASS"
    verified_on         the day the comparison was finished
    approvers           at least two different people who accept it (the technical and the data owner)
    official_source     what the NEIS data was compared with: kind, description, provided_by, provided_on
    scope               the classes (grade + class name) and the weeks (their Mondays, at least two) compared
    comparison          cells compared, unexplained mismatches (must be 0), explained mismatches, and the
                        SHA-256 of the comparison report that holds the evidence
    snapshot            which snapshot the comparison was made on: school codes, `created_at` (the snapshot's
                        lineage), and its `content_sha256` at that time

How the record is tied to the snapshot being read. The gate admits a lookup only when the snapshot it read is the
one that was compared, by two things together: its **lineage** (`created_at` is set when the file is first made
and carried through every replacement, so a snapshot deleted and collected anew is another lineage) and its
**content** (`content_sha256`, the hash of the very rows the answer is built from, taken from the same load).
The school codes must match too (`check_school`). Both are compared on every request.

The price of comparing content is stated here so that nobody is surprised by it: the snapshot's content changes
whenever NEIS changes a row **or the rolling window moves** (it spans today -7 days to +35 days), so the gate
closes at the first refresh after the comparison that changes anything, and opens again only for a record made
for the new content. That is deliberately the safe direction — a change NEIS makes in place to a verified week is
never served as verified — and it means a record is only as long-lived as the snapshot it names. A record also
expires (`MAX_VERIFICATION_AGE_DAYS`; the day count is closed: exactly that old is already expired). Making a
record last across refreshes would need a digest of the verified classes and weeks alone, and those weeks leave
the window after a few days; that design belongs to the comparison tool, not to this gate.

What the record is not. It is a file an operator writes, not a signature: anyone who can write the file can write
a false record. It makes enabling the feature an explicit, auditable act that names its evidence, a typo or a
copied flag cannot do it, and the comparison tool (a later change) is what produces a record from a real
comparison. Nothing here checks the evidence report itself.

A closed gate is not a failure of a source: the feature is simply not verified. A class the record does not name
gets its own fixed guidance; every other closed gate gives the guidance the feature has when it is off
(`GateReason` says why, for the log).
"""

from __future__ import annotations

import datetime as dt
import json
import os
import re
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from enum import StrEnum
from typing import Any
from zoneinfo import ZoneInfo

from dask.structured_lookup.timetable_lookup import normalize_class_name

__all__ = [
    "MAX_VERIFICATION_AGE_DAYS",
    "MIN_APPROVERS",
    "MIN_WEEKS",
    "GateReason",
    "TimetableVerification",
    "VerificationGate",
    "VerificationRecordError",
    "load_verification_record",
    "parse_verification_record",
    "verification_problem",
]

KST = ZoneInfo("Asia/Seoul")
SCHEMA_VERSION = 1
MAX_VERIFICATION_AGE_DAYS = 90  # a timetable is per semester and changes within it: the record has a shelf life
MIN_WEEKS = 2  # the timetable differs from week to week; one week proves nothing about the others
MIN_APPROVERS = 2
RECORD_MAX_BYTES = 64 * 1024
_TEXT_MAX = 200
_MAX_CLASSES = 100
_MAX_WEEKS = 60

_DATE = re.compile(r"^\d{4}-\d{2}-\d{2}$")
_SHA256 = re.compile(r"^[0-9a-f]{64}$")


class VerificationRecordError(ValueError):
    """The record cannot be used. Messages name the field and the rule, never a value from the file."""


class GateReason(StrEnum):
    """Why the gate is closed. A code for the log; the user gets the fixed guidance either way."""

    EXPIRED = "EXPIRED"
    DATED_IN_THE_FUTURE = "DATED_IN_THE_FUTURE"
    CLASS_NOT_VERIFIED = "CLASS_NOT_VERIFIED"
    SNAPSHOT_NOT_VERIFIED = "SNAPSHOT_NOT_VERIFIED"  # another lineage: not the file that was compared
    CONTENT_CHANGED = "CONTENT_CHANGED"  # the lineage is the same, the content is not what was compared


@dataclass(frozen=True, slots=True)
class TimetableVerification:
    verified_on: dt.date
    approvers: tuple[str, ...]
    source_kind: str
    source_description: str
    source_provided_by: str
    source_provided_on: dt.date
    classes: tuple[tuple[int, str], ...]
    weeks: tuple[dt.date, ...]
    cells_compared: int
    explained_mismatches: int
    report_sha256: str
    atpt_code: str
    school_code: str
    snapshot_created_at: dt.datetime
    snapshot_content_sha256: str

    def covers_class(self, grade: int, class_name: str) -> bool:
        return (grade, normalize_class_name(class_name)) in self.classes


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


def parse_verification_record(data: Any) -> TimetableVerification:
    """Validate a decoded JSON record. Every rule failing is an error: nothing is repaired or defaulted."""
    top = _object(
        data,
        "record",
        {"schema_version", "result", "verified_on", "approvers", "official_source", "scope", "comparison", "snapshot"},
    )
    if top["schema_version"] != SCHEMA_VERSION or isinstance(top["schema_version"], bool):
        raise _fail("schema_version", f"must be {SCHEMA_VERSION}")
    if top["result"] != "PASS":
        raise _fail("result", 'must be "PASS"')
    verified_on = _date(top["verified_on"], "verified_on")

    approvers = top["approvers"]
    if not isinstance(approvers, list) or len(approvers) > 20:
        raise _fail("approvers", "must be a list")
    names = tuple(_text(a, "approvers[]") for a in approvers)
    if len({n.strip().casefold() for n in names}) < MIN_APPROVERS:
        raise _fail("approvers", f"must name at least {MIN_APPROVERS} different people")

    source = _object(top["official_source"], "official_source", {"kind", "description", "provided_by", "provided_on"})
    provided_on = _date(source["provided_on"], "official_source.provided_on")
    if provided_on > verified_on:
        raise _fail("official_source.provided_on", "must not be after verified_on")

    scope = _object(top["scope"], "scope", {"classes", "weeks"})
    raw_classes, raw_weeks = scope["classes"], scope["weeks"]
    if not isinstance(raw_classes, list) or not 1 <= len(raw_classes) <= _MAX_CLASSES:
        raise _fail("scope.classes", f"must be a list of 1 to {_MAX_CLASSES} classes")
    classes: list[tuple[int, str]] = []
    for item in raw_classes:
        entry = _object(item, "scope.classes[]", {"grade", "class_name"})
        grade = entry["grade"]
        if isinstance(grade, bool) or not isinstance(grade, int) or not 1 <= grade <= 3:
            raise _fail("scope.classes[].grade", "must be 1, 2 or 3")
        name = normalize_class_name(_text(entry["class_name"], "scope.classes[].class_name"))
        if not name:
            raise _fail("scope.classes[].class_name", "must not be blank")
        classes.append((grade, name))
    if len(set(classes)) != len(classes):
        raise _fail("scope.classes", "must not repeat a class")
    if not isinstance(raw_weeks, list) or not MIN_WEEKS <= len(raw_weeks) <= _MAX_WEEKS:
        raise _fail("scope.weeks", f"must list at least {MIN_WEEKS} different weeks (their Mondays)")
    weeks = tuple(_date(w, "scope.weeks[]") for w in raw_weeks)
    if len(set(weeks)) != len(weeks):
        raise _fail("scope.weeks", "must not repeat a week")
    if any(w.weekday() != 0 for w in weeks):
        raise _fail("scope.weeks", "must be Mondays")
    if any(w > verified_on for w in weeks):
        raise _fail("scope.weeks", "must not be after verified_on")

    comparison = _object(
        top["comparison"],
        "comparison",
        {"cells_compared", "unexplained_mismatches", "explained_mismatches", "report_sha256"},
    )
    cells = _count(comparison["cells_compared"], "comparison.cells_compared", minimum=len(classes) * len(weeks))
    if _count(comparison["unexplained_mismatches"], "comparison.unexplained_mismatches", minimum=0) != 0:
        raise _fail("comparison.unexplained_mismatches", "must be 0: a comparison with an unexplained difference is not a pass")
    explained = _count(comparison["explained_mismatches"], "comparison.explained_mismatches", minimum=0)
    report = _sha256(comparison["report_sha256"], "comparison.report_sha256")

    snapshot = _object(top["snapshot"], "snapshot", {"atpt_code", "school_code", "created_at", "content_sha256"})
    created = snapshot["created_at"]
    try:
        created_at = dt.datetime.fromisoformat(created) if isinstance(created, str) else None
    except ValueError:
        created_at = None
    if created_at is None or created_at.utcoffset() is None:
        raise _fail("snapshot.created_at", "must be an ISO 8601 time with a UTC offset")

    return TimetableVerification(
        verified_on=verified_on,
        approvers=names,
        source_kind=_text(source["kind"], "official_source.kind"),
        source_description=_text(source["description"], "official_source.description"),
        source_provided_by=_text(source["provided_by"], "official_source.provided_by"),
        source_provided_on=provided_on,
        classes=tuple(classes),
        weeks=weeks,
        cells_compared=cells,
        explained_mismatches=explained,
        report_sha256=report,
        atpt_code=_text(snapshot["atpt_code"], "snapshot.atpt_code"),
        school_code=_text(snapshot["school_code"], "snapshot.school_code"),
        snapshot_created_at=created_at,
        snapshot_content_sha256=_sha256(snapshot["content_sha256"], "snapshot.content_sha256"),
    )


def load_verification_record(path: str | os.PathLike[str]) -> TimetableVerification:
    """Read and validate the record at `path`. Raises `VerificationRecordError`; never returns a partial record."""
    try:
        with open(path, "rb") as handle:
            raw = handle.read(RECORD_MAX_BYTES + 1)
    except OSError:
        raise VerificationRecordError("the verification record cannot be read") from None
    if len(raw) > RECORD_MAX_BYTES:
        raise VerificationRecordError(f"the verification record is larger than {RECORD_MAX_BYTES} bytes")
    try:
        data = json.loads(raw.decode("utf-8"))
    except (UnicodeDecodeError, ValueError, RecursionError):
        raise VerificationRecordError("the verification record is not valid UTF-8 JSON") from None
    return parse_verification_record(data)


# ------------------------------------------------------------------------------------------- the gate


def verification_problem(record: TimetableVerification, today: dt.date) -> GateReason | None:
    """Why `record` cannot back a lookup on `today`, or `None`. The age is in whole days and closed at the limit."""
    age = (today - record.verified_on).days
    if age < 0:
        return GateReason.DATED_IN_THE_FUTURE
    if age >= MAX_VERIFICATION_AGE_DAYS:
        return GateReason.EXPIRED
    return None


class VerificationGate:
    """Asked twice per lookup: before it (can this record back this class today?) and after it (is the snapshot
    that was read the one that was compared?). A closed gate returns a `GateReason`; an open one returns `None`."""

    def __init__(self, record: TimetableVerification, *, clock: Callable[[], dt.datetime]) -> None:
        self._record = record
        self._clock = clock

    @property
    def record(self) -> TimetableVerification:
        return self._record

    def before_lookup(self, grade: int, class_name: str) -> GateReason | None:
        now = self._clock()
        if now.tzinfo is None:
            raise ValueError("the clock must return a timezone-aware datetime")
        problem = verification_problem(self._record, now.astimezone(KST).date())
        if problem is not None:
            return problem
        if not self._record.covers_class(grade, class_name):
            return GateReason.CLASS_NOT_VERIFIED
        return None

    def after_lookup(self, snapshot_created_at: dt.datetime | None, content_sha256: str | None) -> GateReason | None:
        """Is the snapshot that was read the one that was compared? Both its lineage (`created_at`) and its content
        (`content_sha256`) must be the record's: a refresh that changes any row — or only moves the window —
        closes the gate until the new content is compared."""
        # The two `is None` tests below are for the reader: `None != <a datetime or a hash>` is already true, so
        # removing either changes no result (the two equivalent mutants of the mutation run) — "nothing was read"
        # is not "the compared snapshot" by construction, and the explicit test says so.
        if snapshot_created_at is None or snapshot_created_at != self._record.snapshot_created_at:
            return GateReason.SNAPSHOT_NOT_VERIFIED
        if content_sha256 is None or content_sha256 != self._record.snapshot_content_sha256:
            return GateReason.CONTENT_CHANGED
        return None

    def check_school(self, atpt_code: str, school_code: str) -> bool:
        """Whether the snapshot's school is the one the record was made for (start-up uses it when it can)."""
        return (atpt_code, school_code) == (self._record.atpt_code, self._record.school_code)
