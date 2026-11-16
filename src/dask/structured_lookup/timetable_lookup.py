"""Timetable lookup over the cached NEIS `hisTimetable` snapshot — one class, one day or a range of days.

Internal capability, like `meal_lookup` and `schedule_lookup`: it reads the local snapshot file only (it never
builds a `NeisClient`, never needs `NEIS_API_KEY`, never writes) and produces no `AssistantResult`. How the
answer reaches the user — the response contract, the wording, the choice of a period — is the Application
layer's job and a later change.

What a status says. A status describes **the snapshot**, not the school. Nothing here knows whether a day is a
holiday, a vacation or a lesson day, and nothing guesses: a row named `추석` is an ordinary `OK` entry, kept
exactly as NEIS gave it. There is deliberately no `HOLIDAY`. And the *clock* never decides a date's status — only
the snapshot's own registered range does, so the same snapshot gives the same statuses at any hour. The clock is
used for one thing: how old the snapshot is.

A day of one class is judged in this order; the first that applies decides:

    OUT_OF_WINDOW       the day lies outside the window the snapshot was collected for: unknown, not absent
    OK                  the class has at least one row that day (every row, none merged, none chosen)
    NO_DATA             no row for the class that day, although the snapshot has registered days at or after
                        it. It does not say why (a Sunday, a holiday, a gap); `others_have_rows` says only
                        whether any *other* class has rows that day
    NOT_YET_PUBLISHED   no row for the class, and the day is after the latest day with any row in the
                        snapshot — or the snapshot has no rows at all. It is a statement about what NEIS had
                        registered when the snapshot was collected, not a prediction and not about today's
                        date: a past day can be NOT_YET_PUBLISHED too (NEIS loaded past weeks late)

The whole lookup is judged before any day, in this order:

    CACHE_UNAVAILABLE   no snapshot, an unreadable or tampered one, one of another dataset, or one whose
                        collection time is more than 60 seconds in the future (a clock that cannot be trusted)
    STALE_REFUSED       the last successful collection is older than the refusal limit (72 h): nothing is
                        returned, not even the class list
    CLASS_NOT_FOUND     the snapshot has rows but none for this grade and class. Judged before the days, so a
                        class that is not there is not reported as a day outside the window. A snapshot with no
                        rows cannot say a class does not exist, so this is never reported for it

The status of a range is OK if any day is OK; otherwise the "unknown" ones outrank the "absent" one:
NOT_YET_PUBLISHED, then OUT_OF_WINDOW, then NO_DATA.

What "registered" means. `registered_through` is the **latest date of any record in the snapshot** — a fact about
the stored rows, not a confirmed date up to which NEIS finished publishing, and NEIS says no such date. The
NO_DATA / NOT_YET_PUBLISHED line is drawn at it, so one stray row dated far ahead of the rest (a test entry, a
mistyped date) moves the line forward: every earlier day with no row for the class is then NO_DATA instead of
NOT_YET_PUBLISHED, i.e. "absent" where the honest answer is "not known yet". The lookup cannot tell such a row
from a real one and does not try; `registered_from` / `registered_through` are returned so a caller can word the
answer with that in mind, and the behaviour is pinned by a test (`test_a_stray_row_far_ahead_...`). A guard that
judges a row implausible belongs to the data layer, not here.

Class names. NEIS gives `CLASS_NM` as text and the snapshot keeps it as given. A query is matched after NFC and
whitespace normalisation (applied to both sides; the stored text is never changed). An exact match wins. Only
when there is none, and the query is a plain number, a stored class of the same grade whose number is equal
(`"1"` and `"01"`) is used — and only if exactly one is. Two candidates are never merged and never picked
between: the class is reported as not found and the candidates are named.

How the snapshot is read. Once per call, through `store.load()` — the file is replaced atomically by the
refresh, so a reader sees the old snapshot or the new one, never a mixture, and everything in one result comes
from the one snapshot it loaded. There is no cache here on purpose: it would spare about 9 ms a call and would
need invalidation and a lock. If measurements ever call for one, it belongs behind `load()` / `load_status()` /
`spec`, which is all this class uses of the store.
"""

from __future__ import annotations

import datetime as dt
import logging
import unicodedata
from collections.abc import Callable
from dataclasses import dataclass
from enum import StrEnum

from dask.structured_lookup.errors import SnapshotCorruptError
from dask.structured_lookup.meal_lookup import (
    KST,
    CacheInfo,
    Freshness,
    FreshnessPolicy,
    _parse_time,
)
from dask.structured_lookup.models import TIMETABLE_SOURCE, TimetableRecord, _natural
from dask.structured_lookup.snapshot import TIMETABLE, JsonSnapshotStore, Snapshot

__all__ = [
    "MAX_CLASS_NAME_LENGTH",
    "MAX_FUTURE_COLLECTION_SKEW",
    "MAX_RANGE_DAYS",
    "TIMETABLE_FRESHNESS",
    "ClassMatch",
    "DayTimetable",
    "TimetableDayStatus",
    "TimetableLookup",
    "TimetableLookupResult",
    "TimetableStatus",
    "UnavailableReason",
    "normalize_class_name",
]

_logger = logging.getLogger("dask.structured_lookup.timetable_lookup")

# A timetable changes week by week, so it is held to a tighter leash than meals (48 h / 7 d).
TIMETABLE_FRESHNESS = FreshnessPolicy(warn_after=dt.timedelta(hours=24), refuse_after=dt.timedelta(hours=72))
# The longest range one call answers (the same bound as the other structured paths).
MAX_RANGE_DAYS = 31
# A collection time ahead of the clock by more than this is not believed. A little is allowed: the refresh and
# the reader are different processes and clocks drift.
MAX_FUTURE_COLLECTION_SKEW = dt.timedelta(seconds=60)
MAX_CLASS_NAME_LENGTH = 50
_MAX_NUMERIC_LENGTH = 18  # digits compared as numbers; longer text is only ever compared as text
# What `JsonSnapshotStore.load()` can still raise for a damaged file besides `SnapshotCorruptError`.
_UNREADABLE = (UnicodeDecodeError, RecursionError)


class TimetableDayStatus(StrEnum):
    OK = "OK"
    NO_DATA = "NO_DATA"
    NOT_YET_PUBLISHED = "NOT_YET_PUBLISHED"
    OUT_OF_WINDOW = "OUT_OF_WINDOW"


class TimetableStatus(StrEnum):
    OK = "OK"
    NO_DATA = "NO_DATA"
    NOT_YET_PUBLISHED = "NOT_YET_PUBLISHED"
    OUT_OF_WINDOW = "OUT_OF_WINDOW"
    CLASS_NOT_FOUND = "CLASS_NOT_FOUND"
    STALE_REFUSED = "STALE_REFUSED"
    CACHE_UNAVAILABLE = "CACHE_UNAVAILABLE"


class ClassMatch(StrEnum):
    EXACT = "EXACT"
    NUMERIC = "NUMERIC"  # the one stored class whose number equals the query's ("01" for "1")


class UnavailableReason(StrEnum):
    """Why there was no usable snapshot. A code for logs and operators — it carries no content."""

    MISSING = "MISSING"
    CORRUPT = "CORRUPT"
    COLLECTED_IN_THE_FUTURE = "COLLECTED_IN_THE_FUTURE"


@dataclass(frozen=True, slots=True)
class DayTimetable:
    """One day of one class. `entries` are every record of the class that day, never merged or chosen between,
    in a fixed order. `others_have_rows` is set only for `NO_DATA`: does any other class have rows that day?"""

    date: dt.date
    status: TimetableDayStatus
    entries: tuple[TimetableRecord, ...] = ()
    others_have_rows: bool | None = None

    def __post_init__(self) -> None:
        if bool(self.entries) is not (self.status is TimetableDayStatus.OK):
            raise ValueError("entries belong to an OK day, and an OK day has entries")
        if (self.others_have_rows is not None) is not (self.status is TimetableDayStatus.NO_DATA):
            raise ValueError("others_have_rows belongs to a NO_DATA day only")

    def by_period(self) -> tuple[tuple[int, tuple[TimetableRecord, ...]], ...]:
        """The entries grouped by period, periods ascending. A period with several records keeps all of them."""
        grouped: dict[int, list[TimetableRecord]] = {}
        for record in self.entries:
            grouped.setdefault(record.period, []).append(record)
        return tuple((period, tuple(records)) for period, records in sorted(grouped.items()))


@dataclass(frozen=True, slots=True)
class TimetableLookupResult:
    """`first`..`last` inclusive; `days` has one entry per day, ascending, unless the lookup could not look
    (`CACHE_UNAVAILABLE`, `STALE_REFUSED`, `CLASS_NOT_FOUND`), when it is empty.

    `class_name` is the query after normalisation. The evidence fields exist so that the wording of an answer
    can be as careful as the status: `registered_from` / `registered_through` are the first and last day with
    any row in the snapshot — the extreme *record dates*, not a confirmed publication date, so one stray row
    moves `registered_through` (see the module docstring); `cache.window_*` is the range it was collected for.
    `class_match` says how the
    class was found, `matched_class_names` the spellings stored for it, `ambiguous_class_names` the stored
    classes a numeric match could not choose between, `known_classes` the classes the snapshot has.
    """

    first: dt.date
    last: dt.date
    grade: int
    class_name: str
    status: TimetableStatus
    days: tuple[DayTimetable, ...]
    cache: CacheInfo
    class_match: ClassMatch | None = None
    matched_class_names: tuple[str, ...] = ()
    ambiguous_class_names: tuple[str, ...] = ()
    known_classes: tuple[tuple[int, str], ...] = ()
    registered_from: dt.date | None = None
    registered_through: dt.date | None = None
    unavailable_reason: UnavailableReason | None = None
    content_sha256: str | None = None  # of the snapshot every field above was read from; `None` when none was served

    @property
    def stale_warning(self) -> bool:
        return self.cache.freshness is Freshness.STALE_WARNING


def normalize_class_name(text: str) -> str:
    """NFC, surrounding whitespace removed, inner whitespace made single spaces. Nothing else."""
    return " ".join(unicodedata.normalize("NFC", text).split())


def _default_clock() -> dt.datetime:
    return dt.datetime.now(KST)


def _number(text: str) -> int | None:
    """`text` as a number if it is plain ASCII digits of a sane length, else `None`."""
    if text.isascii() and text.isdigit() and len(text) <= _MAX_NUMERIC_LENGTH:
        return int(text)
    return None


class TimetableLookup:
    def __init__(
        self,
        store: JsonSnapshotStore,
        *,
        policy: FreshnessPolicy = TIMETABLE_FRESHNESS,
        clock: Callable[[], dt.datetime] = _default_clock,
    ) -> None:
        if store.spec is not TIMETABLE:  # a wrong store is a wiring bug
            raise ValueError("TimetableLookup needs the timetable snapshot store")
        self._store = store
        self._policy = policy
        self._clock = clock

    # -- convenience entry points ---------------------------------------------------------------------

    def today(self, grade: int, class_name: str) -> TimetableLookupResult:
        return self.for_date(self._now().astimezone(KST).date(), grade, class_name)

    def tomorrow(self, grade: int, class_name: str) -> TimetableLookupResult:
        return self.for_date(self._now().astimezone(KST).date() + dt.timedelta(days=1), grade, class_name)

    def for_date(self, date: dt.date, grade: int, class_name: str) -> TimetableLookupResult:
        return self.for_range(date, date, grade, class_name)

    def week_of(self, date: dt.date, grade: int, class_name: str) -> TimetableLookupResult:
        """Monday to Sunday of the week containing `date`."""
        monday = date - dt.timedelta(days=date.weekday())
        return self.for_range(monday, monday + dt.timedelta(days=6), grade, class_name)

    def this_week(self, grade: int, class_name: str) -> TimetableLookupResult:
        return self.week_of(self._now().astimezone(KST).date(), grade, class_name)

    # -- the lookup -----------------------------------------------------------------------------------

    def for_range(
        self, first: dt.date, last: dt.date, grade: int, class_name: str
    ) -> TimetableLookupResult:
        name = _check_arguments(first, last, grade, class_name)
        now = self._now()
        snapshot, cache, reason = self._load(now)

        def result(status: TimetableStatus, days: tuple[DayTimetable, ...] = (), **fields) -> TimetableLookupResult:
            return TimetableLookupResult(
                first, last, grade, name, status, days, cache,
                content_sha256=None if snapshot is None else snapshot.content_sha256, **fields,
            )

        if snapshot is None:
            return result(TimetableStatus.CACHE_UNAVAILABLE, unavailable_reason=reason)
        if cache.freshness is Freshness.STALE_REFUSED:
            return result(TimetableStatus.STALE_REFUSED)

        records = snapshot.records
        dates_with_rows = {r.date for r in records}
        registered_from = min(dates_with_rows, default=None)
        registered_through = snapshot.latest_record_date
        evidence = {"registered_from": registered_from, "registered_through": registered_through}

        found = _find_class(records, grade, name)
        if records and found.rows is None:
            return result(
                TimetableStatus.CLASS_NOT_FOUND,
                ambiguous_class_names=found.ambiguous,
                known_classes=found.known,
                **evidence,
            )
        by_date: dict[dt.date, list[TimetableRecord]] = {}
        for record in found.rows or ():
            by_date.setdefault(record.date, []).append(record)

        days = []
        day = first
        while day <= last:
            days.append(_judge_day(day, snapshot, by_date, dates_with_rows, registered_through))
            day += dt.timedelta(days=1)
        return result(
            _overall(days),
            days=tuple(days),
            class_match=found.match,
            matched_class_names=found.raw_names,
            known_classes=found.known,
            **evidence,
        )

    # -- internals ------------------------------------------------------------------------------------

    def _now(self) -> dt.datetime:
        now = self._clock()
        if not isinstance(now, dt.datetime) or now.tzinfo is None:
            raise ValueError("the clock must return a timezone-aware datetime")
        return now

    def _load(self, now: dt.datetime) -> tuple[Snapshot | None, CacheInfo, UnavailableReason | None]:
        status = self._store.load_status() or {}
        attempt = _parse_time(status.get("last_attempt_at"))
        error = (status.get("last_error") or {}).get("code") if status else None

        def unavailable(reason: UnavailableReason) -> tuple[None, CacheInfo, UnavailableReason]:
            info = CacheInfo(
                source=TIMETABLE_SOURCE,
                freshness=Freshness.UNAVAILABLE,
                last_attempt_at=attempt,
                last_error_code=error,
            )
            return None, info, reason

        try:
            snapshot = self._store.load()
        except SnapshotCorruptError:
            return unavailable(UnavailableReason.CORRUPT)
        except _UNREADABLE as exc:
            # `JsonSnapshotStore.load()` turns most damage into `SnapshotCorruptError`, but bytes that are not
            # UTF-8 and JSON nested too deep escape it as these. It is still a file that cannot be trusted.
            _logger.warning("timetable snapshot could not be read", extra={"error_type": type(exc).__name__})
            return unavailable(UnavailableReason.CORRUPT)
        if snapshot is None:
            return unavailable(UnavailableReason.MISSING)

        age = now - snapshot.last_success_at
        if age < -MAX_FUTURE_COLLECTION_SKEW:
            # Collected "in the future": either this clock or the one that wrote the snapshot is wrong, and
            # an age cannot be computed from either. The snapshot is not used.
            _logger.warning(
                "timetable snapshot is dated in the future",
                extra={"seconds_ahead": int(-age.total_seconds())},
            )
            return unavailable(UnavailableReason.COLLECTED_IN_THE_FUTURE)
        info = CacheInfo(
            source=TIMETABLE_SOURCE,
            freshness=self._policy.classify(age),  # an age a little below zero (<= 60 s) is simply fresh
            created_at=snapshot.created_at,
            last_success_at=snapshot.last_success_at,
            last_changed_at=snapshot.last_changed_at,
            last_attempt_at=attempt,
            last_error_code=error,
            published_through=snapshot.latest_record_date,
            window_from=snapshot.window_from,
            window_to=snapshot.window_to,
        )
        return snapshot, info, None


# ------------------------------------------------------------------------------------------ helpers


def _check_arguments(first: object, last: object, grade: object, class_name: object) -> str:
    """The class name as it will be matched. Anything a caller got wrong is a `ValueError`: it is a bug in the
    caller, not a fact about the timetable."""
    for label, value in (("first", first), ("last", last)):
        if not isinstance(value, dt.date) or isinstance(value, dt.datetime):
            raise ValueError(f"{label} must be a date")  # noqa: TRY004 - any wrong argument is a ValueError, by design
    if last < first:  # type: ignore[operator]
        raise ValueError("last must not be before first")
    if (last - first).days + 1 > MAX_RANGE_DAYS:  # type: ignore[operator]
        raise ValueError(f"a range is at most {MAX_RANGE_DAYS} days")
    if isinstance(grade, bool) or not isinstance(grade, int) or grade < 1:
        raise ValueError("grade must be an integer of at least 1")
    if not isinstance(class_name, str):
        raise ValueError("class_name must be text")  # noqa: TRY004 - any wrong argument is a ValueError, by design
    name = normalize_class_name(class_name)
    if not name:
        raise ValueError("class_name must not be empty")
    if len(name) > MAX_CLASS_NAME_LENGTH:
        raise ValueError(f"class_name is at most {MAX_CLASS_NAME_LENGTH} characters")
    return name


@dataclass(frozen=True, slots=True)
class _Found:
    rows: tuple[TimetableRecord, ...] | None  # `None`: no class was found
    match: ClassMatch | None
    raw_names: tuple[str, ...]
    ambiguous: tuple[str, ...]
    known: tuple[tuple[int, str], ...]


def _find_class(records: tuple[TimetableRecord, ...], grade: int, name: str) -> _Found:
    normalised: dict[str, str] = {}
    groups: dict[tuple[int, str], list[TimetableRecord]] = {}
    for record in records:
        key = normalised.setdefault(record.class_name, normalize_class_name(record.class_name))
        groups.setdefault((record.grade, key), []).append(record)
    known = tuple(sorted(groups, key=lambda k: (k[0], _natural(k[1]), k[1])))  # "1" and "01" tie as numbers

    def found(key: tuple[int, str], match: ClassMatch) -> _Found:
        rows = tuple(groups[key])
        return _Found(rows, match, tuple(sorted({r.class_name for r in rows})), (), known)

    if (grade, name) in groups:
        return found((grade, name), ClassMatch.EXACT)
    wanted = _number(name)
    if wanted is not None:
        candidates = [k for k in groups if k[0] == grade and _number(k[1]) == wanted]
        if len(candidates) == 1:
            return found(candidates[0], ClassMatch.NUMERIC)
        if len(candidates) > 1:  # "1" and "01" both exist: never merged, never chosen between
            ambiguous = tuple(sorted((k[1] for k in candidates), key=lambda text: (_natural(text), text)))
            return _Found(None, None, (), ambiguous, known)
    return _Found(None, None, (), (), known)


def _judge_day(
    day: dt.date,
    snapshot: Snapshot,
    by_date: dict[dt.date, list[TimetableRecord]],
    dates_with_rows: set[dt.date],
    registered_through: dt.date | None,
) -> DayTimetable:
    if not snapshot.window_from <= day <= snapshot.window_to:
        return DayTimetable(day, TimetableDayStatus.OUT_OF_WINDOW)
    rows = by_date.get(day)
    if rows:
        return DayTimetable(day, TimetableDayStatus.OK, tuple(sorted(rows, key=_entry_order)))
    if registered_through is not None and day <= registered_through:
        return DayTimetable(day, TimetableDayStatus.NO_DATA, others_have_rows=day in dates_with_rows)
    return DayTimetable(day, TimetableDayStatus.NOT_YET_PUBLISHED)


def _entry_order(record: TimetableRecord) -> tuple:
    """The order of one class's records within a day: by period, then by everything else the record says, so the
    order is fixed whatever the order of the snapshot. (`record.sort_key` puts the class spelling before the
    period, which would let two spellings of one class interleave the periods.)"""
    return (
        record.period, record.subject, record.classroom, record.department, record.track, record.course_time,
        record.academic_year, record.semester, record.neis_loaded_on or dt.date.min, record.class_name, record.source,
    )


def _overall(days: list[DayTimetable]) -> TimetableStatus:
    present = {d.status for d in days}
    if TimetableDayStatus.OK in present:
        return TimetableStatus.OK
    for status in (
        TimetableDayStatus.NOT_YET_PUBLISHED,
        TimetableDayStatus.OUT_OF_WINDOW,
        TimetableDayStatus.NO_DATA,
    ):
        if status in present:
            return TimetableStatus(status.value)
    raise ValueError("a lookup covers at least one day")  # unreachable: first <= last
