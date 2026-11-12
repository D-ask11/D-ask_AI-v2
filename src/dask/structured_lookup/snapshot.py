"""JSON snapshot cache and its refresh protocol.

Why a local JSON file and not PostgreSQL: the production runtime keeps
conversations in-process and the operating database is not approved (ADR-016
A-6), so a database-backed cache could not run there; the data is a few hundred
rows for one school and one reader; and a file replaced atomically needs no new
infrastructure. Redis is out of scope.

Refresh protocol (the contract the tests pin):

  * the snapshot file is replaced only after a fetch *and* parse both succeeded,
    by write-to-temp + fsync + `os.replace`, so a reader sees the old file or the
    new one, never a torn one;
  * any failure leaves the last good snapshot byte-for-byte untouched and is
    recorded in a separate `<dataset>.status.json`. That includes a failed *write*
    (`SNAPSHOT_WRITE_FAILED`: type and errno only, never the OS message), and a status
    file that cannot be written is logged but never changes the outcome;
  * an empty answer never overwrites a non-empty snapshot unless explicitly
    allowed — NEIS publishing nothing is far likelier to be a fault than a wipe;
  * three times are kept apart: `created_at` (first snapshot of this lineage,
    never rewritten), `last_success_at` (last successful fetch, even if nothing
    changed) and `last_changed_at` (last time the content hash moved). Freshness is
    judged on `last_success_at`;
  * `content_sha256` covers the records' content only, so "unchanged" is decided by
    content, not by NEIS's `LOAD_DTM` (the load date of the whole batch, not a
    per-row modification time; it is stored but excluded from the hash).
"""

from __future__ import annotations

import datetime as dt
import hashlib
import json
import logging
import os
import tempfile
from collections import Counter
from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from enum import StrEnum
from pathlib import Path
from typing import Any

from dask.structured_lookup.errors import NeisError, SnapshotCorruptError
from dask.structured_lookup.models import MealRecord, ScheduleRecord, TimetableRecord
from dask.structured_lookup.neis_client import FetchResult, NeisClient, NeisConfig
from dask.structured_lookup.neis_parsing import (
    TIMETABLE_FIELDS,
    parse_meal_rows,
    parse_schedule_rows,
    parse_timetable_rows,
)

__all__ = [
    "MEALS",
    "SCHEDULE",
    "TIMETABLE",
    "DatasetSpec",
    "JsonSnapshotStore",
    "RefreshOutcome",
    "RefreshStatus",
    "Snapshot",
    "academic_year_window",
    "refresh",
    "timetable_window",
]

_logger = logging.getLogger("dask.structured_lookup.snapshot")
_SCHEMA_VERSION = 1
_MAX_EXAMPLES = 20


@dataclass(frozen=True, slots=True)
class DatasetSpec:
    """What differs between datasets. The optional fields default to the behaviour every dataset had
    before they existed, so a spec that does not set them is read exactly as it always was:

    window_rule          today -> (from, to). `None`: the academic year (`academic_year_window`).
    empty_replacement    (existing snapshot, new window) -> may an *empty* answer replace a non-empty
                         snapshot? `None`: never (unless `allow_empty`), as it always was.
    observe              (fetch, records, existing snapshot, window) -> counts worth keeping about this
                         fetch. `None`: nothing is observed and nothing extra is recorded.
    """

    name: str
    endpoint: str
    window_params: Callable[[dt.date, dt.date], dict[str, str]]
    parse: Callable[[Iterable[Mapping[str, Any]], NeisConfig], Sequence[Any]]
    record_type: type
    window_rule: Callable[[dt.date], tuple[dt.date, dt.date]] | None = None
    empty_replacement: Callable[[Snapshot, tuple[dt.date, dt.date]], bool] | None = None
    observe: (
        Callable[[FetchResult, Sequence[Any], Snapshot | None, tuple[dt.date, dt.date]], Mapping[str, Any]]
        | None
    ) = None

    def decode(self, data: Mapping[str, Any]) -> Any:
        return self.record_type.from_dict(data)

    def window_for(self, today: dt.date) -> tuple[dt.date, dt.date]:
        return (self.window_rule or academic_year_window)(today)


def _ymd(d: dt.date) -> str:
    return d.strftime("%Y%m%d")


MEALS = DatasetSpec(
    name="meals",
    endpoint="mealServiceDietInfo",
    window_params=lambda a, b: {"MLSV_FROM_YMD": _ymd(a), "MLSV_TO_YMD": _ymd(b)},
    parse=parse_meal_rows,
    record_type=MealRecord,
)
SCHEDULE = DatasetSpec(
    name="schedule",
    endpoint="SchoolSchedule",
    window_params=lambda a, b: {"AA_FROM_YMD": _ymd(a), "AA_TO_YMD": _ymd(b)},
    parse=parse_schedule_rows,
    record_type=ScheduleRecord,
)


def academic_year_window(today: dt.date) -> tuple[dt.date, dt.date]:
    """March 1 … end of February of the academic year containing `today`."""
    year = today.year if today.month >= 3 else today.year - 1
    return dt.date(year, 3, 1), dt.date(year + 1, 3, 1) - dt.timedelta(days=1)


# -- timetable -------------------------------------------------------------------------------------------
#
# A timetable changes week by week and NEIS registers only a few weeks ahead (observed 2026-11-11: through
# 2026-12-05), so it is fetched for a rolling window around today instead of the whole academic year
# (about 17 000 rows, 18 pages). A request for dates NEIS has not registered yet is `INFO-200`, not an error.

TIMETABLE_DAYS_BEFORE = 7
TIMETABLE_DAYS_AFTER = 35


def timetable_window(today: dt.date) -> tuple[dt.date, dt.date]:
    return (
        today - dt.timedelta(days=TIMETABLE_DAYS_BEFORE),
        today + dt.timedelta(days=TIMETABLE_DAYS_AFTER),
    )


def _timetable_empty_replacement(existing: Snapshot, window: tuple[dt.date, dt.date]) -> bool:
    """May an empty answer replace `existing`?

    Yes only when NEIS had nothing in the *new* window to begin with: the term is over and the window has
    moved past the last registered day (a holiday), which is not a loss. If the snapshot held any record
    inside the new window, an empty answer is NEIS withdrawing data it had given — far likelier a fault
    than a decision — and the snapshot is protected.
    """
    return not any(window[0] <= r.date <= window[1] for r in existing.records)


_TIMETABLE_OPTIONAL_FIELDS = ("DDDEP_NM", "CLRM_NM", "ORD_SC_NM", "DGHT_CRSE_SC_NM")
_MAX_REPORTED_NAMES = 20


def _timetable_observations(
    fetched: FetchResult,
    records: Sequence[TimetableRecord],
    existing: Snapshot | None,
    window: tuple[dt.date, dt.date],
) -> dict[str, Any]:
    """Counts and names only — never a subject. They let the operator see what NEIS really sends before
    anyone decides what is acceptable: nothing here is a limit, nothing refuses a refresh."""
    per_slot = Counter(r.slot for r in records)
    by_content: dict[tuple[str, str], set[dt.date | None]] = {}
    for r in records:
        by_content.setdefault(r.key, set()).add(r.neis_loaded_on)
    identical = Counter(json.dumps(r.to_dict(), sort_keys=True, ensure_ascii=False) for r in records)
    observed: dict[str, Any] = {
        "rows_reported": fetched.reported_total,
        "exact_duplicate_rows_removed": fetched.duplicates_removed,
        "records": len(records),
        "slots": len(per_slot),
        "multi_record_slots": sum(1 for n in per_slot.values() if n > 1),
        "max_records_per_slot": max(per_slot.values(), default=0),
        "identical_records": sum(n - 1 for n in identical.values()),
        "load_date_variants": sum(1 for loads in by_content.values() if len(loads) > 1),
        "empty_subject_records": sum(1 for r in records if not r.subject.strip()),
        "subject_edge_whitespace_records": sum(1 for r in records if r.subject != r.subject.strip()),
        "rows_missing_optional_fields": sum(
            1 for row in fetched.rows if any(row.get(n) is None for n in _TIMETABLE_OPTIONAL_FIELDS)
        ),
    }
    unknown = sorted({name for row in fetched.rows for name in row} - TIMETABLE_FIELDS)
    if unknown:
        observed["unknown_fields"] = unknown[:_MAX_REPORTED_NAMES]
    if existing is not None:
        observed["previous_records_in_window"] = sum(
            1 for r in existing.records if window[0] <= r.date <= window[1]
        )
    if not records:
        observed["empty_response"] = True
    return observed


TIMETABLE = DatasetSpec(
    name="timetable",
    endpoint="hisTimetable",
    window_params=lambda a, b: {"TI_FROM_YMD": _ymd(a), "TI_TO_YMD": _ymd(b)},
    parse=parse_timetable_rows,
    record_type=TimetableRecord,
    window_rule=timetable_window,
    empty_replacement=_timetable_empty_replacement,
    observe=_timetable_observations,
)


@dataclass(frozen=True, slots=True)
class Snapshot:
    dataset: str
    atpt_code: str
    school_code: str
    window_from: dt.date
    window_to: dt.date
    created_at: dt.datetime
    last_success_at: dt.datetime
    last_changed_at: dt.datetime
    content_sha256: str
    records: tuple[Any, ...]

    @property
    def latest_record_date(self) -> dt.date | None:
        return max((r.date for r in self.records), default=None)


def _comparable(record: Any) -> dict[str, Any]:
    """The record as compared and hashed: `neis_loaded_on` (NEIS's batch load date) excluded.

    Observed 2026-10-19: every SchoolSchedule row carried that day's LOAD_DTM, so
    keeping it would report a change on every refresh.
    """
    data = record.to_dict()
    data.pop("neis_loaded_on", None)
    return data


def content_hash(records: Iterable[Any]) -> str:
    payload = json.dumps(
        [_comparable(r) for r in records],
        sort_keys=True,
        ensure_ascii=False,
        separators=(",", ":"),
    )
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


class JsonSnapshotStore:
    """`<cache_dir>/<dataset>.json` plus `<dataset>.status.json`."""

    def __init__(self, cache_dir: str | os.PathLike[str], spec: DatasetSpec) -> None:
        self._dir = Path(cache_dir)
        self._spec = spec

    @property
    def spec(self) -> DatasetSpec:
        return self._spec

    @property
    def snapshot_path(self) -> Path:
        return self._dir / f"{self._spec.name}.json"

    @property
    def status_path(self) -> Path:
        return self._dir / f"{self._spec.name}.status.json"

    def load(self) -> Snapshot | None:
        """The stored snapshot, `None` if there is none, `SnapshotCorruptError` if untrusted."""
        try:
            text = self.snapshot_path.read_text(encoding="utf-8")
        except FileNotFoundError:
            return None
        except OSError:
            raise SnapshotCorruptError("snapshot file is unreadable") from None
        try:
            data = json.loads(text)
            if data["schema_version"] != _SCHEMA_VERSION or data["dataset"] != self._spec.name:
                raise SnapshotCorruptError("snapshot schema_version or dataset mismatch")
            records = tuple(self._spec.decode(r) for r in data["records"])
            snapshot = Snapshot(
                dataset=data["dataset"],
                atpt_code=data["school"]["atpt_code"],
                school_code=data["school"]["school_code"],
                window_from=dt.date.fromisoformat(data["window"]["from"]),
                window_to=dt.date.fromisoformat(data["window"]["to"]),
                created_at=dt.datetime.fromisoformat(data["created_at"]),
                last_success_at=dt.datetime.fromisoformat(data["last_success_at"]),
                last_changed_at=dt.datetime.fromisoformat(data["last_changed_at"]),
                content_sha256=data["content_sha256"],
                records=records,
            )
        except SnapshotCorruptError:
            raise
        except (ValueError, KeyError, TypeError):
            raise SnapshotCorruptError("snapshot file is not valid") from None
        if content_hash(records) != snapshot.content_sha256:
            raise SnapshotCorruptError("snapshot content does not match its recorded hash")
        for stamp in (snapshot.created_at, snapshot.last_success_at, snapshot.last_changed_at):
            if stamp.tzinfo is None:
                raise SnapshotCorruptError("snapshot timestamps must carry a UTC offset")
        return snapshot

    def save(self, snapshot: Snapshot) -> None:
        document = {
            "schema_version": _SCHEMA_VERSION,
            "dataset": snapshot.dataset,
            "school": {"atpt_code": snapshot.atpt_code, "school_code": snapshot.school_code},
            "window": {
                "from": snapshot.window_from.isoformat(),
                "to": snapshot.window_to.isoformat(),
            },
            "created_at": snapshot.created_at.isoformat(),
            "last_success_at": snapshot.last_success_at.isoformat(),
            "last_changed_at": snapshot.last_changed_at.isoformat(),
            "content_sha256": snapshot.content_sha256,
            "records": [r.to_dict() for r in snapshot.records],
        }
        self._atomic_write(self.snapshot_path, document)

    def load_status(self) -> dict[str, Any] | None:
        try:
            data = json.loads(self.status_path.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            return None
        return data if isinstance(data, dict) else None

    def save_status(self, document: Mapping[str, Any]) -> None:
        self._atomic_write(self.status_path, {"schema_version": _SCHEMA_VERSION, **document})

    def _atomic_write(self, path: Path, document: Mapping[str, Any]) -> None:
        self._dir.mkdir(parents=True, exist_ok=True)
        fd, tmp_name = tempfile.mkstemp(dir=self._dir, prefix=f".{path.name}.", suffix=".tmp")
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as handle:
                json.dump(document, handle, ensure_ascii=False, indent=1, sort_keys=True)
                handle.write("\n")
                handle.flush()
                os.fsync(handle.fileno())
            os.replace(tmp_name, path)
        except BaseException:
            try:
                os.unlink(tmp_name)
            except FileNotFoundError:
                pass
            raise
        try:  # make the rename durable; best effort, not every filesystem allows it
            dir_fd = os.open(self._dir, os.O_RDONLY)
            try:
                os.fsync(dir_fd)
            finally:
                os.close(dir_fd)
        except OSError:
            pass


class RefreshStatus(StrEnum):
    UPDATED = "UPDATED"
    UNCHANGED = "UNCHANGED"
    FAILED = "FAILED"


@dataclass(frozen=True, slots=True)
class RefreshOutcome:
    status: RefreshStatus
    dataset: str
    record_count: int = 0
    added: int = 0
    removed: int = 0
    modified: int = 0
    changed_examples: tuple[str, ...] = ()
    error_code: str | None = None
    error_message: str | None = None
    # What this fetch showed, as counts (see `DatasetSpec.observe`). Empty for a dataset that observes
    # nothing, and then nothing is added to the status file or the report.
    observations: Mapping[str, Any] = field(default_factory=dict)


def refresh(
    client: NeisClient,
    store: JsonSnapshotStore,
    spec: DatasetSpec,
    *,
    window: tuple[dt.date, dt.date],
    now: dt.datetime,
    allow_empty: bool = False,
) -> RefreshOutcome:
    """Fetch `window`, and replace the snapshot only if everything succeeded."""
    if now.tzinfo is None:
        raise ValueError("now must be timezone-aware")
    config = client.config
    try:
        existing = store.load()
    except SnapshotCorruptError:
        existing = None  # untrusted: nothing to preserve, a good fetch may replace it
    if existing is not None and (
        existing.atpt_code != config.atpt_code or existing.school_code != config.school_code
    ):
        existing = None

    try:
        fetched = client.fetch(spec.endpoint, spec.window_params(*window))
        records = tuple(spec.parse(fetched.rows, config))
    except NeisError as exc:
        # An outage, an API error or an answer that breaks the contract is a failure, never an empty
        # result: nothing is saved and the previous snapshot stays.
        return _failed(store, spec, now, exc.code, str(exc))

    observations = _observe(spec, fetched, records, existing, window)

    # NEIS said "no data" (INFO-200) where the snapshot has data. Whether that may replace it is the
    # dataset's call; by default it may not.
    if (
        not records
        and existing is not None
        and existing.records
        and not allow_empty
        and (spec.empty_replacement is None or not spec.empty_replacement(existing, window))
    ):
        return _failed(
            store,
            spec,
            now,
            "EMPTY_REPLACEMENT_REFUSED",
            "NEIS returned no rows; the existing non-empty snapshot was kept",
            observations,
        )

    digest = content_hash(records)
    if existing is not None and existing.content_sha256 == digest and (
        (existing.window_from, existing.window_to) == window
    ):
        snapshot = Snapshot(
            dataset=spec.name,
            atpt_code=config.atpt_code,
            school_code=config.school_code,
            window_from=window[0],
            window_to=window[1],
            created_at=existing.created_at,
            last_success_at=now,
            last_changed_at=existing.last_changed_at,
            content_sha256=digest,
            records=existing.records,
        )
        status, added, removed, modified, examples = RefreshStatus.UNCHANGED, 0, 0, 0, ()
    else:
        added, removed, modified, examples = _diff(existing.records if existing else (), records)
        snapshot = Snapshot(
            dataset=spec.name,
            atpt_code=config.atpt_code,
            school_code=config.school_code,
            window_from=window[0],
            window_to=window[1],
            created_at=existing.created_at if existing else now,
            last_success_at=now,
            last_changed_at=now,
            content_sha256=digest,
            records=records,
        )
        status = RefreshStatus.UPDATED

    try:
        store.save(snapshot)
    except OSError as exc:  # disk full, permission, read-only mount: the old file is untouched
        return _failed(store, spec, now, "SNAPSHOT_WRITE_FAILED", os_error_summary(exc), observations)
    outcome = RefreshOutcome(
        status=status,
        dataset=spec.name,
        record_count=len(snapshot.records),
        added=added,
        removed=removed,
        modified=modified,
        changed_examples=examples,
        observations=observations,
    )
    _record_attempt(store, now, outcome)
    _logger.info(
        "structured lookup refreshed",
        extra={
            "dataset": spec.name,
            "refresh_status": status.value,
            "record_count": outcome.record_count,
            "added": added,
            "removed": removed,
            "modified": modified,
        },
    )
    if observations:
        _logger.info(
            "structured lookup observations", extra={"dataset": spec.name, "observations": dict(observations)}
        )
    return outcome


def _observe(
    spec: DatasetSpec,
    fetched: FetchResult,
    records: Sequence[Any],
    existing: Snapshot | None,
    window: tuple[dt.date, dt.date],
) -> dict[str, Any]:
    """The dataset's observations, best effort: a report must never decide the outcome, so a fault in
    producing it is logged and the refresh goes on without it."""
    if spec.observe is None:
        return {}
    try:
        return dict(spec.observe(fetched, records, existing, window))
    except Exception:  # noqa: BLE001 - see the docstring
        _logger.warning("structured lookup observations failed", extra={"dataset": spec.name})
        return {}


def _failed(
    store: JsonSnapshotStore,
    spec: DatasetSpec,
    now: dt.datetime,
    code: str,
    message: str,
    observations: Mapping[str, Any] | None = None,
) -> RefreshOutcome:
    outcome = RefreshOutcome(
        status=RefreshStatus.FAILED,
        dataset=spec.name,
        error_code=code,
        error_message=message[:200],
        observations=dict(observations or {}),
    )
    _record_attempt(store, now, outcome)
    _logger.warning(
        "structured lookup refresh failed; previous snapshot kept",
        extra={"dataset": spec.name, "error_code": code},
    )
    return outcome


def os_error_summary(exc: OSError) -> str:
    """`PermissionError (errno 13)` — the type and errno only.

    `str(exc)` carries file names and whatever text the OS or a wrapper put there; the
    summary is what reaches the status file, stdout and the journal.
    """
    return f"{type(exc).__name__} (errno {exc.errno})"


def _record_attempt(store: JsonSnapshotStore, now: dt.datetime, outcome: RefreshOutcome) -> None:
    """Best effort: the status file is a report, and failing to write it must not change the outcome.

    A good snapshot that was already saved stays reported as saved; a failure that could not
    be recorded is still returned to the caller and logged.
    """
    document: dict[str, Any] = {
        "last_attempt_at": now.isoformat(),
        "last_outcome": outcome.status.value,
        "last_error": (
            {"code": outcome.error_code, "message": outcome.error_message}
            if outcome.status is RefreshStatus.FAILED
            else None
        ),
    }
    if outcome.observations:  # only a dataset that observes anything gets the key
        document["observations"] = dict(outcome.observations)
    try:
        store.save_status(document)
    except OSError as exc:
        _logger.warning(
            "structured lookup refresh status could not be recorded",
            extra={"dataset": store.spec.name, "error_type": type(exc).__name__},
        )


def _diff(
    old: Sequence[Any], new: Sequence[Any]
) -> tuple[int, int, int, tuple[str, ...]]:
    old_by = {r.key: _comparable(r) for r in old}
    new_by = {r.key: _comparable(r) for r in new}
    added = sorted(new_by.keys() - old_by.keys())
    removed = sorted(old_by.keys() - new_by.keys())
    modified = sorted(k for k in new_by.keys() & old_by.keys() if new_by[k] != old_by[k])
    examples = (
        [f"+ {k[0]} {k[1]}" for k in added]
        + [f"- {k[0]} {k[1]}" for k in removed]
        + [f"~ {k[0]} {k[1]}" for k in modified]
    )[:_MAX_EXAMPLES]
    return len(added), len(removed), len(modified), tuple(examples)
