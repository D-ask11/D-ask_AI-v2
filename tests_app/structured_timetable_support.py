"""Builders for the timetable lookup *path* tests (router → gate → lookup → projection → text).

Snapshots are made by the real refresh (`tests_app/timetable_lookup_support.py`); the verification record is a dict
shaped like the one the comparison tool writes (`dask.structured_lookup.timetable_verification`, schema 2), so the
tests exercise the real parser, and its day digests come from the real lookup, so they are what the gate will
recompute. Contents are synthetic and nothing here is a real verification. Nothing here touches the network.
"""

from __future__ import annotations

import copy
import datetime as dt
import json
from pathlib import Path
from typing import Any

from dask.application.structured_timetable_lookup import (
    StructuredTimetableLookupService,
)
from dask.structured_lookup import (
    JsonSnapshotStore,
    TimetableLookup,
    VerificationGate,
    VerificationRecordFile,
    cell_digest,
)
from dask.structured_lookup.timetable_lookup import TimetableDayStatus
from dask.structured_lookup.timetable_verification import (
    TimetableVerification,
    parse_verification_record,
)
from tests_app.timetable_lookup_support import LOOK, T0, make_store, timetable_rows

ORGANIZATION = "대덕소프트웨어마이스터고등학교"
VERIFIED_CLASSES = ((2, "1"), (2, "2"), (3, "1"))
# The days the default record verifies: the week of 11-09 and the one before, Monday to Saturday plus the Sundays.
VERIFIED_FIRST = dt.date(2026, 11, 4)
VERIFIED_LAST = dt.date(2026, 11, 15)
# What the clock reads in the tests: two hours after the collection (T0 = 2026-11-11 06:00 KST, a Wednesday).
NOW = LOOK
RECORD_NAME = "timetable-verification.json"
ENTRY_ID = "v-20261110-aaaa0001"


def cells_for(
    store: JsonSnapshotStore,
    classes=VERIFIED_CLASSES,
    first: dt.date = VERIFIED_FIRST,
    last: dt.date = VERIFIED_LAST,
    now: dt.datetime = T0,
) -> list[dict[str, Any]]:
    """The verified days of `classes` from `first` to `last` as the comparison tool would record them: what the
    snapshot holds, with `NO_LESSON` standing for a day it has no rows for (the 'official' side agreed).
    `now` is the clock the snapshot is read with (it must be near the snapshot's collection)."""
    cells = []
    lookup = TimetableLookup(store, clock=lambda: now)
    for grade, name in classes:
        result = lookup.for_range(first, last, grade, name)
        for day in result.days:
            if day.status not in (TimetableDayStatus.OK, TimetableDayStatus.NO_DATA):
                continue  # NEIS cannot answer: such a day is never in a verification
            entries = [(e.period, e.subject) for e in day.entries]
            cells.append(
                {
                    "grade": grade, "class_name": name, "date": day.date.isoformat(),
                    "official": "LESSONS" if entries else "NO_LESSON",
                    "entries_sha256": cell_digest(grade, name, day.date, entries),
                }
            )
    return cells


def hand_cell(grade: int, class_name: str, date: dt.date, entries=()) -> dict[str, Any]:
    """A verified day written by hand (for cases the comparison tool would not produce, such as a class NEIS lacks)."""
    entries = list(entries)
    return {
        "grade": grade, "class_name": class_name, "date": date.isoformat(),
        "official": "LESSONS" if entries else "NO_LESSON",
        "entries_sha256": cell_digest(grade, class_name, date, entries),
    }


def entry_data(store: JsonSnapshotStore | None = None, **over: Any) -> dict[str, Any]:
    """One verification. `over` replaces its top-level keys (`cells` among them)."""
    if store is not None:
        snapshot = store.load()
        assert snapshot is not None
        binding = {"created_at": snapshot.created_at.isoformat(), "content_sha256": snapshot.content_sha256}
        cells = cells_for(store)
    else:
        binding = {"created_at": T0.isoformat(), "content_sha256": "b" * 64}
        cells = [
            {
                "grade": g, "class_name": c, "date": "2026-11-11", "official": "NO_LESSON",
                "entries_sha256": cell_digest(g, c, dt.date(2026, 11, 11), []),
            }
            for g, c in VERIFIED_CLASSES
        ]
    data: dict[str, Any] = {
        "verification_id": ENTRY_ID,
        "result": "PASS",
        "verified_on": "2026-11-10",
        "approvers": ["기술 담당", "데이터 담당"],
        "official_source": {
            "kind": "SCHOOL_SCREEN",
            "description": "학교가 제공한 주간 시간표 화면",
            "provided_by": "교무부",
            "provided_on": "2026-11-09",
            "file_sha256": "c" * 64,
        },
        "comparison": {
            "cells_compared": len(cells),
            "unexplained_mismatches": 0,
            "explained_mismatches": [],
            "report_sha256": "a" * 64,
        },
        "snapshot": binding,
        "cells": cells,
    }
    data.update(copy.deepcopy(over))
    if "cells" in over and "comparison" not in over:
        data["comparison"]["cells_compared"] = len(data["cells"])
    return data


def verification_data(store: JsonSnapshotStore | None = None, *entries: dict[str, Any], **over: Any) -> dict[str, Any]:
    """A valid record (one verification unless `entries` are given). `over` replaces top-level keys of the
    *first/only* verification — use `entry_data` and pass the entries for a ledger of several."""
    ledger = list(entries) or [entry_data(store, **over)]
    return {
        "schema_version": 2,
        "school": {"atpt_code": "G10", "school_code": "7430310"},
        "verifications": ledger,
    }


def changed(data: Any, path: str, value: Any) -> Any:
    """A deep copy of `data` with the dotted `path` set to `value` (`...` deletes; numbers index lists)."""
    out = copy.deepcopy(data)
    node = out
    *parents, last = path.split(".")
    for part in parents:
        node = node[int(part)] if isinstance(node, list) else node[part]
    if value is ...:
        if isinstance(node, list):
            del node[int(last)]
        else:
            del node[last]
    elif isinstance(node, list):
        node[int(last)] = value
    else:
        node[last] = value
    return out


def write_record(directory: Path, data: Any, name: str = RECORD_NAME) -> Path:
    path = directory / name
    path.write_text(json.dumps(data, ensure_ascii=False), encoding="utf-8")
    return path


def replace_record(path: Path, data: Any) -> None:
    """Replace the record the way the tool does: a new file renamed over the old one (a new inode)."""
    temporary = path.with_name(path.name + ".new")
    temporary.write_text(json.dumps(data, ensure_ascii=False), encoding="utf-8")
    temporary.replace(path)


def record_for(store: JsonSnapshotStore, **over: Any) -> TimetableVerification:
    return parse_verification_record(verification_data(store, **over))


class CountingLookup:
    """Wraps a `TimetableLookup`, counting snapshot reads."""

    def __init__(self, inner: TimetableLookup) -> None:
        self.inner = inner
        self.reads = 0

    def for_range(self, *args: Any, **kwargs: Any):
        self.reads += 1
        return self.inner.for_range(*args, **kwargs)


def make_service(
    tmp_path: Path,
    *,
    rows: list[dict] | None = None,
    now: dt.datetime = NOW,
    lookup_now: dt.datetime | None = None,
    record: dict[str, Any] | None = None,
    store: JsonSnapshotStore | None = None,
) -> tuple[StructuredTimetableLookupService, CountingLookup, JsonSnapshotStore, VerificationGate]:
    """A service over a real snapshot, a valid record file for it (`tmp_path/timetable-verification.json`, which a
    test may replace) and a lookup that counts its reads.

    `now` is the clock of the question (and of the gate); `lookup_now` the clock the snapshot's age is read
    with (default `now`). `record` replaces the default record; `store` an already made snapshot.
    """
    store = store if store is not None else make_store(tmp_path, rows)
    data = verification_data(store) if record is None else record
    gate = VerificationGate(VerificationRecordFile(write_record(tmp_path, data)), clock=lambda: now)
    counting = CountingLookup(TimetableLookup(store, clock=lambda: lookup_now or now))
    service = StructuredTimetableLookupService(counting, organization=ORGANIZATION, gate=gate, clock=lambda: now)
    return service, counting, store, gate


__all__ = [
    "ENTRY_ID",
    "NOW",
    "ORGANIZATION",
    "RECORD_NAME",
    "VERIFIED_CLASSES",
    "CountingLookup",
    "cells_for",
    "changed",
    "entry_data",
    "hand_cell",
    "make_service",
    "record_for",
    "replace_record",
    "timetable_rows",
    "verification_data",
    "write_record",
]
