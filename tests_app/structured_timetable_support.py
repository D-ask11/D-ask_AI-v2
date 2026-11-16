"""Builders for the timetable lookup *path* tests (router → gate → lookup → projection → text).

Snapshots are made by the real refresh (`tests_app/timetable_lookup_support.py`); the verification record is a
dict shaped like the one a person would write (`dask.structured_lookup.timetable_verification`), so the tests
exercise the real parser. Contents are synthetic. Nothing here touches the network.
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
from dask.structured_lookup import JsonSnapshotStore, TimetableLookup, VerificationGate
from dask.structured_lookup.timetable_verification import (
    TimetableVerification,
    parse_verification_record,
)
from tests_app.timetable_lookup_support import LOOK, T0, make_store, timetable_rows

ORGANIZATION = "대덕소프트웨어마이스터고등학교"
VERIFIED_CLASSES = ((2, "1"), (2, "2"), (3, "1"))
# What the clock reads in the tests: two hours after the collection (T0 = 2026-11-11 06:00 KST, a Wednesday).
NOW = LOOK


def verification_data(store: JsonSnapshotStore | None = None, **over: Any) -> dict[str, Any]:
    """A valid record for the snapshot in `store` (or for a made-up lineage). `over` replaces top-level keys."""
    if store is not None:
        snapshot = store.load()
        assert snapshot is not None
        binding = {
            "atpt_code": snapshot.atpt_code,
            "school_code": snapshot.school_code,
            "created_at": snapshot.created_at.isoformat(),
            "content_sha256": snapshot.content_sha256,
        }
    else:
        binding = {
            "atpt_code": "G10",
            "school_code": "7430310",
            "created_at": T0.isoformat(),
            "content_sha256": "b" * 64,
        }
    data: dict[str, Any] = {
        "schema_version": 1,
        "result": "PASS",
        "verified_on": "2026-11-10",
        "approvers": ["기술 담당", "데이터 담당"],
        "official_source": {
            "kind": "SCHOOL_SCREEN",
            "description": "학교가 제공한 주간 시간표 화면",
            "provided_by": "교무부",
            "provided_on": "2026-11-09",
        },
        "scope": {
            "classes": [{"grade": g, "class_name": c} for g, c in VERIFIED_CLASSES],
            "weeks": ["2026-11-02", "2026-11-09"],
        },
        "comparison": {
            "cells_compared": 180,
            "unexplained_mismatches": 0,
            "explained_mismatches": 2,
            "report_sha256": "a" * 64,
        },
        "snapshot": binding,
    }
    data.update(copy.deepcopy(over))
    return data


def changed(data: dict[str, Any], path: str, value: Any) -> dict[str, Any]:
    """A deep copy of `data` with the dotted `path` set to `value` (`...` as a value deletes the key)."""
    out = copy.deepcopy(data)
    node = out
    *parents, last = path.split(".")
    for part in parents:
        node = node[part]
    if value is ...:
        del node[last]
    else:
        node[last] = value
    return out


def write_record(directory: Path, data: Any, name: str = "timetable-verification.json") -> Path:
    path = directory / name
    path.write_text(json.dumps(data, ensure_ascii=False), encoding="utf-8")
    return path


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
    """A service over a real snapshot, a valid record for it, and a lookup that counts its reads.

    `now` is the clock of the question (and of the gate); `lookup_now` the clock the snapshot's age is read
    with (default `now`). `record` replaces the default record; `store` an already made snapshot.
    """
    store = store if store is not None else make_store(tmp_path, rows)
    data = verification_data(store) if record is None else record
    gate = VerificationGate(parse_verification_record(data), clock=lambda: now)
    counting = CountingLookup(TimetableLookup(store, clock=lambda: lookup_now or now))
    service = StructuredTimetableLookupService(counting, organization=ORGANIZATION, gate=gate, clock=lambda: now)
    return service, counting, store, gate


__all__ = [
    "NOW",
    "ORGANIZATION",
    "VERIFIED_CLASSES",
    "CountingLookup",
    "changed",
    "make_service",
    "record_for",
    "timetable_rows",
    "verification_data",
    "write_record",
]
