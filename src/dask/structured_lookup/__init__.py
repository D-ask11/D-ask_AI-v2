"""Structured lookup — school data served from NEIS rather than retrieved from documents.

Meals and the academic schedule are structured data, not RAG corpus material
(AGENTS.md §3). This package is an internal capability: it fetches, caches and
looks up; it is not connected to the chat pipeline, and the way a structured
answer is presented to a user (the response contract) is decided separately.
Timetables (`hisTimetable`) are deliberately not implemented here.
"""

from dask.structured_lookup.errors import (
    NeisApiError,
    NeisConfigError,
    NeisError,
    NeisSchemaError,
    NeisTransportError,
    SnapshotCorruptError,
)
from dask.structured_lookup.meal_lookup import (
    CacheInfo,
    DayLookup,
    DayStatus,
    Freshness,
    FreshnessPolicy,
    MealLookup,
    WeekLookup,
)
from dask.structured_lookup.models import Dish, MealRecord, MealType, ScheduleRecord
from dask.structured_lookup.neis_client import FetchResult, NeisClient, NeisConfig
from dask.structured_lookup.schedule_lookup import (
    RangeLookup,
    ScheduleLookup,
    ScheduleStatus,
    applies_to_grade,
)
from dask.structured_lookup.schedule_reconciliation import (
    Finding,
    FindingStatus,
    OfficialCalendar,
    ReconciliationReport,
    reconcile,
)
from dask.structured_lookup.snapshot import (
    MEALS,
    SCHEDULE,
    JsonSnapshotStore,
    RefreshOutcome,
    RefreshStatus,
    academic_year_window,
    refresh,
)

__all__ = [
    "MEALS",
    "SCHEDULE",
    "CacheInfo",
    "DayLookup",
    "DayStatus",
    "Dish",
    "FetchResult",
    "Finding",
    "FindingStatus",
    "Freshness",
    "FreshnessPolicy",
    "JsonSnapshotStore",
    "MealLookup",
    "MealRecord",
    "MealType",
    "NeisApiError",
    "NeisClient",
    "NeisConfig",
    "NeisConfigError",
    "NeisError",
    "NeisSchemaError",
    "NeisTransportError",
    "OfficialCalendar",
    "RangeLookup",
    "ReconciliationReport",
    "RefreshOutcome",
    "RefreshStatus",
    "ScheduleLookup",
    "ScheduleRecord",
    "ScheduleStatus",
    "SnapshotCorruptError",
    "WeekLookup",
    "academic_year_window",
    "applies_to_grade",
    "reconcile",
    "refresh",
]
