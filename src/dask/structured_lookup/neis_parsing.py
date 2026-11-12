"""NEIS rows → internal records, with validation.

Fail-closed: a row that does not look like what NEIS documents (wrong school, bad
date, unknown meal code, no dishes) raises `NeisSchemaError` for the whole fetch.
A partly-parsed snapshot would later read as "the school served nothing that day",
which is the one thing this layer must never claim by accident.

Two rows with the same identity but different content are a source conflict and
are not resolved here by picking one.
"""

from __future__ import annotations

import datetime as dt
import re
from collections.abc import Iterable, Mapping
from typing import Any

from dask.structured_lookup.errors import NeisSchemaError
from dask.structured_lookup.models import (
    MealRecord,
    ScheduleRecord,
    TimetableRecord,
    meal_type_for_code,
    parse_dish_line,
)
from dask.structured_lookup.neis_client import NeisConfig

__all__ = ["TIMETABLE_FIELDS", "parse_meal_rows", "parse_schedule_rows", "parse_timetable_rows"]

_BR = re.compile(r"<br\s*/?>", re.IGNORECASE)
_GRADE_FIELDS = {
    1: "ONE_GRADE_EVENT_YN",
    2: "TW_GRADE_EVENT_YN",
    3: "THREE_GRADE_EVENT_YN",
    4: "FR_GRADE_EVENT_YN",
    5: "FIV_GRADE_EVENT_YN",
    6: "SIX_GRADE_EVENT_YN",
}


def _text(row: Mapping[str, Any], name: str, *, required: bool = True) -> str:
    value = row.get(name)
    if value is None:
        if required:
            raise NeisSchemaError(f"NEIS row is missing {name}")
        return ""
    if not isinstance(value, str | int | float):
        raise NeisSchemaError(f"NEIS field {name} has an unexpected type")
    return str(value).strip()


def _parse_ymd(raw: str, name: str) -> dt.date:
    if len(raw) != 8 or not raw.isdigit():
        raise NeisSchemaError(f"NEIS field {name} is not YYYYMMDD")
    try:
        return dt.date(int(raw[:4]), int(raw[4:6]), int(raw[6:]))
    except ValueError:
        raise NeisSchemaError(f"NEIS field {name} is not a real date") from None


def _ymd(row: Mapping[str, Any], name: str) -> dt.date:
    return _parse_ymd(_text(row, name), name)


def _ymd_optional(row: Mapping[str, Any], name: str) -> dt.date | None:
    raw = _text(row, name, required=False)
    return _parse_ymd(raw, name) if raw else None


def _check_school(row: Mapping[str, Any], config: NeisConfig) -> None:
    if (
        _text(row, "ATPT_OFCDC_SC_CODE") != config.atpt_code
        or _text(row, "SD_SCHUL_CODE") != config.school_code
    ):
        raise NeisSchemaError("NEIS row belongs to a different school than configured")


def _kv_lines(raw: str) -> dict[str, str]:
    """`"탄수화물(g) : 137.1<br/>…"` → mapping; lines without a colon are skipped."""
    out: dict[str, str] = {}
    for line in _BR.split(raw):
        name, sep, value = line.partition(":")
        if sep and name.strip():
            out[name.strip()] = value.strip()
    return out


def parse_meal_rows(rows: Iterable[Mapping[str, Any]], config: NeisConfig) -> list[MealRecord]:
    by_key: dict[tuple[str, str], MealRecord] = {}
    for row in rows:
        _check_school(row, config)
        code = _text(row, "MMEAL_SC_CODE")
        meal_type = meal_type_for_code(code)
        if meal_type is None:
            raise NeisSchemaError(f"unknown NEIS meal code {code!r}")
        date = _ymd(row, "MLSV_YMD")
        dish_text = _text(row, "DDISH_NM")
        dishes = tuple(
            dish for line in _BR.split(dish_text) if (dish := parse_dish_line(line)) is not None
        )
        if not dishes:
            raise NeisSchemaError("NEIS meal row has no dishes")
        record = MealRecord(
            date=date,
            meal_type=meal_type,
            dishes=dishes,
            dish_text_raw=dish_text,
            calories=_text(row, "CAL_INFO", required=False) or None,
            nutrition=_kv_lines(_text(row, "NTR_INFO", required=False)),
            origins=_kv_lines(_text(row, "ORPLC_INFO", required=False)),
            neis_loaded_on=_ymd_optional(row, "LOAD_DTM"),
        )
        _put(by_key, record)
    return sorted(by_key.values(), key=lambda r: r.sort_key)


def parse_schedule_rows(
    rows: Iterable[Mapping[str, Any]], config: NeisConfig
) -> list[ScheduleRecord]:
    by_key: dict[tuple[str, str], ScheduleRecord] = {}
    for row in rows:
        _check_school(row, config)
        date = _ymd(row, "AA_YMD")
        name = _text(row, "EVENT_NM")
        if not name:
            raise NeisSchemaError("NEIS schedule row has an empty EVENT_NM")
        ay = _text(row, "AY")
        if not ay.isdigit():
            raise NeisSchemaError("NEIS field AY is not a year")
        record = ScheduleRecord(
            date=date,
            event_name=name,
            academic_year=int(ay),
            day_type=_text(row, "SBTR_DD_SC_NM"),
            event_content=_text(row, "EVENT_CNTNT", required=False),
            grade_flags={g: _text(row, f, required=False) for g, f in _GRADE_FIELDS.items()},
            neis_loaded_on=_ymd_optional(row, "LOAD_DTM"),
        )
        _put(by_key, record)
    return sorted(by_key.values(), key=lambda r: r.sort_key)


def _put(by_key: dict, record: MealRecord | ScheduleRecord) -> None:
    existing = by_key.get(record.key)
    if existing is None:
        by_key[record.key] = record
    elif existing != record:
        raise NeisSchemaError(f"conflicting NEIS rows share one identity: {record.key}")


# -- hisTimetable ------------------------------------------------------------------------------------

# The fields a `hisTimetable` row is known to carry (observed 2026-11-11, 16 fields). A field outside
# this set is not stored; the refresh reports its name so that a change in NEIS's answer is noticed.
TIMETABLE_FIELDS = frozenset(
    {
        "ATPT_OFCDC_SC_CODE", "ATPT_OFCDC_SC_NM", "SD_SCHUL_CODE", "SCHUL_NM", "AY", "SEM", "ALL_TI_YMD",
        "DGHT_CRSE_SC_NM", "ORD_SC_NM", "DDDEP_NM", "GRADE", "CLASS_NM", "CLRM_NM", "PERIO", "ITRT_CNTNT",
        "LOAD_DTM",
    }
)
# Without these a row is not a timetable entry at all. The others default to "" when absent.
_TIMETABLE_REQUIRED = ("ALL_TI_YMD", "GRADE", "CLASS_NM", "PERIO", "AY", "SEM", "ITRT_CNTNT")


def _verbatim(row: Mapping[str, Any], name: str, *, required: bool) -> str:
    """The field exactly as NEIS gave it: not stripped, not normalised. `None` is "absent"."""
    value = row.get(name)
    if value is None:
        if required:
            raise NeisSchemaError(f"NEIS row is missing {name}")
        return ""
    if isinstance(value, bool) or not isinstance(value, str | int | float):
        raise NeisSchemaError(f"NEIS field {name} has an unexpected type")
    return str(value)


def _positive_int(raw: str, name: str) -> int:
    text = raw.strip()
    if not (text.isascii() and text.isdigit()) or int(text) < 1:
        raise NeisSchemaError(f"NEIS field {name} is not a positive integer")
    return int(text)


def parse_timetable_rows(
    rows: Iterable[Mapping[str, Any]], config: NeisConfig
) -> list[TimetableRecord]:
    """`hisTimetable` rows → records, one per row, in a deterministic order.

    Fail-closed like the other parsers, but only for what makes a row unusable: a row of another school,
    a missing identifying field, a date that is not a real date, a grade / period / year / semester that
    is not a positive integer, an empty class name. One such row fails the whole fetch, so a partly
    parsed answer is never stored.

    What this does **not** do, on purpose: it does not merge rows, drop rows, choose between rows that
    share a slot (`date, grade, class_name, period`) or read anything into `ITRT_CNTNT`. Rows NEIS gave
    twice byte for byte were already removed by `NeisClient` (and counted); every other row is a record,
    including several with different content in one slot.
    """
    records: list[TimetableRecord] = []
    for row in rows:
        _check_school(row, config)
        for name in _TIMETABLE_REQUIRED:
            if row.get(name) is None:
                raise NeisSchemaError(f"NEIS row is missing {name}")
        class_name = _verbatim(row, "CLASS_NM", required=True)
        if not class_name.strip():
            raise NeisSchemaError("NEIS row has an empty CLASS_NM")
        records.append(
            TimetableRecord(
                date=_ymd(row, "ALL_TI_YMD"),
                grade=_positive_int(_verbatim(row, "GRADE", required=True), "GRADE"),
                class_name=class_name,
                period=_positive_int(_verbatim(row, "PERIO", required=True), "PERIO"),
                subject=_verbatim(row, "ITRT_CNTNT", required=True),
                academic_year=_positive_int(_verbatim(row, "AY", required=True), "AY"),
                semester=_positive_int(_verbatim(row, "SEM", required=True), "SEM"),
                department=_verbatim(row, "DDDEP_NM", required=False),
                classroom=_verbatim(row, "CLRM_NM", required=False),
                track=_verbatim(row, "ORD_SC_NM", required=False),
                course_time=_verbatim(row, "DGHT_CRSE_SC_NM", required=False),
                neis_loaded_on=_ymd_optional(row, "LOAD_DTM"),
            )
        )
    return sorted(records, key=lambda r: r.sort_key)
