"""Internal data models for NEIS school data (meals, academic schedule).

Both are *structured lookup* data: they never enter the RAG corpus and are not
retrieval evidence (AGENTS.md §3). Every record is a frozen value with a
lossless `to_dict` / `from_dict` pair, because the JSON snapshot is the only
persistence and a round trip must not change a record.

Source fields NEIS gives are kept as given (`grade_flags`, `origins`,
`neis_loaded_on`); nothing is generated. A meal type the school did not serve is
absent, never filled in.
"""

from __future__ import annotations

import datetime as dt
import json
import re
from collections.abc import Mapping
from dataclasses import dataclass, field
from enum import StrEnum
from typing import Any

__all__ = [
    "MEAL_SOURCE",
    "SCHEDULE_SOURCE",
    "TIMETABLE_SOURCE",
    "Dish",
    "MealRecord",
    "MealType",
    "ScheduleRecord",
    "TimetableRecord",
    "parse_dish_line",
]

MEAL_SOURCE = "NEIS 교육정보 개방 포털 mealServiceDietInfo"
SCHEDULE_SOURCE = "NEIS 교육정보 개방 포털 SchoolSchedule"
TIMETABLE_SOURCE = "NEIS 교육정보 개방 포털 hisTimetable"


class MealType(StrEnum):
    BREAKFAST = "조식"
    LUNCH = "중식"
    DINNER = "석식"


_MEAL_BY_CODE = {"1": MealType.BREAKFAST, "2": MealType.LUNCH, "3": MealType.DINNER}
_ORDER = {MealType.BREAKFAST: 0, MealType.LUNCH: 1, MealType.DINNER: 2}

# A dish line ends with an allergen group like "(1.2.5.6)": digits and dots only.
# A name that itself contains parentheses — "땡초주먹밥(셀프) (1.5.6)" — keeps them.
_ALLERGEN_TAIL = re.compile(r"\s*\(([0-9]+(?:\.[0-9]+)*)\)\s*$")


@dataclass(frozen=True, slots=True)
class Dish:
    name: str
    allergens: tuple[int, ...] = ()


def parse_dish_line(line: str) -> Dish | None:
    """One `<br/>`-separated line of `DDISH_NM` → `Dish`; blank → None."""
    text = line.strip()
    if not text:
        return None
    match = _ALLERGEN_TAIL.search(text)
    if match is None:
        return Dish(name=text)
    name = text[: match.start()].strip()
    if not name:
        return Dish(name=text)
    return Dish(name=name, allergens=tuple(int(n) for n in match.group(1).split(".")))


def meal_type_for_code(code: str) -> MealType | None:
    return _MEAL_BY_CODE.get(code)


@dataclass(frozen=True, slots=True)
class MealRecord:
    date: dt.date
    meal_type: MealType
    dishes: tuple[Dish, ...]
    dish_text_raw: str
    calories: str | None = None
    nutrition: Mapping[str, str] = field(default_factory=dict)
    origins: Mapping[str, str] = field(default_factory=dict)
    neis_loaded_on: dt.date | None = None
    source: str = MEAL_SOURCE

    @property
    def key(self) -> tuple[str, str]:
        return (self.date.isoformat(), self.meal_type.value)

    @property
    def sort_key(self) -> tuple[dt.date, int]:
        return (self.date, _ORDER[self.meal_type])

    def to_dict(self) -> dict[str, Any]:
        return {
            "date": self.date.isoformat(),
            "meal_type": self.meal_type.value,
            "dishes": [{"name": d.name, "allergens": list(d.allergens)} for d in self.dishes],
            "dish_text_raw": self.dish_text_raw,
            "calories": self.calories,
            "nutrition": dict(self.nutrition),
            "origins": dict(self.origins),
            "neis_loaded_on": self.neis_loaded_on.isoformat() if self.neis_loaded_on else None,
            "source": self.source,
        }

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> MealRecord:
        loaded = data.get("neis_loaded_on")
        return cls(
            date=dt.date.fromisoformat(data["date"]),
            meal_type=MealType(data["meal_type"]),
            dishes=tuple(Dish(d["name"], tuple(d["allergens"])) for d in data["dishes"]),
            dish_text_raw=data["dish_text_raw"],
            calories=data.get("calories"),
            nutrition=dict(data.get("nutrition", {})),
            origins=dict(data.get("origins", {})),
            neis_loaded_on=dt.date.fromisoformat(loaded) if loaded else None,
            source=data.get("source", MEAL_SOURCE),
        )


@dataclass(frozen=True, slots=True)
class ScheduleRecord:
    """One NEIS `SchoolSchedule` row. `grade_flags` keeps NEIS's own Y / N / * per grade."""

    date: dt.date
    event_name: str
    academic_year: int
    day_type: str
    event_content: str = ""
    grade_flags: Mapping[int, str] = field(default_factory=dict)
    neis_loaded_on: dt.date | None = None
    source: str = SCHEDULE_SOURCE

    @property
    def key(self) -> tuple[str, str]:
        return (self.date.isoformat(), self.event_name)

    @property
    def sort_key(self) -> tuple[dt.date, str]:
        return (self.date, self.event_name)

    def to_dict(self) -> dict[str, Any]:
        return {
            "date": self.date.isoformat(),
            "event_name": self.event_name,
            "academic_year": self.academic_year,
            "day_type": self.day_type,
            "event_content": self.event_content,
            "grade_flags": {str(g): v for g, v in sorted(self.grade_flags.items())},
            "neis_loaded_on": self.neis_loaded_on.isoformat() if self.neis_loaded_on else None,
            "source": self.source,
        }

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> ScheduleRecord:
        loaded = data.get("neis_loaded_on")
        return cls(
            date=dt.date.fromisoformat(data["date"]),
            event_name=data["event_name"],
            academic_year=int(data["academic_year"]),
            day_type=data["day_type"],
            event_content=data.get("event_content", ""),
            grade_flags={int(g): v for g, v in data.get("grade_flags", {}).items()},
            neis_loaded_on=dt.date.fromisoformat(loaded) if loaded else None,
            source=data.get("source", SCHEDULE_SOURCE),
        )


def _natural(text: str) -> tuple[int, int, str]:
    """Sort key that puts "2" before "10" and any non-numeric name after the numeric ones."""
    return (0, int(text), "") if text.isascii() and text.isdigit() else (1, 0, text)


@dataclass(frozen=True, slots=True)
class TimetableRecord:
    """One NEIS `hisTimetable` row, kept as NEIS gave it. Nothing is interpreted.

    `subject` is NEIS's `ITRT_CNTNT` **exactly**, including leading and trailing whitespace and every
    notation NEIS puts there: a `[보강]` or `* ` prefix, the name of a holiday (`추석`, `토요휴업일`), an
    event or a career activity. This layer does not know which of those is a lesson; deciding that is a
    reading of the data and belongs to a later, reviewed step.

    `class_name` is `CLASS_NM` as given (a string: `"1"`). The pair `(grade, class_name)` names a class;
    `department`, `track`, `course_time` and `classroom` are NEIS's `DDDEP_NM`, `ORD_SC_NM`,
    `DGHT_CRSE_SC_NM` and `CLRM_NM`, kept so that nothing NEIS gave is dropped (a missing field is `""`).

    Several records may share one slot `(date, grade, class_name, period)`. They are all kept, never
    merged and never chosen between. `neis_loaded_on` (`LOAD_DTM`) is metadata about when NEIS loaded the
    row, not part of what the row says: it is excluded from the snapshot's content hash and from `key`.
    """

    date: dt.date
    grade: int
    class_name: str
    period: int
    subject: str
    academic_year: int
    semester: int
    department: str = ""
    classroom: str = ""
    track: str = ""
    course_time: str = ""
    neis_loaded_on: dt.date | None = None
    source: str = TIMETABLE_SOURCE

    @property
    def slot(self) -> tuple[dt.date, int, str, int]:
        return (self.date, self.grade, self.class_name, self.period)

    @property
    def key(self) -> tuple[str, str]:
        """Unique per distinct content: (where it is, what it says). Two records that differ only in
        `neis_loaded_on` share a key, which is how a reload with a new load date is told from a change."""
        where = f"{self.date.isoformat()} {self.grade}-{self.class_name} {self.period}"
        what = json.dumps(
            [self.subject, self.classroom, self.department, self.track, self.course_time,
             self.academic_year, self.semester],
            ensure_ascii=False,
        )
        return (where, what)

    @property
    def sort_key(self) -> tuple[Any, ...]:
        return (
            self.date, self.grade, _natural(self.class_name), self.period, self.subject, self.classroom,
            self.department, self.track, self.course_time, self.academic_year, self.semester,
            self.neis_loaded_on or dt.date.min, self.source,
        )

    def to_dict(self) -> dict[str, Any]:
        return {
            "date": self.date.isoformat(),
            "grade": self.grade,
            "class_name": self.class_name,
            "period": self.period,
            "subject": self.subject,
            "department": self.department,
            "academic_year": self.academic_year,
            "semester": self.semester,
            "classroom": self.classroom,
            "track": self.track,
            "course_time": self.course_time,
            "neis_loaded_on": self.neis_loaded_on.isoformat() if self.neis_loaded_on else None,
            "source": self.source,
        }

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> TimetableRecord:
        loaded = data.get("neis_loaded_on")
        return cls(
            date=dt.date.fromisoformat(data["date"]),
            grade=int(data["grade"]),
            class_name=str(data["class_name"]),
            period=int(data["period"]),
            subject=str(data["subject"]),
            academic_year=int(data["academic_year"]),
            semester=int(data["semester"]),
            department=str(data.get("department", "")),
            classroom=str(data.get("classroom", "")),
            track=str(data.get("track", "")),
            course_time=str(data.get("course_time", "")),
            neis_loaded_on=dt.date.fromisoformat(loaded) if loaded else None,
            source=str(data.get("source", TIMETABLE_SOURCE)),
        )
