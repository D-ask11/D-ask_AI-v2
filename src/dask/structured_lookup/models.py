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
import re
from collections.abc import Mapping
from dataclasses import dataclass, field
from enum import StrEnum
from typing import Any

__all__ = [
    "MEAL_SOURCE",
    "SCHEDULE_SOURCE",
    "Dish",
    "MealRecord",
    "MealType",
    "ScheduleRecord",
    "parse_dish_line",
]

MEAL_SOURCE = "NEIS 교육정보 개방 포털 mealServiceDietInfo"
SCHEDULE_SOURCE = "NEIS 교육정보 개방 포털 SchoolSchedule"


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
