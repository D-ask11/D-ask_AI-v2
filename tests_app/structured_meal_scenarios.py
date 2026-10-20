"""The MEAL contract scenarios, built from the backend's real meal path.

NEIS-shaped rows → `parse_meal_rows` → `refresh` (JSON snapshot) → `MealLookup` → `project_meal`.
Every golden file under `docs/product/contracts/structured-meal-v1/` is the output of one
scenario here; `tests_app/test_structured_meal_contract.py` fails if a file and its scenario
disagree. The dishes are real NEIS menu lines (public data) — the dates and the missing days are
chosen to exercise every status.
"""

from __future__ import annotations

import datetime as dt
from collections.abc import Callable
from pathlib import Path
from typing import Any

from dask.api.v1.mappers import to_structured_response
from dask.structured_lookup import MEALS, JsonSnapshotStore, MealLookup, NeisClient, refresh
from dask.structured_lookup.meal_lookup import DayLookup, FreshnessPolicy
from dask.structured_lookup.models import MealType
from tests_app.neis_support import SEOUL, FakeTransport, config, meal_row, ok
from tests_app.structured_meal_reference import project_meal

WINDOW = (dt.date(2026, 3, 1), dt.date(2027, 2, 28))
FETCHED = dt.datetime(2026, 10, 19, 15, 0, tzinfo=SEOUL)  # 06:00 UTC — the contract publishes UTC
ORGANIZATION = "대덕소프트웨어마이스터고등학교"
CONTRACT_DIR = Path(__file__).resolve().parent.parent / "docs" / "product" / "contracts" / "structured-meal-v1"

MON_BREAKFAST = (
    "갈릭버터볶음밥 (1.2.5.6.10.13.15.16.18)<br/>김치부대볶음 (1.2.5.6.9.10.13.15.16)<br/>"
    "돌김자반 (5)<br/>아몬드후레이크/첵스초코 (2.5.6)<br/>미니사과 "
)
MON_LUNCH = (
    "흑미밥 <br/>돼지고기짜글이 (5.6.10.13)<br/>캐릭터찐빵 (1.2.5.6)<br/>숙주맛살볶음 (1.5.6.8)<br/>"
    "연탄불고기/파채 (5.6.10.13)<br/>깍두기 (9)"
)
MON_DINNER = (
    "잡곡밥 (5)<br/>나가사끼짬뽕탕 (5.6.9.13.17.18)<br/>오징어두부두루치기 (5.6.13.17)<br/>"
    "쫄깃한돈피자튀김 (1.2.5.6.10.12.13.15.16)<br/>열무김치 (9)"
)
TUE_LUNCH = "백미밥 <br/>제주향해물탕 (5.6.9.13.18)<br/>고추장멸치볶음 (5.6.13)<br/>바질치즈돈까스/소스 (1.2.5.6.10.12.13.15.16)<br/>배추김치 (9)"
# A parenthesis that is not an allergen group stays in the name; a dish may have none.
WED_LUNCH = "땡초주먹밥(셀프) (1.5.6.13.16)<br/>양지쌀국수 (15.16)<br/>배추겉절이 (9)<br/>미니사과 "

ROWS = [
    meal_row("20261019", "1", MON_BREAKFAST, cal="1167.9 Kcal"),
    meal_row("20261019", "2", MON_LUNCH, cal="999.8 Kcal"),
    meal_row("20261019", "3", MON_DINNER, cal="876.2 Kcal"),
    meal_row("20261020", "2", TUE_LUNCH, cal="1007.4 Kcal"),
    meal_row("20261021", "2", WED_LUNCH, cal=""),  # NEIS gave no calories → null
    meal_row("20261022", "2", "백미밥 <br/>차돌순두부찌개 (5.6.18)", cal="880.1 Kcal"),
    meal_row("20261023", "2", "백미밥 <br/>알리오올리오 (1.5.6)", cal="912.0 Kcal"),
    meal_row("20261024", "1", "영양닭죽 (5.6.15)<br/>달걀장조림 (1.5.6)", cal="700.3 Kcal"),  # Saturday
    meal_row("20261024", "2", "유부초밥 (1.5.6)<br/>미트소스스파게티 (1.2.5.6.10.13)", cal="850.5 Kcal"),
    meal_row("20261026", "2", "기장밥 <br/>꼬들비빔면 (1.5.6.13)", cal="905.0 Kcal"),  # published through Mon 26th
]


def build_lookup(tmp: Path, *, clock_after: dt.timedelta = dt.timedelta(hours=2)) -> tuple[MealLookup, JsonSnapshotStore]:
    store = JsonSnapshotStore(tmp, MEALS)
    client = NeisClient(config(), transport=FakeTransport(ok("mealServiceDietInfo", ROWS)), sleep=lambda _s: None)
    refresh(client, store, MEALS, window=WINDOW, now=FETCHED)
    lookup = MealLookup(store, policy=FreshnessPolicy(), clock=lambda: FETCHED + clock_after)
    return lookup, store


def _days(lookup: MealLookup, first: dt.date, last: dt.date, meal_type: MealType | None) -> list[DayLookup]:
    return [lookup.for_date(first + dt.timedelta(days=n), meal_type) for n in range((last - first).days + 1)]


def structured_json(
    tmp: Path, first: dt.date, last: dt.date, *, meal_type: MealType | None = None,
    clock_after: dt.timedelta = dt.timedelta(hours=2),
) -> dict[str, Any]:
    lookup, store = build_lookup(tmp, clock_after=clock_after)
    snapshot = store.load()
    result = project_meal(
        _days(lookup, first, last, meal_type),
        meal_type=meal_type,
        organization=ORGANIZATION,
        window=(snapshot.window_from, snapshot.window_to),
    )
    # Through the real API mapper and serializer: what a client receives.
    return to_structured_response(result).model_dump(mode="json")


D = dt.date
SCENARIOS: dict[str, Callable[[Path], dict[str, Any]]] = {
    "meal-ok-day": lambda p: structured_json(p, D(2026, 10, 19), D(2026, 10, 19)),
    "meal-ok-week-with-no-data-day": lambda p: structured_json(p, D(2026, 10, 19), D(2026, 10, 25)),
    "meal-ok-week-partially-published": lambda p: structured_json(p, D(2026, 10, 26), D(2026, 11, 1)),
    "meal-ok-stale-lunch-only": lambda p: structured_json(
        p, D(2026, 10, 21), D(2026, 10, 21), meal_type=MealType.LUNCH, clock_after=dt.timedelta(days=3)
    ),
    "meal-no-data": lambda p: structured_json(p, D(2026, 10, 25), D(2026, 10, 25)),
    "meal-not-yet-published": lambda p: structured_json(p, D(2026, 11, 9), D(2026, 11, 9)),
    "meal-not-yet-published-week": lambda p: structured_json(p, D(2026, 11, 9), D(2026, 11, 15)),
    "meal-out-of-window": lambda p: structured_json(p, D(2027, 3, 3), D(2027, 3, 3)),
}


def format_golden(value: Any, indent: int = 0) -> str:
    """JSON as committed: 2-space objects/arrays of objects, arrays of scalars on one line."""
    import json

    pad = "  " * indent
    if isinstance(value, dict):
        if not value:
            return "{}"
        inner = ",\n".join(f'{pad}  {json.dumps(k, ensure_ascii=False)}: {format_golden(v, indent + 1)}' for k, v in value.items())
        return "{\n" + inner + "\n" + pad + "}"
    if isinstance(value, list):
        if all(not isinstance(v, (dict, list)) for v in value):
            return json.dumps(value, ensure_ascii=False)
        inner = ",\n".join(f"{pad}  {format_golden(v, indent + 1)}" for v in value)
        return "[\n" + inner + "\n" + pad + "]"
    return json.dumps(value, ensure_ascii=False)


def bundle_sha256(directory: Path = CONTRACT_DIR) -> str:
    """SHA-256 over `name\\0bytes\\0` of every golden file in name order — pinned on both sides."""
    import hashlib

    digest = hashlib.sha256()
    for path in sorted(directory.glob("*.json")):
        digest.update(path.name.encode() + b"\0" + path.read_bytes() + b"\0")
    return digest.hexdigest()
