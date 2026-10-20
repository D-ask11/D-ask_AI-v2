"""MEAL data contract — `api-specification.md` §5.4.1, `docs/product/contracts/structured-meal-v1/`.

What this pins (and what it deliberately does not):

* The backend's real meal path (NEIS-shaped rows → snapshot → `MealLookup`) projects, through the
  reference projection and the real API mapper, to exactly the committed golden JSON.
* The goldens satisfy an independent, rules-only checker, and the checker is strict (mutations are
  refused), so a golden cannot pass by the checker being lax.
* The examples printed in the spec are the golden files, byte for byte.
* The bundle of golden files is pinned by hash; the frontend repository pins the same value, so a
  change on either side fails until both are updated.
* The reference projection fails closed on a value the contract cannot carry.

It does **not** wire routing or produce answers: the projection is test-support code
(`structured_meal_reference.py`) that R3's Application code must match.
"""

from __future__ import annotations

import copy
import datetime as dt
import json
import re
from pathlib import Path

import pytest

from dask.api.v1.mappers import to_chat_response
from dask.application.chat import ExecutedTurn
from dask.conversation.models import AssistantResult, Message, MessageRole, ResultType
from dask.structured_lookup.meal_lookup import DayStatus
from dask.structured_lookup.models import Dish, MealRecord, MealType, parse_dish_line
from tests_app.structured_meal_reference import (
    ContractViolation,
    assert_meal_contract,
    project_meal,
)
from tests_app.structured_meal_scenarios import (
    CONTRACT_DIR,
    FETCHED,
    SCENARIOS,
    bundle_sha256,
    build_lookup,
    format_golden,
)

ROOT = Path(__file__).resolve().parent.parent
SPEC = ROOT / "docs" / "product" / "api-specification.md"

# Pinned on both sides. The frontend repository (`src/mappers/structured.contract.test.tsx`) pins the
# same value; change an example, regenerate, and update both.
BUNDLE_SHA256 = "a0910168dd28703a1ce14ca3deb02939a014d1a049b04b74a74d250131730a4c"

GOLDEN_NAMES = sorted(SCENARIOS)


def load(name: str) -> dict:
    return json.loads((CONTRACT_DIR / f"{name}.json").read_text(encoding="utf-8"))


# ------------------------------------------------------------ the bundle itself


def test_the_bundle_contains_exactly_the_scenarios() -> None:
    assert sorted(p.stem for p in CONTRACT_DIR.glob("*.json")) == GOLDEN_NAMES
    assert {"OK", "NO_DATA", "NOT_YET_PUBLISHED", "OUT_OF_WINDOW"} == {load(n)["status"] for n in GOLDEN_NAMES}


def test_the_bundle_hash_is_pinned() -> None:
    assert bundle_sha256() == BUNDLE_SHA256, (
        "a golden file changed: update BUNDLE_SHA256 here AND in D-ask_Web-v2 "
        "src/mappers/structured.contract.test.tsx, and copy the files to src/test/contract/structured-meal-v1/"
    )


@pytest.mark.parametrize("name", GOLDEN_NAMES)
def test_golden_files_are_committed_in_the_canonical_format(name: str) -> None:
    text = (CONTRACT_DIR / f"{name}.json").read_text(encoding="utf-8")
    assert text == format_golden(json.loads(text)) + "\n"


# ------------------------------------- the real meal path produces exactly the goldens


@pytest.mark.parametrize("name", GOLDEN_NAMES)
def test_the_real_meal_path_projects_to_the_golden_file(name: str, tmp_path: Path) -> None:
    assert SCENARIOS[name](tmp_path) == load(name)


@pytest.mark.parametrize("name", GOLDEN_NAMES)
def test_every_golden_satisfies_the_contract_checker(name: str) -> None:
    assert_meal_contract(load(name))


# ------------------------------------------------ through the domain and the API mapper


@pytest.mark.parametrize("name", GOLDEN_NAMES)
def test_a_golden_survives_the_domain_value_and_the_chat_response_unchanged(name: str, tmp_path: Path) -> None:
    from dask.conversation.models import StructuredResult
    from dask.conversation.structured import StructuredSource

    golden = load(name)
    result = StructuredResult(
        schema_version=golden["schema_version"],
        kind=golden["kind"],
        status=golden["status"],
        source=StructuredSource(**golden["source"]),
        as_of=dt.datetime.fromisoformat(golden["as_of"].replace("Z", "+00:00")),
        freshness=golden["freshness"],
        query=golden["query"],
        data=golden["data"],
    )
    message = Message(
        "a1", MessageRole.ASSISTANT, "본문", FETCHED, reply_to="u1",
        result=AssistantResult(ResultType.STRUCTURED_ANSWER, (), result),
    )
    response = to_chat_response(ExecutedTurn("conv_x", message, None)).model_dump(mode="json")
    assert response["structured"] == golden
    assert response["citations"] == [] and response["result_type"] == "STRUCTURED_ANSWER"
    assert_meal_contract(response["structured"])


@pytest.mark.parametrize("name", GOLDEN_NAMES)
def test_a_golden_fits_the_domain_size_bound_with_room_to_spare(name: str) -> None:
    from dask.conversation.structured import PAYLOAD_MAX_BYTES

    golden = load(name)
    size = len(json.dumps([golden["query"], golden["data"]], ensure_ascii=False, separators=(",", ":")).encode())
    assert size < PAYLOAD_MAX_BYTES // 8


def test_the_contract_bounds_fit_the_domain_size_bound_for_a_pessimistic_month() -> None:
    """31 days × 3 meals × 8 dishes (the real maximum is 8; real names are at most 16 characters),
    every dish carrying all 19 allergen numbers (never the case in real data), still fits 128 KiB."""
    from dask.conversation.structured import PAYLOAD_MAX_BYTES

    dish = {"name": "가" * 16, "allergens": list(range(1, 20))}
    meals = [{"date": "2026-10-01", "meal_type": "중식", "dishes": [dish] * 8, "calories": "1000.0 Kcal"}] * 93
    assert len(json.dumps(meals, ensure_ascii=False, separators=(",", ":")).encode()) < PAYLOAD_MAX_BYTES


# ----------------------------------------------------------- the spec prints the goldens


def test_the_spec_examples_are_the_golden_files() -> None:
    text = SPEC.read_text(encoding="utf-8")
    found = {
        m.group(1): m.group(2)
        for m in re.finditer(r"<!-- contract-example: ([a-z0-9-]+) -->\n```json\n(.*?)\n```", text, re.S)
    }
    assert set(found) == {"meal-ok-day", "meal-ok-stale-lunch-only", "meal-no-data", "meal-not-yet-published", "meal-out-of-window"}
    for name, body in found.items():
        assert body == (CONTRACT_DIR / f"{name}.json").read_text(encoding="utf-8").rstrip("\n"), name


def test_the_spec_names_the_pinned_bundle_hash_and_every_example_file() -> None:
    text = SPEC.read_text(encoding="utf-8")
    assert BUNDLE_SHA256 in text
    for name in GOLDEN_NAMES:
        assert name in text, f"{name} is not mentioned in §5.4.1"


# ------------------------------------------------- the checker is strict (mutations)


def mutate(name: str, change) -> dict:
    golden = copy.deepcopy(load(name))
    change(golden)
    return golden


MUTATIONS = {
    "extra top-level key": lambda g: g.update(extra=1),
    "missing query key": lambda g: g["query"].pop("meal_type"),
    "extra query key": lambda g: g["query"].update(date="2026-10-19"),
    "wrong kind": lambda g: g.update(kind="SCHEDULE"),
    "wrong schema version": lambda g: g.update(schema_version=2),
    "boolean schema version": lambda g: g.update(schema_version=True),
    "non-UTC as_of": lambda g: g.update(as_of="2026-10-19T15:00:00+09:00"),
    "as_of date only": lambda g: g.update(as_of="2026-10-19"),
    "refused freshness": lambda g: g.update(freshness="STALE_REFUSED"),
    "unknown status": lambda g: g.update(status="UNAVAILABLE"),
    "source.kind": lambda g: g["source"].update(kind="NEIS"),
    "source_type leaks in": lambda g: g["source"].update(source_type="PDF"),
    "from after to": lambda g: g["query"].update(**{"from": "2026-10-20"}),
    "range over 31 days": lambda g: g["query"].update(to="2026-12-31"),
    "unknown meal type filter": lambda g: g["query"].update(meal_type="간식"),
}
MEAL_MUTATIONS = {
    "meals empty": lambda g: g["data"].update(meals=[]),
    "meal extra key": lambda g: g["data"]["meals"][0].update(dish_text_raw="x"),
    "nutrition leaks": lambda g: g["data"]["meals"][0].update(nutrition={"단백질(g)": "1"}),
    "origins leak": lambda g: g["data"]["meals"][0].update(origins={}),
    "neis_loaded_on leaks": lambda g: g["data"]["meals"][0].update(neis_loaded_on="2026-10-19"),
    "calories missing": lambda g: g["data"]["meals"][0].pop("calories"),
    "calories number": lambda g: g["data"]["meals"][0].update(calories=1167.9),
    "calories blank": lambda g: g["data"]["meals"][0].update(calories=" "),
    "date not calendar": lambda g: g["data"]["meals"][0].update(date="2026-02-30"),
    "date compact": lambda g: g["data"]["meals"][0].update(date="20261019"),
    "date outside range": lambda g: g["data"]["meals"][0].update(date="2026-10-20"),
    "meal type unknown": lambda g: g["data"]["meals"][0].update(meal_type="야식"),
    "dishes empty": lambda g: g["data"]["meals"][0].update(dishes=[]),
    "dish name blank": lambda g: g["data"]["meals"][0]["dishes"][0].update(name="  "),
    "dish name too long": lambda g: g["data"]["meals"][0]["dishes"][0].update(name="가" * 501),
    "dish extra key": lambda g: g["data"]["meals"][0]["dishes"][0].update(price=1),
    "allergens null": lambda g: g["data"]["meals"][0]["dishes"][0].update(allergens=None),
    "allergens missing": lambda g: g["data"]["meals"][0]["dishes"][0].pop("allergens"),
    "allergen zero": lambda g: g["data"]["meals"][0]["dishes"][0].update(allergens=[0]),
    "allergen 100": lambda g: g["data"]["meals"][0]["dishes"][0].update(allergens=[100]),
    "allergen string": lambda g: g["data"]["meals"][0]["dishes"][0].update(allergens=["5"]),
    "allergen float": lambda g: g["data"]["meals"][0]["dishes"][0].update(allergens=[5.0]),
    "allergen bool": lambda g: g["data"]["meals"][0]["dishes"][0].update(allergens=[True]),
    "meals out of order": lambda g: g["data"]["meals"].reverse(),
    "duplicate (date, meal)": lambda g: g["data"]["meals"].append(copy.deepcopy(g["data"]["meals"][-1])),
}


@pytest.mark.parametrize("label", sorted(MUTATIONS))
@pytest.mark.parametrize("name", ["meal-ok-day", "meal-no-data"])
def test_the_checker_refuses_a_broken_envelope(name: str, label: str) -> None:
    broken = mutate(name, MUTATIONS[label])
    # JSON text, not `==`: Python says `True == 1`, which would hide the boolean schema_version case.
    assert json.dumps(broken, sort_keys=True) != json.dumps(load(name), sort_keys=True), "the mutation is a no-op"
    with pytest.raises(ContractViolation):
        assert_meal_contract(broken)


@pytest.mark.parametrize("label", sorted(MEAL_MUTATIONS))
def test_the_checker_refuses_a_broken_meal(label: str) -> None:
    with pytest.raises(ContractViolation):
        assert_meal_contract(mutate("meal-ok-day", MEAL_MUTATIONS[label]))


def test_the_checker_refuses_a_filtered_query_holding_another_meal_type() -> None:
    with pytest.raises(ContractViolation, match="does not match the query"):
        assert_meal_contract(mutate("meal-ok-day", lambda g: g["query"].update(meal_type="조식")))


STATUS_MUTATIONS = {
    "NO_DATA without published_through": ("meal-no-data", lambda g: g["data"].pop("published_through")),
    "NO_DATA with null published_through": ("meal-no-data", lambda g: g["data"].update(published_through=None)),
    "NO_DATA carries meals": ("meal-no-data", lambda g: g["data"].update(meals=[])),
    "NOT_YET_PUBLISHED without published_through": ("meal-not-yet-published", lambda g: g["data"].clear()),
    "NOT_YET_PUBLISHED bad date": ("meal-not-yet-published", lambda g: g["data"].update(published_through="soon")),
    "OUT_OF_WINDOW without window": ("meal-out-of-window", lambda g: g["data"].clear()),
    "OUT_OF_WINDOW reversed window": (
        "meal-out-of-window", lambda g: g["data"]["window"].update(**{"from": "2027-03-01", "to": "2026-03-01"})),
    "OUT_OF_WINDOW extra key": ("meal-out-of-window", lambda g: g["data"].update(published_through="2026-10-26")),
    "missing_days on a single day": (
        "meal-no-data", lambda g: g["data"].update(missing_days=[{"date": "2026-10-25", "status": "NO_DATA"}])),
    "non-OK range without missing_days": ("meal-not-yet-published-week", lambda g: g["data"].pop("missing_days")),
    "missing_days with a day-level status typo": (
        "meal-not-yet-published-week", lambda g: g["data"]["missing_days"][0].update(status="STALE_REFUSED")),
    "missing_days not ascending": ("meal-not-yet-published-week", lambda g: g["data"]["missing_days"].reverse()),
    "missing_days outside range": (
        "meal-not-yet-published-week", lambda g: g["data"]["missing_days"][0].update(date="2026-11-30")),
    "a day listed twice": (
        "meal-ok-week-with-no-data-day", lambda g: g["data"]["missing_days"].append(g["data"]["missing_days"][0])),
    "missing day that has meals": (
        "meal-ok-week-with-no-data-day", lambda g: g["data"]["missing_days"].append({"date": "2026-10-19", "status": "NO_DATA"})),
    "a range day neither in meals nor missing": (
        "meal-ok-week-with-no-data-day", lambda g: g["data"].pop("missing_days")),
    "empty missing_days": ("meal-ok-week-with-no-data-day", lambda g: g["data"].update(missing_days=[])),
}


@pytest.mark.parametrize("label", sorted(STATUS_MUTATIONS))
def test_the_checker_refuses_a_broken_status_payload(label: str) -> None:
    name, change = STATUS_MUTATIONS[label]
    with pytest.raises(ContractViolation):
        assert_meal_contract(mutate(name, change))


# ----------------------------------------------- the projection fails closed (R3's duty)


def _day_with(tmp_path: Path, record: MealRecord):
    """A `DayLookup` whose meals are replaced — to feed the projection a value the contract forbids."""
    lookup, _ = build_lookup(tmp_path)
    base = lookup.for_date(dt.date(2026, 10, 19))
    return type(base)(date=base.date, status=base.status, meals=(record,), cache=base.cache)


def _record(**over) -> MealRecord:
    fields = dict(
        date=dt.date(2026, 10, 19), meal_type=MealType.LUNCH, dishes=(Dish("밥", (5,)),),
        dish_text_raw="밥 (5)", calories="900.0 Kcal",
    )
    fields.update(over)
    return MealRecord(**fields)


def _project(tmp_path: Path, record: MealRecord):
    return project_meal([_day_with(tmp_path, record)], meal_type=None, organization="학교", window=None)


def test_a_valid_record_projects(tmp_path: Path) -> None:
    assert _project(tmp_path, _record()).data["meals"][0]["dishes"][0]["allergens"] == (5,)


@pytest.mark.parametrize(
    "record",
    [
        _record(dishes=(Dish("밥", (0,)),)),              # NEIS "(0)" parses to 0: not a valid allergen number
        _record(dishes=(Dish("밥", (100,)),)),
        _record(dishes=(Dish("가" * 501, ()),)),
        _record(dishes=(Dish("밥", ()),) * 101),
        _record(dishes=()),
        _record(calories="가" * 501),
        _record(calories=" "),
    ],
    ids=["allergen 0", "allergen 100", "name too long", "too many dishes", "no dishes", "calories too long", "calories blank"],
)
def test_the_projection_refuses_what_the_contract_cannot_carry(tmp_path: Path, record: MealRecord) -> None:
    with pytest.raises(ContractViolation):
        _project(tmp_path, record)


def test_the_backend_parser_can_produce_an_allergen_the_contract_refuses() -> None:
    """The one real gap between the backend model and the contract: `parse_dish_line` accepts any
    digits, so NEIS text like `(0)` becomes allergen 0. The projection must refuse it (above) rather
    than send a payload the frontend would drop whole. Real data (501 meals) holds only 1..19."""
    assert parse_dish_line("밥 (0)").allergens == (0,)
    assert parse_dish_line("밥 (100)").allergens == (100,)


def test_a_range_over_the_limit_is_refused(tmp_path: Path) -> None:
    lookup, _ = build_lookup(tmp_path)
    days = [lookup.for_date(dt.date(2026, 10, 1) + dt.timedelta(days=n)) for n in range(32)]
    with pytest.raises(ContractViolation, match="at most 31"):
        project_meal(days, meal_type=None, organization=None, window=None)


def test_non_contiguous_days_are_refused(tmp_path: Path) -> None:
    lookup, _ = build_lookup(tmp_path)
    days = [lookup.for_date(dt.date(2026, 10, 19)), lookup.for_date(dt.date(2026, 10, 21))]
    with pytest.raises(ContractViolation, match="contiguous"):
        project_meal(days, meal_type=None, organization=None, window=None)


@pytest.mark.parametrize("clock_after", [dt.timedelta(days=8)])
def test_a_refused_cache_is_a_system_failure_not_a_structured_answer(tmp_path: Path, clock_after: dt.timedelta) -> None:
    lookup, _ = build_lookup(tmp_path, clock_after=clock_after)
    day = lookup.for_date(dt.date(2026, 10, 19))
    assert day.status is DayStatus.STALE_REFUSED
    with pytest.raises(ContractViolation, match="System Failure"):
        project_meal([day], meal_type=None, organization=None, window=None)


def test_a_missing_cache_is_a_system_failure_not_a_structured_answer(tmp_path: Path) -> None:
    from dask.structured_lookup import MEALS, JsonSnapshotStore, MealLookup

    day = MealLookup(JsonSnapshotStore(tmp_path, MEALS), clock=lambda: FETCHED).for_date(dt.date(2026, 10, 19))
    assert day.status is DayStatus.CACHE_UNAVAILABLE
    with pytest.raises(ContractViolation, match="System Failure"):
        project_meal([day], meal_type=None, organization=None, window=None)


# -------------------------------------------------------------- what is not exposed


def test_raw_and_internal_meal_fields_are_never_in_the_contract(tmp_path: Path) -> None:
    text = json.dumps([load(n) for n in GOLDEN_NAMES], ensure_ascii=False)
    for forbidden in ("dish_text_raw", "nutrition", "origins", "neis_loaded_on", "LOAD_DTM", "<br/>", "mealServiceDietInfo", "탄수화물"):
        assert forbidden not in text, forbidden


def test_a_no_data_day_and_a_not_yet_published_day_are_never_confused(tmp_path: Path) -> None:
    sunday = SCENARIOS["meal-no-data"](tmp_path)
    future = SCENARIOS["meal-not-yet-published"](tmp_path)
    assert (sunday["status"], future["status"]) == ("NO_DATA", "NOT_YET_PUBLISHED")
    assert sunday["data"]["published_through"] == future["data"]["published_through"] == "2026-10-26"


def test_a_week_with_a_gap_never_invents_the_missing_meal(tmp_path: Path) -> None:
    week = SCENARIOS["meal-ok-week-with-no-data-day"](tmp_path)
    dates = {m["date"] for m in week["data"]["meals"]}
    assert "2026-10-25" not in dates
    assert week["data"]["missing_days"] == [{"date": "2026-10-25", "status": "NO_DATA"}]
    saturday = [m["meal_type"] for m in week["data"]["meals"] if m["date"] == "2026-10-24"]
    assert saturday == ["조식", "중식"]  # no dinner entry: NEIS did not serve one


def test_as_of_is_the_last_successful_collection_in_utc(tmp_path: Path) -> None:
    golden = SCENARIOS["meal-ok-day"](tmp_path)
    assert FETCHED.utcoffset() == dt.timedelta(hours=9)  # collected at 15:00 KST …
    assert golden["as_of"] == "2026-10-19T06:00:00Z"    # … published as the same instant in UTC
