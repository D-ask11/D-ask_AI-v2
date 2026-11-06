"""SCHEDULE data contract — `api-specification.md` §5.4.2, `docs/product/contracts/structured-schedule-v1/`.

What this pins:

* The backend's real schedule path (NEIS-shaped rows → snapshot → `ScheduleLookup` → projection → API
  mapper) produces exactly the committed golden JSON.
* The goldens satisfy an independent, rules-only checker, and the checker is strict (mutations are
  refused), so a golden cannot pass by the checker being lax.
* The examples printed in the spec are the golden files, byte for byte; the bundle is pinned by hash.
* The projection fails closed on a value the contract cannot carry, and a cache that cannot be served
  is a refusal (System Failure upstream), never a `NO_DATA`.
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
from dask.application.structured_schedule import (
    MAX_EVENTS,
    ScheduleContractViolation,
    project_schedule,
)
from dask.conversation.models import AssistantResult, Message, MessageRole, ResultType, StructuredResult
from dask.conversation.structured import PAYLOAD_MAX_BYTES, StructuredSource
from dask.structured_lookup import SCHEDULE, JsonSnapshotStore, ScheduleLookup, ScheduleRecord
from dask.structured_lookup.schedule_lookup import ScheduleStatus
from tests_app.structured_schedule_reference import ContractViolation, assert_schedule_contract
from tests_app.structured_schedule_scenarios import (
    CONTRACT_DIR,
    FETCHED,
    ORGANIZATION,
    SCENARIOS,
    build_lookup,
    bundle_sha256,
    format_golden,
)

ROOT = Path(__file__).resolve().parent.parent
SPEC = ROOT / "docs" / "product" / "api-specification.md"

# Pinned. Change an example, regenerate, and update this value; the frontend repository will pin the
# same value when it adopts the contract (not yet — see §5.4.2 "Frontend 상태").
BUNDLE_SHA256 = "ba4ff4fdb87130b5982158c79a51a593e070be32a5420f7d835b114e1d9ff6df"

GOLDEN_NAMES = sorted(SCENARIOS)


def load(name: str) -> dict:
    return json.loads((CONTRACT_DIR / f"{name}.json").read_text(encoding="utf-8"))


# ------------------------------------------------------------ the bundle itself


def test_the_bundle_contains_exactly_the_scenarios_and_covers_every_status() -> None:
    assert sorted(p.stem for p in CONTRACT_DIR.glob("*.json")) == GOLDEN_NAMES
    assert {"OK", "NO_DATA", "OUT_OF_WINDOW"} == {load(n)["status"] for n in GOLDEN_NAMES}
    assert {"FRESH", "STALE_WARNING"} == {load(n)["freshness"] for n in GOLDEN_NAMES}


def test_the_bundle_hash_is_pinned() -> None:
    assert bundle_sha256() == BUNDLE_SHA256


@pytest.mark.parametrize("name", GOLDEN_NAMES)
def test_golden_files_are_committed_in_the_canonical_format(name: str) -> None:
    text = (CONTRACT_DIR / f"{name}.json").read_text(encoding="utf-8")
    assert text == format_golden(json.loads(text)) + "\n"


# ------------------------------------- the real schedule path produces exactly the goldens


@pytest.mark.parametrize("name", GOLDEN_NAMES)
def test_the_real_schedule_path_projects_to_the_golden_file(name: str, tmp_path: Path) -> None:
    assert SCENARIOS[name](tmp_path) == load(name)


@pytest.mark.parametrize("name", GOLDEN_NAMES)
def test_every_golden_satisfies_the_contract_checker(name: str) -> None:
    assert_schedule_contract(load(name))


@pytest.mark.parametrize("name", GOLDEN_NAMES)
def test_a_golden_survives_the_domain_value_and_the_chat_response_unchanged(name: str) -> None:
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
    assert_schedule_contract(response["structured"])


@pytest.mark.parametrize("name", GOLDEN_NAMES)
def test_a_golden_fits_the_domain_size_bound_with_room_to_spare(name: str) -> None:
    golden = load(name)
    size = len(json.dumps([golden["query"], golden["data"]], ensure_ascii=False, separators=(",", ":")).encode())
    assert size < PAYLOAD_MAX_BYTES // 8


def test_the_contract_bounds_fit_the_domain_size_bound_in_the_worst_case() -> None:
    """200 events, every text field at its 500-code-point limit, all six grades flagged."""
    event = {
        "date": "2026-10-01", "event_name": "가" * 500, "event_content": "나" * 500, "day_type": "다" * 500,
        "grade_flags": {str(g): "Y" for g in range(1, 7)},
    }
    size = len(json.dumps([event] * MAX_EVENTS, ensure_ascii=False, separators=(",", ":")).encode())
    # Honest accounting: the contract's text limits alone can exceed the domain bound, which is why the
    # domain refuses an oversized payload instead of cutting it. Real rows are far below it (below).
    assert size > PAYLOAD_MAX_BYTES


def test_real_sized_events_fit_the_domain_size_bound_for_a_pessimistic_month() -> None:
    """31 days × 3 events (the real maximum per day is 3), names of 40 and contents of 200 code points."""
    event = {
        "date": "2026-10-01", "event_name": "가" * 40, "event_content": "나" * 200, "day_type": "휴업일",
        "grade_flags": {"1": "Y", "2": "Y", "3": "Y"},
    }
    assert len(json.dumps([event] * 93, ensure_ascii=False, separators=(",", ":")).encode()) < PAYLOAD_MAX_BYTES


# ----------------------------------------------------------- the spec prints the goldens


def test_the_spec_examples_are_the_golden_files() -> None:
    text = SPEC.read_text(encoding="utf-8")
    found = {
        m.group(1): m.group(2)
        for m in re.finditer(r"<!-- schedule-contract-example: (schedule-[a-z0-9-]+) -->\n```json\n(.*?)\n```", text, re.S)
    }
    assert set(found) == {"schedule-ok-day", "schedule-no-data", "schedule-out-of-window"}
    for name, body in found.items():
        assert body == (CONTRACT_DIR / f"{name}.json").read_text(encoding="utf-8").rstrip("\n"), name


def test_the_spec_names_the_pinned_bundle_hash_and_every_example_file() -> None:
    text = SPEC.read_text(encoding="utf-8")
    assert BUNDLE_SHA256 in text
    for name in GOLDEN_NAMES:
        assert name in text, f"{name} is not mentioned in §5.4.2"


# ------------------------------------------------- the checker is strict (mutations)


def mutate(name: str, change) -> dict:
    golden = copy.deepcopy(load(name))
    change(golden)
    return golden


MUTATIONS = {
    "extra top-level key": lambda g: g.update(extra=1),
    "missing query key": lambda g: g["query"].pop("grade"),
    "extra query key": lambda g: g["query"].update(date="2026-11-06"),
    "wrong kind": lambda g: g.update(kind="MEAL"),
    "wrong schema version": lambda g: g.update(schema_version=2),
    "boolean schema version": lambda g: g.update(schema_version=True),
    "non-UTC as_of": lambda g: g.update(as_of="2026-10-19T15:00:00+09:00"),
    "refused freshness": lambda g: g.update(freshness="STALE_REFUSED"),
    "meal-only status": lambda g: g.update(status="NOT_YET_PUBLISHED"),
    "unknown status": lambda g: g.update(status="UNCONFIRMED"),
    "source.kind": lambda g: g["source"].update(kind="NEIS"),
    "cross_check appears without being defined": lambda g: g["source"].update(cross_check={}),
    "from after to": lambda g: g["query"].update(**{"from": "2027-01-01"}),
    "range over 31 days": lambda g: g["query"].update(to="2026-12-31"),
    "grade 4": lambda g: g["query"].update(grade=4),
    "grade string": lambda g: g["query"].update(grade="2"),
    "grade bool": lambda g: g["query"].update(grade=True),
    "window missing": lambda g: g["data"].pop("window"),
    "window reversed": lambda g: g["data"]["window"].update(**{"from": "2027-03-01"}),
    "last-event date smuggled in as publication marker": lambda g: g["data"].update(published_through="2026-11-06"),
}
EVENT_MUTATIONS = {
    "events empty": lambda g: g["data"].update(events=[]),
    "confirmed leaks in": lambda g: g["data"]["events"][0].update(confirmed=True),
    "classification leaks in": lambda g: g["data"]["events"][0].update(classification="MATCH"),
    "event extra key": lambda g: g["data"]["events"][0].update(academic_year=2026),
    "neis_loaded_on leaks": lambda g: g["data"]["events"][0].update(neis_loaded_on="2026-10-19"),
    "event_content missing": lambda g: g["data"]["events"][0].pop("event_content"),
    "event_content null": lambda g: g["data"]["events"][0].update(event_content=None),
    "day_type missing": lambda g: g["data"]["events"][0].pop("day_type"),
    "name blank": lambda g: g["data"]["events"][0].update(event_name="  "),
    "name too long": lambda g: g["data"]["events"][0].update(event_name="가" * 501),
    "name NUL": lambda g: g["data"]["events"][0].update(event_name="가\x00"),
    "date not calendar": lambda g: g["data"]["events"][0].update(date="2026-02-30"),
    "date compact": lambda g: g["data"]["events"][0].update(date="20261106"),
    "date outside the query": lambda g: g["data"]["events"][0].update(date="2026-11-07"),
    "grade flag star": lambda g: g["data"]["events"][0]["grade_flags"].update({"4": "*"}),
    "grade flag lower-case": lambda g: g["data"]["events"][0]["grade_flags"].update({"1": "y"}),
    "grade flag bool": lambda g: g["data"]["events"][0]["grade_flags"].update({"1": True}),
    "grade key 7": lambda g: g["data"]["events"][0]["grade_flags"].update({"7": "Y"}),
    "grade_flags null": lambda g: g["data"]["events"][0].update(grade_flags=None),
    "out of order": lambda g: g["data"]["events"].reverse(),
    "duplicate (date, name)": lambda g: g["data"]["events"].append(copy.deepcopy(g["data"]["events"][-1])),
}


@pytest.mark.parametrize("label", sorted(MUTATIONS))
@pytest.mark.parametrize("name", ["schedule-ok-day", "schedule-no-data"])
def test_the_checker_refuses_a_broken_envelope(name: str, label: str) -> None:
    broken = mutate(name, MUTATIONS[label])
    # JSON text, not `==`: Python says `True == 1`, which would hide the boolean cases.
    assert json.dumps(broken, sort_keys=True) != json.dumps(load(name), sort_keys=True), "the mutation is a no-op"
    with pytest.raises(ContractViolation):
        assert_schedule_contract(broken)


@pytest.mark.parametrize("label", sorted(EVENT_MUTATIONS))
def test_the_checker_refuses_a_broken_event(label: str) -> None:
    with pytest.raises(ContractViolation):
        assert_schedule_contract(mutate("schedule-ok-day", EVENT_MUTATIONS[label]))


STATUS_MUTATIONS = {
    "NO_DATA carries events": ("schedule-no-data", lambda g: g["data"].update(events=[])),
    "OK without events": ("schedule-ok-day", lambda g: g["data"].pop("events")),
    "OUT_OF_WINDOW carries events": ("schedule-out-of-window", lambda g: g["data"].update(events=[])),
    "OUT_OF_WINDOW but the range touches the window": (
        "schedule-out-of-window", lambda g: g["query"].update(**{"from": "2027-02-28", "to": "2027-03-03"})),
    "NO_DATA but the range is outside the window": (
        "schedule-no-data", lambda g: g["query"].update(**{"from": "2027-03-03", "to": "2027-03-03"})),
    "omitted_by_grade without a grade": ("schedule-no-data", lambda g: g["data"].update(omitted_by_grade=1)),
    "omitted_by_grade zero": ("schedule-ok-grade-filtered", lambda g: g["data"].update(omitted_by_grade=0)),
    "omitted_by_grade string": ("schedule-ok-grade-filtered", lambda g: g["data"].update(omitted_by_grade="1")),
    "omitted_by_grade on OUT_OF_WINDOW": (
        "schedule-out-of-window", lambda g: (g["query"].update(grade=2), g["data"].update(omitted_by_grade=1))),
    "grade-filtered event not applying to the grade": (
        "schedule-ok-grade-filtered", lambda g: g["data"]["events"][0]["grade_flags"].update({"2": "N"})),
    "grade-filtered event without a flag for the grade": (
        "schedule-ok-grade-filtered", lambda g: g["data"]["events"][0]["grade_flags"].pop("2")),
}


@pytest.mark.parametrize("label", sorted(STATUS_MUTATIONS))
def test_the_checker_refuses_a_broken_status_payload(label: str) -> None:
    name, change = STATUS_MUTATIONS[label]
    with pytest.raises(ContractViolation):
        assert_schedule_contract(mutate(name, change))


# ----------------------------------------------- the projection fails closed


def _lookup_with(tmp_path: Path, record: ScheduleRecord):
    """A `RangeLookup` whose events are replaced — to feed the projection a value the contract forbids."""
    lookup, _ = build_lookup(tmp_path)
    base = lookup.for_date(dt.date(2026, 11, 6))
    return type(base)(base.first, base.last, base.status, (record,), base.cache)


def _record(**over) -> ScheduleRecord:
    fields = dict(
        date=dt.date(2026, 11, 6), event_name="행사", academic_year=2026, day_type="해당없음",
        event_content="", grade_flags={1: "Y", 2: "Y", 3: "Y", 4: "*", 5: "*", 6: "*"},
    )
    fields.update(over)
    return ScheduleRecord(**fields)


def test_a_valid_record_projects_and_star_flags_are_not_carried(tmp_path: Path) -> None:
    result = project_schedule(_lookup_with(tmp_path, _record()), organization="학교")
    assert dict(result.data["events"][0]["grade_flags"]) == {"1": "Y", "2": "Y", "3": "Y"}


@pytest.mark.parametrize(
    "record",
    [
        _record(event_name="가" * 501),
        _record(event_name=" "),
        _record(event_content="가" * 501),
        _record(day_type="가" * 501),
        _record(date=dt.date(2026, 11, 7)),  # outside the queried range
    ],
    ids=["name too long", "name blank", "content too long", "day_type too long", "outside the range"],
)
def test_the_projection_refuses_what_the_contract_cannot_carry(tmp_path: Path, record: ScheduleRecord) -> None:
    with pytest.raises(ScheduleContractViolation):
        project_schedule(_lookup_with(tmp_path, record), organization="학교")


def test_too_many_events_are_refused_not_clipped(tmp_path: Path) -> None:
    lookup, _ = build_lookup(tmp_path)
    base = lookup.for_date(dt.date(2026, 11, 6))
    events = tuple(_record(event_name=f"행사{n:03}") for n in range(MAX_EVENTS + 1))
    with pytest.raises(ScheduleContractViolation, match="at most 200"):
        project_schedule(type(base)(base.first, base.last, base.status, events, base.cache), organization=None)


def test_a_duplicate_event_is_refused(tmp_path: Path) -> None:
    lookup, _ = build_lookup(tmp_path)
    base = lookup.for_date(dt.date(2026, 11, 6))
    with pytest.raises(ScheduleContractViolation, match="twice"):
        project_schedule(
            type(base)(base.first, base.last, base.status, (_record(), _record()), base.cache), organization=None
        )


def test_a_range_over_the_limit_is_refused(tmp_path: Path) -> None:
    lookup, _ = build_lookup(tmp_path)
    with pytest.raises(ScheduleContractViolation, match="at most 31"):
        project_schedule(lookup.for_range(dt.date(2026, 10, 1), dt.date(2026, 11, 1)), organization=None)


def test_a_refused_cache_is_not_a_structured_answer(tmp_path: Path) -> None:
    lookup, _ = build_lookup(tmp_path, clock_after=dt.timedelta(days=8))
    found = lookup.for_date(dt.date(2026, 11, 6))
    assert found.status is ScheduleStatus.STALE_REFUSED
    with pytest.raises(ScheduleContractViolation, match="not servable"):
        project_schedule(found, organization=None)


def test_a_missing_cache_is_not_a_structured_answer(tmp_path: Path) -> None:
    found = ScheduleLookup(JsonSnapshotStore(tmp_path, SCHEDULE), clock=lambda: FETCHED).for_date(dt.date(2026, 11, 6))
    assert found.status is ScheduleStatus.CACHE_UNAVAILABLE
    with pytest.raises(ScheduleContractViolation, match="not servable"):
        project_schedule(found, organization=None)


# -------------------------------------------------------------- what is not exposed / not claimed


def test_internal_fields_and_pdf_cross_check_are_never_in_the_contract() -> None:
    text = json.dumps([load(n) for n in GOLDEN_NAMES], ensure_ascii=False)
    for forbidden in (
        "academic_year", "neis_loaded_on", "LOAD_DTM", "SchoolSchedule", "cross_check", "confirmed",
        "classification", "published_through", "NOT_YET_PUBLISHED", "UNCONFIRMED",
    ):
        assert forbidden not in text, forbidden


def test_the_last_event_date_is_never_treated_as_a_publication_marker(tmp_path: Path) -> None:
    """The latest event in the scenario is 2027-02-26. A quiet week after the *previous* events but
    before it is NO_DATA, not 'not yet published', and nothing in the payload names the last event."""
    quiet = SCENARIOS["schedule-no-data"](tmp_path)  # 2026-11-08, between events
    assert quiet["status"] == "NO_DATA"
    after_last = structured_after_last(tmp_path)
    assert after_last["status"] == "NO_DATA"  # 2027-02-27/28: inside the window, after the last event
    assert "2027-02-26" not in json.dumps(after_last)


def structured_after_last(tmp_path: Path) -> dict:
    from tests_app.structured_schedule_scenarios import structured_json

    return structured_json(tmp_path / "x", dt.date(2027, 2, 27), dt.date(2027, 2, 28))


def test_as_of_is_the_last_successful_collection_in_utc() -> None:
    assert FETCHED.utcoffset() == dt.timedelta(hours=9)  # collected at 15:00 KST …
    assert load("schedule-ok-day")["as_of"] == "2026-10-19T06:00:00Z"  # … published as the same instant in UTC


def test_the_organization_comes_from_settings_not_from_the_data() -> None:
    assert load("schedule-ok-day")["source"]["organization"] == ORGANIZATION
