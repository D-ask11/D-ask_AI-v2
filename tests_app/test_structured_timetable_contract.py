"""TIMETABLE data contract — `api-specification.md` §5.4.4, `docs/product/contracts/structured-timetable-v1/`.

What this pins:

* The backend's real timetable path (NEIS-shaped rows → snapshot → `TimetableLookup` → projection → API
  mapper) produces exactly the committed golden JSON.
* The goldens satisfy an independent, rules-only checker, and the checker is strict (mutations are refused), so
  a golden cannot pass by the checker being lax.
* The examples printed in the spec are the golden files, byte for byte; the bundle is pinned by hash.
* The projection fails closed on a value the contract cannot carry, and a snapshot that cannot be served is a
  refusal (System Failure upstream), never a `NO_DATA`.
* NEIS's text is carried verbatim — a day-off name, a `[보강]` or `* ` prefix, surrounding whitespace — and no
  `HOLIDAY` status exists.
"""

from __future__ import annotations

import copy
import dataclasses
import datetime as dt
import json
import re
from pathlib import Path

import pytest

from dask.api.v1.mappers import to_chat_response
from dask.application.chat import ExecutedTurn
from dask.application.structured_timetable_lookup import (
    MAX_ENTRIES,
    TimetableContractViolation,
    project_timetable,
)
from dask.conversation.models import (
    AssistantResult,
    Message,
    MessageRole,
    ResultType,
    StructuredResult,
)
from dask.conversation.structured import PAYLOAD_MAX_BYTES, StructuredSource, thaw
from dask.structured_lookup import (
    TIMETABLE,
    JsonSnapshotStore,
    TimetableLookup,
    TimetableRecord,
)
from tests_app.structured_timetable_reference import (
    ContractViolation,
    assert_timetable_contract,
)
from tests_app.structured_timetable_scenarios import (
    CONTRACT_DIR,
    ORGANIZATION,
    SCENARIOS,
    bundle_sha256,
    format_golden,
    scenario_rows,
)
from tests_app.timetable_lookup_support import LOOK, T0, make_store, timetable_rows

ROOT = Path(__file__).resolve().parent.parent
SPEC = ROOT / "docs" / "product" / "api-specification.md"

# Pinned. Change an example, regenerate, and update this value; the frontend repository will pin the same value
# when it adopts the contract (not yet — see §5.4.4 "Frontend 상태").
BUNDLE_SHA256 = "ecfed5b8f9570588356de034f9b954c1448e1e89b4fd57a171a6c90b89f0f0c9"

GOLDEN_NAMES = sorted(SCENARIOS)
D = dt.date


def load(name: str) -> dict:
    return json.loads((CONTRACT_DIR / f"{name}.json").read_text(encoding="utf-8"))


# ------------------------------------------------------------ the bundle itself


def test_the_bundle_contains_exactly_the_scenarios_and_covers_every_status() -> None:
    assert sorted(p.stem for p in CONTRACT_DIR.glob("*.json")) == GOLDEN_NAMES
    assert {"OK", "NO_DATA", "NOT_YET_PUBLISHED", "OUT_OF_WINDOW", "CLASS_NOT_FOUND"} == {
        load(n)["status"] for n in GOLDEN_NAMES
    }
    assert {"FRESH", "STALE_WARNING"} == {load(n)["freshness"] for n in GOLDEN_NAMES}


def test_the_bundle_hash_is_pinned() -> None:
    assert bundle_sha256() == BUNDLE_SHA256


def test_there_is_no_holiday_status_anywhere() -> None:
    for name in GOLDEN_NAMES:
        golden = load(name)
        assert golden["status"] != "HOLIDAY"
        assert all(day["status"] != "HOLIDAY" for day in golden["data"].get("days", []))


@pytest.mark.parametrize("name", GOLDEN_NAMES)
def test_golden_files_are_committed_in_the_canonical_format(name: str) -> None:
    text = (CONTRACT_DIR / f"{name}.json").read_text(encoding="utf-8")
    assert text == format_golden(json.loads(text)) + "\n"


# ------------------------------------- the real timetable path produces exactly the goldens


@pytest.mark.parametrize("name", GOLDEN_NAMES)
def test_the_real_timetable_path_projects_to_the_golden_file(name: str, tmp_path: Path) -> None:
    assert SCENARIOS[name](tmp_path) == load(name)


@pytest.mark.parametrize("name", GOLDEN_NAMES)
def test_every_golden_satisfies_the_contract_checker(name: str) -> None:
    assert_timetable_contract(load(name))


@pytest.mark.parametrize("name", GOLDEN_NAMES)
def test_a_golden_survives_the_domain_value_and_the_chat_response_unchanged(name: str) -> None:
    golden = load(name)
    result = StructuredResult(
        schema_version=golden["schema_version"],
        kind=golden["kind"],
        status=golden["status"],
        source=StructuredSource(**golden["source"]),
        as_of=dt.datetime.fromisoformat(golden["as_of"]),
        freshness=golden["freshness"],
        query=golden["query"],
        data=golden["data"],
    )
    message = Message(
        "a1", MessageRole.ASSISTANT, "본문", LOOK, reply_to="u1",
        result=AssistantResult(ResultType.STRUCTURED_ANSWER, (), result),
    )
    response = to_chat_response(ExecutedTurn("conv_x", message, None)).model_dump(mode="json")
    assert response["structured"] == golden
    assert response["citations"] == [] and response["result_type"] == "STRUCTURED_ANSWER"
    assert_timetable_contract(response["structured"])


@pytest.mark.parametrize("name", GOLDEN_NAMES)
def test_a_golden_fits_the_domain_size_bound_with_room_to_spare(name: str) -> None:
    golden = load(name)
    size = len(json.dumps([golden["query"], golden["data"]], ensure_ascii=False, separators=(",", ":")).encode())
    assert size < PAYLOAD_MAX_BYTES // 8


def test_the_contract_bounds_fit_the_domain_size_bound_in_the_worst_case() -> None:
    """300 entries at the 500-code-point limit: the contract's own limits alone fit 128 KiB only because the
    domain checks the size and refuses (it does not clip). A real month is far below it (next test)."""
    entries = [{"period": 1, "subject": "가" * 500}] * MAX_ENTRIES
    assert len(json.dumps(entries, ensure_ascii=False, separators=(",", ":")).encode()) > PAYLOAD_MAX_BYTES


def test_a_pessimistic_real_sized_month_fits_the_domain_size_bound() -> None:
    """31 days × 8 periods, subjects of 30 code points — more than any observed timetable."""
    entries = [{"period": p, "subject": "가" * 30} for p in range(1, 9)]
    days = [{"date": "2026-11-01", "status": "OK", "entries": entries}] * 31
    assert len(json.dumps(days, ensure_ascii=False, separators=(",", ":")).encode()) < PAYLOAD_MAX_BYTES


# ----------------------------------------------------------- the spec prints the goldens


def test_the_spec_examples_are_the_golden_files() -> None:
    text = SPEC.read_text(encoding="utf-8")
    found = {
        m.group(1): m.group(2)
        for m in re.finditer(
            r"<!-- timetable-contract-example: (timetable-[a-z0-9-]+) -->\n```json\n(.*?)\n```", text, re.DOTALL
        )
    }
    assert set(found) == {
        "timetable-ok-day",
        "timetable-ok-day-off-name-as-subject",
        "timetable-no-data",
        "timetable-class-not-found",
    }
    for name, body in found.items():
        assert body == (CONTRACT_DIR / f"{name}.json").read_text(encoding="utf-8").rstrip("\n"), name


def test_the_spec_names_the_pinned_bundle_hash_and_every_example_file() -> None:
    text = SPEC.read_text(encoding="utf-8")
    assert BUNDLE_SHA256 in text
    for name in GOLDEN_NAMES:
        assert name in text, f"{name} is not mentioned in §5.4.4"


# ------------------------------------------------- the checker is strict (mutations)


def mutate(name: str, change) -> dict:
    golden = copy.deepcopy(load(name))
    change(golden)
    return golden


MUTATIONS = {
    "extra top-level key": lambda g: g.update(extra=1),
    "missing query key": lambda g: g["query"].pop("period"),
    "extra query key": lambda g: g["query"].update(date="2026-11-11"),
    "wrong kind": lambda g: g.update(kind="SCHEDULE"),
    "wrong schema version": lambda g: g.update(schema_version=2),
    "boolean schema version": lambda g: g.update(schema_version=True),
    "non-UTC as_of": lambda g: g.update(as_of="2026-11-11T06:00:00+09:00"),
    "refused freshness": lambda g: g.update(freshness="STALE_REFUSED"),
    "holiday status": lambda g: g.update(status="HOLIDAY"),
    "unknown status": lambda g: g.update(status="UNCONFIRMED"),
    "source.kind": lambda g: g["source"].update(kind="NEIS"),
    "cross_check appears without being defined": lambda g: g["source"].update(cross_check={}),
    "from after to": lambda g: g["query"].update(**{"from": "2027-01-01"}),
    "range over 31 days": lambda g: g["query"].update(to="2026-12-31"),
    "grade 4": lambda g: g["query"].update(grade=4),
    "grade string": lambda g: g["query"].update(grade="2"),
    "grade bool": lambda g: g["query"].update(grade=True),
    "class name blank": lambda g: g["query"].update(class_name=" "),
    "period string": lambda g: g["query"].update(period="1"),
    "period 10": lambda g: g["query"].update(period=10),
    "window missing": lambda g: g["data"].pop("window"),
    "window reversed": lambda g: g["data"]["window"].update(**{"from": "2027-03-01"}),
    "registered_through missing": lambda g: g["data"].pop("registered_through"),
    "published_through (the name the contract does not use)": lambda g: g["data"].update(published_through="2026-12-05"),
    "class missing": lambda g: g["data"].pop("class"),
    "class grade differs": lambda g: g["data"]["class"].update(grade=3),
    "department leaks in": lambda g: g["data"]["class"].update(department="소프트웨어개발과"),
}
DAY_MUTATIONS = {
    "a day is missing": lambda g: g["data"]["days"].clear(),
    "entries empty": lambda g: g["data"]["days"][0].update(entries=[]),
    "entries missing on an OK day": lambda g: g["data"]["days"][0].pop("entries"),
    "day status holiday": lambda g: g["data"]["days"][0].update(status="HOLIDAY"),
    "entry extra key": lambda g: g["data"]["days"][0]["entries"][0].update(classroom="1"),
    "entry teacher leaks": lambda g: g["data"]["days"][0]["entries"][0].update(teacher="x"),
    "subject blank": lambda g: g["data"]["days"][0]["entries"][0].update(subject="  "),
    "subject too long": lambda g: g["data"]["days"][0]["entries"][0].update(subject="가" * 501),
    "subject NUL": lambda g: g["data"]["days"][0]["entries"][0].update(subject="가\x00"),
    "subject null": lambda g: g["data"]["days"][0]["entries"][0].update(subject=None),
    "period bool": lambda g: g["data"]["days"][0]["entries"][0].update(period=True),
    "period string": lambda g: g["data"]["days"][0]["entries"][0].update(period="1"),
    "period negative": lambda g: g["data"]["days"][0]["entries"][0].update(period=-1),
    "entries out of order": lambda g: g["data"]["days"][0]["entries"].reverse(),
    "date compact": lambda g: g["data"]["days"][0].update(date="20261111"),
    "date not the query's": lambda g: g["data"]["days"][0].update(date="2026-11-12"),
}


@pytest.mark.parametrize("label", sorted(MUTATIONS))
@pytest.mark.parametrize("name", ["timetable-ok-day", "timetable-no-data"])
def test_the_checker_refuses_a_broken_envelope(name: str, label: str) -> None:
    if label in ("class missing", "class grade differs", "department leaks in") and "class" not in load(name)["data"]:
        pytest.skip("not applicable")
    broken = mutate(name, MUTATIONS[label])
    # JSON text, not `==`: Python says `True == 1`, which would hide the boolean cases.
    assert json.dumps(broken, sort_keys=True) != json.dumps(load(name), sort_keys=True), "the mutation is a no-op"
    with pytest.raises(ContractViolation):
        assert_timetable_contract(broken)


@pytest.mark.parametrize("label", sorted(DAY_MUTATIONS))
def test_the_checker_refuses_a_broken_day(label: str) -> None:
    with pytest.raises(ContractViolation):
        assert_timetable_contract(mutate("timetable-ok-day", DAY_MUTATIONS[label]))


STATUS_MUTATIONS = {
    "NO_DATA day carries entries": ("timetable-no-data", lambda g: g["data"]["days"][0].update(entries=[])),
    "OK status over NO_DATA days": ("timetable-no-data", lambda g: g.update(status="OK")),
    "NO_DATA status over an OK day": ("timetable-ok-day", lambda g: g.update(status="NO_DATA")),
    "NOT_YET_PUBLISHED day before the registered end": (
        "timetable-not-yet-published", lambda g: g["data"].update(registered_through="2026-12-20")),
    "NOT_YET_PUBLISHED but nothing is registered is fine; NO_DATA with nothing registered is not": (
        "timetable-no-data", lambda g: g["data"].update(registered_through=None)),
    "OUT_OF_WINDOW but the day is inside the window": (
        "timetable-out-of-window", lambda g: g["data"]["window"].update(to="2027-03-31")),
    "NO_DATA but the day is outside the window": (
        "timetable-no-data", lambda g: g["data"]["window"].update(to="2026-11-05")),
    "an entry outside the asked period": (
        "timetable-ok-period-filter", lambda g: g["query"].update(period=2)),
    "range status disagrees with its days": (
        "timetable-ok-partly-not-yet-published", lambda g: g.update(status="NOT_YET_PUBLISHED")),
    "CLASS_NOT_FOUND carries days": (
        "timetable-class-not-found", lambda g: g["data"].update(days=[])),
    "CLASS_NOT_FOUND carries a class": (
        "timetable-class-not-found", lambda g: g["data"].update(**{"class": {"grade": 2, "class_name": "9"}})),
    "CLASS_NOT_FOUND names no known class": (
        "timetable-class-not-found", lambda g: g["data"].update(known_classes=[])),
    "CLASS_NOT_FOUND although the class is known": (
        "timetable-class-not-found", lambda g: g["query"].update(class_name="1")),
    "ambiguous names that are one": (
        "timetable-class-not-found-ambiguous", lambda g: g["data"].update(ambiguous_class_names=["1"])),
}


@pytest.mark.parametrize("label", sorted(STATUS_MUTATIONS))
def test_the_checker_refuses_a_broken_status_payload(label: str) -> None:
    name, change = STATUS_MUTATIONS[label]
    with pytest.raises(ContractViolation):
        assert_timetable_contract(mutate(name, change))


# ----------------------------------------------- NEIS's text is carried verbatim


def _store_with_subjects(tmp_path: Path, subjects: dict[int, str]) -> JsonSnapshotStore:
    rows = timetable_rows(classes=((2, "1"),), days=[D(2026, 11, 11), D(2026, 12, 5)], periods=sorted(subjects),
                          subject=lambda g, c, day, p: subjects[p])
    return make_store(tmp_path, rows)


def test_subjects_are_carried_exactly_as_neis_gave_them(tmp_path: Path) -> None:
    """A day-off name, the two prefixes, an event and surrounding whitespace: nothing is trimmed, split,
    translated or classified."""
    given = {1: "추석", 2: "[보강]* 프로그래밍 언어 응용", 3: "* 서버프로그래밍", 4: "취업역량강화캠프(진로활동)", 5: " 수학 "}
    store = _store_with_subjects(tmp_path, given)
    lookup = TimetableLookup(store, clock=lambda: LOOK)
    result = project_timetable(lookup.for_range(D(2026, 11, 11), D(2026, 11, 11), 2, "1"), period=None, organization="학교")
    entries = result.data["days"][0]["entries"]
    assert [(e["period"], e["subject"]) for e in entries] == sorted(given.items())
    assert result.status == "OK"  # no HOLIDAY: a day-off name is a subject as far as the contract can tell


def test_a_whole_day_of_day_off_names_is_an_ok_day_with_those_names(tmp_path: Path) -> None:
    store = _store_with_subjects(tmp_path, {1: "토요휴업일", 2: "토요휴업일"})
    lookup = TimetableLookup(store, clock=lambda: LOOK)
    result = project_timetable(lookup.for_range(D(2026, 11, 11), D(2026, 11, 11), 2, "1"), period=None, organization=None)
    assert result.status == "OK"
    assert [e["subject"] for e in result.data["days"][0]["entries"]] == ["토요휴업일", "토요휴업일"]


# ----------------------------------------------- the projection fails closed


def _looked(tmp_path: Path, **kwargs):
    store = make_store(tmp_path, scenario_rows())
    lookup = TimetableLookup(store, clock=kwargs.pop("clock", lambda: LOOK))
    return lookup.for_range(kwargs.pop("first", D(2026, 11, 11)), kwargs.pop("last", D(2026, 11, 11)), 2, "1")


def _record(period: int, subject: str) -> TimetableRecord:
    return TimetableRecord(
        date=D(2026, 11, 11), grade=2, class_name="1", period=period, subject=subject,
        academic_year=2026, semester=2,
    )


def test_a_valid_lookup_projects(tmp_path: Path) -> None:
    result = project_timetable(_looked(tmp_path), period=None, organization=ORGANIZATION)
    assert result.kind == "TIMETABLE" and result.status == "OK" and result.freshness == "FRESH"


def test_a_snapshot_too_old_is_refused_not_projected(tmp_path: Path) -> None:
    looked = _looked(tmp_path, clock=lambda: T0 + dt.timedelta(hours=73))
    assert looked.status.value == "STALE_REFUSED"
    with pytest.raises(TimetableContractViolation, match="not servable"):
        project_timetable(looked, period=None, organization=ORGANIZATION)


def test_a_missing_snapshot_is_refused_not_projected(tmp_path: Path) -> None:
    looked = TimetableLookup(JsonSnapshotStore(tmp_path, TIMETABLE), clock=lambda: LOOK).for_range(
        D(2026, 11, 11), D(2026, 11, 11), 2, "1"
    )
    assert looked.status.value == "CACHE_UNAVAILABLE"
    with pytest.raises(TimetableContractViolation, match="not servable"):
        project_timetable(looked, period=None, organization=ORGANIZATION)


@pytest.mark.parametrize(
    "subject, ids",
    [("가" * 501, "too long"), (" ", "blank"), ("", "empty")],
)
def test_the_projection_refuses_a_subject_the_contract_cannot_carry(tmp_path: Path, subject: str, ids: str) -> None:
    looked = _looked(tmp_path)
    day = dataclasses.replace(looked.days[0], entries=(_record(1, subject),))
    with pytest.raises(TimetableContractViolation):
        project_timetable(dataclasses.replace(looked, days=(day,)), period=None, organization=ORGANIZATION)


def test_the_projection_refuses_more_entries_than_the_contract_allows(tmp_path: Path) -> None:
    looked = _looked(tmp_path)
    day = dataclasses.replace(looked.days[0], entries=tuple(_record(p, f"과목{p}") for p in range(1, MAX_ENTRIES + 2)))
    with pytest.raises(TimetableContractViolation, match="at most"):
        project_timetable(dataclasses.replace(looked, days=(day,)), period=None, organization=ORGANIZATION)


def test_a_period_outside_what_a_question_may_ask_is_refused(tmp_path: Path) -> None:
    with pytest.raises(TimetableContractViolation, match="period"):
        project_timetable(_looked(tmp_path), period=10, organization=ORGANIZATION)


def test_a_day_outside_the_queried_range_is_refused(tmp_path: Path) -> None:
    looked = _looked(tmp_path)
    stray = dataclasses.replace(looked.days[0], date=D(2026, 11, 12))
    with pytest.raises(TimetableContractViolation, match="outside the queried range"):
        project_timetable(dataclasses.replace(looked, days=(stray,)), period=None, organization=ORGANIZATION)


def test_a_range_over_31_days_is_refused(tmp_path: Path) -> None:
    looked = _looked(tmp_path)
    with pytest.raises(TimetableContractViolation, match="31"):
        project_timetable(
            dataclasses.replace(looked, first=D(2026, 11, 1), last=D(2026, 12, 2)), period=None, organization=None
        )


def test_the_period_filter_turns_an_ok_day_without_that_period_into_no_data_and_never_invents_entries(
    tmp_path: Path,
) -> None:
    looked = _looked(tmp_path)
    result = project_timetable(looked, period=7, organization=ORGANIZATION)
    assert result.status == "NO_DATA" and thaw(result.data)["days"] == [{"date": "2026-11-11", "status": "NO_DATA"}]


def test_raw_rows_are_not_in_the_payload(tmp_path: Path) -> None:
    """No classroom, department, track, course time, load date, semester or teacher: only (period, subject)."""
    text = json.dumps(project_timetable(_looked(tmp_path), period=None, organization=None).data, default=dict, ensure_ascii=False)
    for forbidden in ("소프트웨어개발과", "classroom", "department", "track", "neis_loaded_on", "semester", "teacher", "course_time"):
        assert forbidden not in text


# ----------------------------------------------- the status of a range with no OK day


@pytest.mark.parametrize(
    ("first", "last", "period", "days", "overall"),
    [
        # period 7 does not exist in the snapshot: every registered day is NO_DATA; the days after it are not known yet
        (D(2026, 12, 4), D(2026, 12, 8), 7, ["NO_DATA", "NO_DATA", "NOT_YET_PUBLISHED", "NOT_YET_PUBLISHED", "NOT_YET_PUBLISHED"], "NOT_YET_PUBLISHED"),
        # before the window and a registered day without the period: unknown outranks absent
        (D(2026, 11, 3), D(2026, 11, 4), 7, ["OUT_OF_WINDOW", "NO_DATA"], "OUT_OF_WINDOW"),
        # after the registered end and past the window: not yet published outranks out of window
        (D(2026, 12, 15), D(2026, 12, 18), None, ["NOT_YET_PUBLISHED", "NOT_YET_PUBLISHED", "OUT_OF_WINDOW", "OUT_OF_WINDOW"], "NOT_YET_PUBLISHED"),
        # every day is absent
        (D(2026, 11, 11), D(2026, 11, 12), 7, ["NO_DATA", "NO_DATA"], "NO_DATA"),
    ],
)
def test_a_range_with_no_ok_day_takes_the_unknown_before_the_absent(
    tmp_path: Path, first: dt.date, last: dt.date, period: int | None, days: list[str], overall: str
) -> None:
    looked = TimetableLookup(make_store(tmp_path, scenario_rows()), clock=lambda: LOOK).for_range(first, last, 2, "1")
    result = project_timetable(looked, period=period, organization=ORGANIZATION)
    assert [d["status"] for d in thaw(result.data)["days"]] == days
    assert result.status == overall
    from dask.api.v1.mappers import to_structured_response

    assert_timetable_contract(to_structured_response(result).model_dump(mode="json"))


def test_more_known_classes_than_the_contract_allows_is_refused_not_clipped(tmp_path: Path) -> None:
    rows = timetable_rows(classes=[(2, str(n)) for n in range(1, 103)], days=[D(2026, 11, 11)])
    looked = TimetableLookup(make_store(tmp_path, rows), clock=lambda: LOOK).for_range(D(2026, 11, 11), D(2026, 11, 11), 2, "500")
    assert looked.status.value == "CLASS_NOT_FOUND" and len(looked.known_classes) == 102
    with pytest.raises(TimetableContractViolation, match="known classes"):
        project_timetable(looked, period=None, organization=ORGANIZATION)
