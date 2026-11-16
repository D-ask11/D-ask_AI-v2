"""StructuredTimetableLookupService: question → gate → NEIS snapshot → contract → text.

What is pinned: every status the snapshot can give is an answer (200) and says what it is; a gate that is closed or a
question that cannot be read is the fixed guidance and reads nothing it does not need; a snapshot that cannot be
served is a System Failure and never the guidance; NEIS's text comes out as NEIS gave it and the answer text names
exactly what `structured` holds; and nothing here can reach NEIS.
"""

from __future__ import annotations

import ast
import dataclasses
import datetime as dt
import inspect
import re
from pathlib import Path

import pytest

import dask.application.structured_timetable_lookup as service_module
import dask.structured_lookup.timetable_verification as verification_module
from dask.application.meal_router import KST
from dask.application.structured_composite import CompositeStructuredService
from dask.application.structured_meal import StructuredAnswer
from dask.application.structured_timetable import TIMETABLE_GUIDANCE
from dask.application.structured_timetable_lookup import (
    CLASS_NOT_VERIFIED_GUIDANCE,
    StructuredTimetableLookupService,
    render_unsupported_timetable_answer,
)
from dask.application.timetable_router import UnsupportedTimetableReason
from dask.conversation.models import ResultType
from dask.conversation.structured import thaw
from dask.errors import FailedComponent, SystemFailure
from dask.structured_lookup import TIMETABLE, GateReason, JsonSnapshotStore
from tests_app.neis_support import timetable_row
from tests_app.structured_timetable_reference import assert_timetable_contract
from tests_app.structured_timetable_support import (
    NOW,
    ORGANIZATION,
    changed,
    make_service,
    verification_data,
)
from tests_app.timetable_lookup_support import (
    T0,
    make_store,
    school_days,
    timetable_rows,
    ymd,
)

D = dt.date
H = dt.timedelta


@pytest.fixture
def made(tmp_path: Path):
    return make_service(tmp_path)


def structured_of(answer: StructuredAnswer) -> dict:
    result = answer.result.structured
    assert result is not None
    return {
        "schema_version": result.schema_version, "kind": result.kind, "status": result.status,
        "source": {"kind": result.source.kind, "name": result.source.name, "organization": result.source.organization},
        "as_of": result.as_of.isoformat().replace("+00:00", "Z"),
        "freshness": result.freshness, "query": thaw(result.query), "data": thaw(result.data),
    }


def ask(service, question: str) -> StructuredAnswer:
    answer = service.answer(question)
    assert answer is not None, question
    return answer


# ================================================================== answers


def test_a_class_day_is_a_structured_answer_from_the_snapshot(made) -> None:
    service, lookup, _, _ = made
    answer = ask(service, "2학년 1반 오늘 시간표")
    assert answer.result.result_type is ResultType.STRUCTURED_ANSWER
    assert answer.result.sources == () and answer.unsupported_reason is None
    structured = structured_of(answer)
    assert_timetable_contract(structured)
    assert (structured["kind"], structured["status"], structured["freshness"]) == ("TIMETABLE", "OK", "FRESH")
    assert structured["source"] == {
        "kind": "NEIS_OPENAPI", "name": "NEIS 교육정보 개방 포털 고등학교 시간표", "organization": ORGANIZATION,
    }
    assert structured["query"] == {"from": "2026-11-11", "to": "2026-11-11", "grade": 2, "class_name": "1", "period": None}
    assert structured["as_of"] == "2026-11-10T21:00:00Z"  # T0 = 06:00 KST
    assert structured["data"]["class"] == {"grade": 2, "class_name": "1"}
    assert [(e["period"], e["subject"]) for e in structured["data"]["days"][0]["entries"]] == [
        (1, "2-1 1111 P1"), (2, "2-1 1111 P2"), (3, "2-1 1111 P3"),
    ]
    assert lookup.reads == 1


def test_the_text_names_the_class_the_day_the_periods_and_the_source(made) -> None:
    text = ask(made[0], "2학년 1반 오늘 시간표").content
    assert text.startswith("오늘(2026-11-11 수) 2학년 1반 시간표입니다.")
    assert "1교시: 2-1 1111 P1" in text and "3교시: 2-1 1111 P3" in text
    assert text.endswith("출처: NEIS 교육정보 개방 포털(시간표) · 마지막 확인 2026-11-11 06:00 (KST)")


def test_every_answer_with_entries_says_it_is_neis_text_and_not_compared_per_answer(made) -> None:
    text = ask(made[0], "2학년 1반 오늘 시간표").content
    assert "NEIS에 등록된 정보를 그대로 보여 드린 것이며" in text
    assert "학교 공식 시간표와 대조한 것은 아닙니다" in text
    assert "휴업일·공휴일·행사의 이름이 수업처럼 들어 있을 수" in text  # the HOLIDAY limitation, stated
    assert "'[보강]'·'*' 같은 표기도 NEIS에 등록된 그대로" in text


def test_tomorrow_a_date_and_a_week(made) -> None:
    service = made[0]
    assert structured_of(ask(service, "2학년 1반 내일 시간표"))["query"]["from"] == "2026-11-12"
    assert structured_of(ask(service, "2학년 1반 11월 13일 시간표"))["query"]["from"] == "2026-11-13"
    week = structured_of(ask(service, "2학년 1반 이번 주 시간표"))
    assert_timetable_contract(week)
    assert (week["query"]["from"], week["query"]["to"]) == ("2026-11-09", "2026-11-15")
    assert [d["status"] for d in week["data"]["days"]] == ["OK"] * 6 + ["NO_DATA"]  # Sunday has no rows


def test_the_week_text_lists_each_day_and_names_the_day_without_a_timetable(made) -> None:
    text = ask(made[0], "2학년 1반 이번 주 시간표").content
    assert "11월 9일 (월)" in text and "11월 14일 (토)" in text
    assert "NEIS에 등록된 시간표가 없는 날: 11월 15일 (일)" in text
    assert "가장 늦은 날짜는 2026-12-05" in text  # what 'registered' is measured against is stated beside a gap


def test_a_period_question_returns_only_that_period(made) -> None:
    answer = ask(made[0], "2학년 1반 오늘 2교시 뭐야?")
    structured = structured_of(answer)
    assert structured["query"]["period"] == 2
    assert [(e["period"], e["subject"]) for e in structured["data"]["days"][0]["entries"]] == [(2, "2-1 1111 P2")]
    assert "2교시: 2-1 1111 P2" in answer.content and "1교시" not in answer.content


def test_a_period_the_class_does_not_have_is_no_data_not_an_invention(made) -> None:
    answer = ask(made[0], "2학년 1반 오늘 7교시 뭐야?")
    structured = structured_of(answer)
    assert structured["status"] == "NO_DATA" and structured["data"]["days"] == [{"date": "2026-11-11", "status": "NO_DATA"}]
    assert "7교시" in answer.content and "등록되어 있지 않습니다" in answer.content


def test_two_records_in_one_period_are_both_shown(tmp_path: Path) -> None:
    rows = timetable_rows() + [timetable_row(ymd(D(2026, 11, 11)), 2, "1", 2, "선택 B")]
    service, *_ = make_service(tmp_path, rows=rows)
    answer = ask(service, "2학년 1반 오늘 시간표")
    entries = structured_of(answer)["data"]["days"][0]["entries"]
    assert [e["subject"] for e in entries if e["period"] == 2] == ["2-1 1111 P2", "선택 B"]
    assert "2교시: 2-1 1111 P2 / 선택 B (같은 교시에 2건이 등록되어 있습니다)" in answer.content


def test_no_data_when_the_class_has_no_row_that_day_although_the_snapshot_goes_on(tmp_path: Path) -> None:
    rows = timetable_rows(skip=[(2, "1", D(2026, 11, 11))])
    service, *_ = make_service(tmp_path, rows=rows)
    answer = ask(service, "2학년 1반 오늘 시간표")
    assert structured_of(answer)["status"] == "NO_DATA"
    assert "등록되어 있지 않습니다" in answer.content and "수업이 없다는 뜻" not in answer.content


def test_not_yet_published_says_it_is_not_a_statement_about_lessons(made) -> None:
    answer = ask(made[0], "2학년 1반 2026-12-10 시간표")
    assert structured_of(answer)["status"] == "NOT_YET_PUBLISHED"
    assert "아직 NEIS에 등록되지 않은 것으로 확인됩니다" in answer.content
    assert "수업이 없다는 뜻은 아닙니다" in answer.content
    assert "가장 늦은 날짜는 2026-12-05" in answer.content and "게시 완료 시점을 뜻하지 않습니다" in answer.content


def test_out_of_window_is_unknown_not_absent(made) -> None:
    answer = ask(made[0], "2학년 1반 2027-03-03 시간표")
    assert structured_of(answer)["status"] == "OUT_OF_WINDOW"
    assert "조회할 수 있는 기간(2026-11-04 ~ 2026-12-16) 밖이라 확인할 수 없습니다" in answer.content


def test_a_class_the_snapshot_does_not_have_is_an_answer_with_the_known_classes(tmp_path: Path) -> None:
    rows = timetable_rows(classes=((2, "1"), (2, "2"), (3, "1")))
    store = make_store(tmp_path, rows)
    record = verification_data(
        store, scope={"classes": [{"grade": 2, "class_name": "1"}, {"grade": 2, "class_name": "9"}],
                      "weeks": ["2026-11-02", "2026-11-09"]},
    )
    service, *_ = make_service(tmp_path, store=store, record=record)
    answer = ask(service, "2학년 9반 오늘 시간표")
    structured = structured_of(answer)
    assert_timetable_contract(structured)
    assert structured["status"] == "CLASS_NOT_FOUND" and "days" not in structured["data"]
    assert "2학년 9반은 NEIS에서 확인한 학급에 없습니다" in answer.content
    assert "NEIS에서 확인한 학급: 2학년 1·2반, 3학년 1반" in answer.content


def test_numeric_spellings_are_matched_only_when_exactly_one_exists(tmp_path: Path) -> None:
    store = make_store(tmp_path, timetable_rows(classes=((2, "01"),)))
    record = verification_data(store, scope={"classes": [{"grade": 2, "class_name": "1"}], "weeks": ["2026-11-02", "2026-11-09"]})
    service, *_ = make_service(tmp_path, store=store, record=record)
    structured = structured_of(ask(service, "2학년 1반 오늘 시간표"))
    assert structured["status"] == "OK" and structured["query"]["class_name"] == "1"
    assert structured["data"]["class"]["class_name"] == "01"  # NEIS's own spelling


def test_two_spellings_of_one_number_are_never_merged_or_chosen_between(tmp_path: Path) -> None:
    store = make_store(tmp_path, timetable_rows(classes=((2, "01"), (2, "001"))))
    record = verification_data(store, scope={"classes": [{"grade": 2, "class_name": "1"}], "weeks": ["2026-11-02", "2026-11-09"]})
    service, *_ = make_service(tmp_path, store=store, record=record)
    answer = ask(service, "2학년 1반 오늘 시간표")
    structured = structured_of(answer)
    assert structured["status"] == "CLASS_NOT_FOUND"
    assert structured["data"]["ambiguous_class_names"] == ["001", "01"]  # natural order, ties by text
    assert "하나를 고를 수 없습니다" in answer.content


def test_an_old_snapshot_is_served_with_a_warning(tmp_path: Path) -> None:
    service, *_ = make_service(tmp_path, lookup_now=T0 + H(hours=30))
    answer = ask(service, "2학년 1반 오늘 시간표")
    assert structured_of(answer)["freshness"] == "STALE_WARNING"
    assert "마지막 확인 이후 시간이 지난 데이터입니다" in answer.content


def test_the_boundaries_of_the_snapshots_age(tmp_path: Path) -> None:
    for age, expected in ((H(hours=24), "FRESH"), (H(hours=24, seconds=1), "STALE_WARNING"), (H(hours=72), "STALE_WARNING")):
        directory = tmp_path / f"age-{int(age.total_seconds())}"
        directory.mkdir()
        service, *_ = make_service(directory, lookup_now=T0 + age)
        assert structured_of(ask(service, "2학년 1반 오늘 시간표"))["freshness"] == expected, age


def test_a_stray_row_far_ahead_makes_the_days_before_it_no_data(tmp_path: Path) -> None:
    """The documented limit of `registered_through`: it is the latest record date, so a stray future row moves the
    line between 'absent' and 'not known yet'. Pinned so a change in this behaviour is a decision."""
    rows = timetable_rows() + [timetable_row("20261214", 3, "1", 1, "이상 행")]
    service, *_ = make_service(tmp_path, rows=rows)
    structured = structured_of(ask(service, "2학년 1반 2026-12-10 시간표"))
    assert structured["status"] == "NO_DATA" and structured["data"]["registered_through"] == "2026-12-14"


def test_an_empty_snapshot_is_not_yet_published_never_no_data(tmp_path: Path) -> None:
    store = make_store(tmp_path, [])
    record = verification_data(store)
    service, *_ = make_service(tmp_path, store=store, record=record)
    structured = structured_of(ask(service, "2학년 1반 오늘 시간표"))
    assert structured["status"] == "NOT_YET_PUBLISHED" and structured["data"]["registered_through"] is None


# ================================================================== NEIS's text, verbatim


def test_neis_text_is_carried_exactly_and_named_in_the_answer(tmp_path: Path) -> None:
    given = {1: "추석", 2: "[보강]* 프로그래밍 언어 응용", 3: "* 서버프로그래밍", 4: "취업역량강화캠프(진로활동)", 5: "토요휴업일"}
    rows = timetable_rows(classes=((2, "1"),), days=school_days(), periods=sorted(given), subject=lambda g, c, d, p: given[p])
    store = make_store(tmp_path, rows)
    record = verification_data(store, scope={"classes": [{"grade": 2, "class_name": "1"}], "weeks": ["2026-11-02", "2026-11-09"]})
    service, *_ = make_service(tmp_path, store=store, record=record)
    answer = ask(service, "2학년 1반 오늘 시간표")
    structured = structured_of(answer)
    assert structured["status"] == "OK"  # no HOLIDAY: a day-off name is a subject as far as the data can tell
    assert [e["subject"] for e in structured["data"]["days"][0]["entries"]] == [given[p] for p in sorted(given)]
    for subject in given.values():
        assert subject in answer.content
    assert "수업처럼 들어 있을 수 있고" in answer.content


# ================================================================== the answer text and structured agree


def test_the_text_names_exactly_the_entries_structured_holds(tmp_path: Path) -> None:
    rows = timetable_rows(subject=lambda g, c, d, p: f"과목{g}{c}{d.day:02d}{p}")
    service, *_ = make_service(tmp_path, rows=rows)
    for question in ("2학년 1반 오늘 시간표", "2학년 1반 이번 주 시간표", "2학년 1반 오늘 2교시 뭐야?"):
        answer = ask(service, question)
        held = {e["subject"] for day in structured_of(answer)["data"]["days"] for e in day.get("entries", [])}
        named = set(re.findall(r"과목\d+", answer.content))
        assert named == held, question
        assert held, question


# ================================================================== a gate that is closed


def assert_guidance(answer: StructuredAnswer, reason: GateReason, text: str = TIMETABLE_GUIDANCE) -> None:
    assert answer.content == text
    assert answer.result.result_type is ResultType.INSUFFICIENT_EVIDENCE
    assert answer.result.sources == () and answer.result.structured is None
    assert answer.unsupported_reason is reason


def test_a_class_the_record_does_not_name_gets_its_own_guidance_and_the_snapshot_is_not_read(made) -> None:
    service, lookup, *_ = made
    for question in ("2학년 3반 오늘 시간표", "1학년 1반 오늘 시간표", "3학년 4반 이번 주 시간표"):
        assert_guidance(ask(service, question), GateReason.CLASS_NOT_VERIFIED, CLASS_NOT_VERIFIED_GUIDANCE)
    assert lookup.reads == 0


def test_the_unverified_class_guidance_is_not_the_a_stage_text_and_names_nothing_asked(made) -> None:
    assert CLASS_NOT_VERIFIED_GUIDANCE != TIMETABLE_GUIDANCE
    assert "대조되지 않아" in CLASS_NOT_VERIFIED_GUIDANCE and "지원하지 않습니다" not in CLASS_NOT_VERIFIED_GUIDANCE
    text = ask(made[0], "2학년 3반 2026-11-12 시간표").content
    for fragment in ("2학년", "3반", "2026", "11월", "출처", "NEIS"):
        assert fragment not in text, fragment


def test_an_unverified_class_never_reaches_a_model_or_neis(tmp_path: Path, monkeypatch) -> None:
    import socket

    def boom(*_a, **_k):
        raise AssertionError("the guidance must not touch the network")

    service, lookup, *_ = make_service(tmp_path)
    monkeypatch.setattr(socket.socket, "connect", boom)
    monkeypatch.delenv("NEIS_API_KEY", raising=False)
    assert ask(service, "2학년 3반 오늘 시간표").content == CLASS_NOT_VERIFIED_GUIDANCE
    assert lookup.reads == 0


def test_an_unverified_class_gets_its_guidance_even_when_the_snapshot_cannot_be_served(tmp_path: Path) -> None:
    """Which snapshot is irrelevant to a class that was never compared: no read, no failure, the same text."""
    service, lookup, *_ = make_service(tmp_path, lookup_now=T0 + H(hours=100))
    assert ask(service, "2학년 3반 오늘 시간표").content == CLASS_NOT_VERIFIED_GUIDANCE
    assert lookup.reads == 0


def test_an_expired_record_closes_the_path_without_a_restart(tmp_path: Path) -> None:
    later = dt.datetime(2027, 2, 8, 9, 0, tzinfo=KST)  # 90 days after 2026-11-10
    service, lookup, *_ = make_service(tmp_path, now=later, lookup_now=NOW)
    assert_guidance(ask(service, "2학년 1반 오늘 시간표"), GateReason.EXPIRED)
    assert lookup.reads == 0


def test_a_snapshot_that_is_not_the_one_compared_gets_the_guidance_and_none_of_its_content(tmp_path: Path) -> None:
    store = make_store(tmp_path)
    other = changed(verification_data(store), "snapshot.created_at", (T0 - H(days=3)).isoformat())
    service, lookup, *_ = make_service(tmp_path, store=store, record=other)
    answer = ask(service, "2학년 1반 오늘 시간표")
    assert_guidance(answer, GateReason.SNAPSHOT_NOT_VERIFIED)
    assert "P1" not in answer.content and lookup.reads == 1


def test_a_record_made_before_the_snapshot_was_collected_anew_stops_covering_it(tmp_path: Path) -> None:
    """Delete the file and collect again: same school, same rows, a new lineage — not the one that was compared."""
    service, _, _store, _ = make_service(tmp_path)
    assert ask(service, "2학년 1반 오늘 시간표").result.structured is not None
    (tmp_path / "timetable.json").unlink()
    make_store(tmp_path, timetable_rows(), now=T0 + H(minutes=5))
    assert_guidance(ask(service, "2학년 1반 오늘 시간표"), GateReason.SNAPSHOT_NOT_VERIFIED)


def test_a_refresh_that_changes_nothing_keeps_the_verification_in_force(tmp_path: Path) -> None:
    """Same rows collected again: the lineage and the content are the compared ones (the refresh reports UNCHANGED)."""
    service, *_ = make_service(tmp_path)
    make_store(tmp_path, timetable_rows(), now=T0 + H(hours=1))
    assert ask(service, "2학년 1반 오늘 시간표").result.result_type is ResultType.STRUCTURED_ANSWER


def test_a_refresh_that_changes_a_row_closes_the_gate_until_the_new_content_is_compared(tmp_path: Path) -> None:
    """The lineage (`created_at`) survives the refresh; the content does not match the record any more."""
    service, _, store, _ = make_service(tmp_path)
    before = store.load()
    make_store(tmp_path, timetable_rows() + [timetable_row(ymd(D(2026, 12, 7)), 2, "1", 1, "추가")], now=T0 + H(hours=1))
    after = store.load()
    assert after.created_at == before.created_at and after.content_sha256 != before.content_sha256
    answer = ask(service, "2학년 1반 오늘 시간표")
    assert_guidance(answer, GateReason.CONTENT_CHANGED)
    assert "P1" not in answer.content


def test_a_change_in_a_week_that_was_verified_is_not_served_as_verified(tmp_path: Path) -> None:
    """NEIS changes one subject of the verified class in place."""
    service, _, _store, _ = make_service(tmp_path)
    rows = timetable_rows(subject=lambda g, c, day, p: "바뀐 과목" if (g, c, day, p) == (2, "1", D(2026, 11, 11), 1) else f"{g}-{c} {day:%m%d} P{p}")
    make_store(tmp_path, rows, now=T0 + H(hours=1))
    answer = ask(service, "2학년 1반 오늘 시간표")
    assert_guidance(answer, GateReason.CONTENT_CHANGED)
    assert "바뀐 과목" not in answer.content


def test_the_record_content_hash_is_compared_not_just_present(tmp_path: Path) -> None:
    store = make_store(tmp_path)
    other = changed(verification_data(store), "snapshot.content_sha256", "0" * 64)
    service, lookup, *_ = make_service(tmp_path, store=store, record=other)
    assert_guidance(ask(service, "2학년 1반 오늘 시간표"), GateReason.CONTENT_CHANGED)
    assert lookup.reads == 1


def test_a_lookup_result_carries_the_hash_of_the_snapshot_it_was_read_from(tmp_path: Path) -> None:
    _, lookup, store, _ = make_service(tmp_path)
    looked = lookup.for_range(D(2026, 11, 11), D(2026, 11, 11), 2, "1")
    assert looked.content_sha256 == store.load().content_sha256
    assert lookup.for_range(D(2026, 11, 11), D(2026, 11, 11), 9, "9").content_sha256 == looked.content_sha256


def test_no_snapshot_served_means_no_hash(tmp_path: Path) -> None:
    from dask.structured_lookup import TimetableLookup

    looked = TimetableLookup(JsonSnapshotStore(tmp_path, TIMETABLE), clock=lambda: NOW).for_range(
        D(2026, 11, 11), D(2026, 11, 11), 2, "1"
    )
    assert looked.status.value == "CACHE_UNAVAILABLE" and looked.content_sha256 is None


# ================================================================== a snapshot that cannot be served


def failure_of(service, question: str = "2학년 1반 오늘 시간표") -> SystemFailure:
    with pytest.raises(SystemFailure) as caught:
        service.answer(question)
    assert caught.value.component is FailedComponent.EXTERNAL_PROVIDER
    return caught.value


def test_a_snapshot_older_than_72_hours_is_a_system_failure_not_guidance(tmp_path: Path) -> None:
    service, *_ = make_service(tmp_path, lookup_now=T0 + H(hours=73))
    error = failure_of(service)
    assert "STALE_REFUSED" in str(error)


def test_a_missing_snapshot_is_a_system_failure_never_no_data(tmp_path: Path) -> None:
    store = JsonSnapshotStore(tmp_path, TIMETABLE)
    real = make_store(tmp_path / "other")  # only to have something to bind the record to
    record = verification_data(real)
    service, *_ = make_service(tmp_path, store=store, record=record)
    assert "CACHE_UNAVAILABLE" in str(failure_of(service)) and "MISSING" in str(failure_of(service))


def test_a_corrupt_snapshot_is_a_system_failure(tmp_path: Path) -> None:
    service, _, _store, _ = make_service(tmp_path)
    (tmp_path / "timetable.json").write_bytes(b"\xff\xfe not json")
    assert "CORRUPT" in str(failure_of(service))


def test_a_snapshot_collected_in_the_future_is_a_system_failure(tmp_path: Path) -> None:
    service, *_ = make_service(tmp_path, lookup_now=T0 - H(minutes=5))
    assert "COLLECTED_IN_THE_FUTURE" in str(failure_of(service))


def test_an_unservable_snapshot_is_a_failure_even_when_the_record_is_for_another_snapshot(tmp_path: Path) -> None:
    store = make_store(tmp_path)
    other = changed(verification_data(store), "snapshot.created_at", (T0 - H(days=3)).isoformat())
    service, *_ = make_service(tmp_path, store=store, record=other, lookup_now=T0 + H(hours=100))
    failure_of(service)


def test_a_failure_names_the_rule_and_none_of_the_data_or_the_question(tmp_path: Path) -> None:
    service, *_ = make_service(tmp_path, lookup_now=T0 + H(hours=73))
    text = str(failure_of(service))
    for fragment in ("2학년", "1반", "오늘", "P1", ORGANIZATION):
        assert fragment not in text


def test_a_subject_the_contract_cannot_carry_is_a_system_failure_and_nothing_is_cut(tmp_path: Path) -> None:
    rows = timetable_rows(subject=lambda g, c, d, p: "가" * 501 if (g, c, p) == (2, "1", 1) else "수학")
    service, *_ = make_service(tmp_path, rows=rows)  # the data layer keeps NEIS's text; the contract is what refuses it
    assert "subject" in str(failure_of(service))


# ================================================================== a question that cannot be read, or is not one


@pytest.mark.parametrize(
    ("question", "reason"),
    [
        ("2학년 1반 어제 시간표", UnsupportedTimetableReason.DATE_EXPRESSION),
        ("2학년 1반 시간표", UnsupportedTimetableReason.NO_DATE),
        ("오늘 시간표", UnsupportedTimetableReason.NO_CLASS),
        ("4학년 1반 오늘 시간표", UnsupportedTimetableReason.INVALID_GRADE),
        ("2학년 1반 오늘 12교시 뭐야?", UnsupportedTimetableReason.INVALID_PERIOD),
    ],
)
def test_a_question_that_cannot_be_read_gets_fixed_guidance_and_reads_nothing(made, question, reason) -> None:
    service, lookup, *_ = made
    answer = ask(service, question)
    assert answer.result.result_type is ResultType.INSUFFICIENT_EVIDENCE
    assert answer.result.sources == () and answer.result.structured is None
    assert answer.unsupported_reason is reason
    assert answer.content == render_unsupported_timetable_answer(reason)
    assert lookup.reads == 0


def test_the_guidance_for_an_unreadable_question_repeats_nothing_from_it(made) -> None:
    for question in ("2학년 1반 어제 시간표", "오늘 시간표", "4학년 1반 오늘 시간표"):
        content = ask(made[0], question).content
        for fragment in ("어제", "4학년", "NEIS", "출처", "마지막 확인"):  # the fixed how-to example is not the question
            assert fragment not in content, (question, fragment)


@pytest.mark.parametrize(
    "question",
    ["시간표는 어디서 확인해?", "수업 시간 변경 규정", "기말고사 시간표", "오늘 급식 알려줘", "오늘 학사일정", "안녕하세요", ""],
)
def test_a_question_that_is_not_a_timetable_lookup_is_not_answered(made, question) -> None:
    service, lookup, *_ = made
    assert service.answer(question) is None
    assert lookup.reads == 0


def test_meals_schedule_and_timetable_each_reach_their_own_service(made, tmp_path: Path) -> None:
    from tests_app.test_structured_schedule_service import make_meal_service
    from tests_app.test_structured_schedule_service import (
        make_service as make_schedule_service,
    )

    schedule, _ = make_schedule_service(tmp_path / "s")
    composite = CompositeStructuredService(make_meal_service(tmp_path / "m"), schedule, made[0])
    assert composite.answer("오늘 급식 알려줘").result.structured.kind == "MEAL"
    assert composite.answer("오늘 학사일정 알려줘").result.structured.kind == "SCHEDULE"
    assert composite.answer("2학년 1반 오늘 시간표").result.structured.kind == "TIMETABLE"
    assert composite.answer("기숙사 귀사 시간 알려줘") is None


# ================================================================== purity and isolation


def test_the_clock_decides_today_in_seoul_not_in_utc(tmp_path: Path) -> None:
    late_utc = dt.datetime(2026, 11, 10, 23, 30, tzinfo=dt.UTC)  # 08:30 on 11-11 in Seoul
    service, *_ = make_service(tmp_path, now=late_utc, lookup_now=NOW)
    assert structured_of(ask(service, "2학년 1반 오늘 시간표"))["query"]["from"] == "2026-11-11"


def test_the_same_question_gives_the_same_answer(made) -> None:
    first, second = ask(made[0], "2학년 1반 이번 주 시간표"), ask(made[0], "2학년 1반 이번 주 시간표")
    assert first.content == second.content and structured_of(first) == structured_of(second)


def test_the_result_is_immutable(made) -> None:
    result = ask(made[0], "2학년 1반 오늘 시간표").result.structured
    with pytest.raises(dataclasses.FrozenInstanceError):
        result.status = "NO_DATA"  # type: ignore[misc]
    with pytest.raises(TypeError):
        result.data["window"] = {}  # type: ignore[index]


def test_the_service_cannot_be_built_without_a_gate_or_an_organization(tmp_path: Path) -> None:
    _, lookup, _store, gate = make_service(tmp_path)
    with pytest.raises(TypeError):
        StructuredTimetableLookupService(lookup, organization=ORGANIZATION, gate=None)  # type: ignore[arg-type]
    with pytest.raises(TypeError):
        StructuredTimetableLookupService(lookup, organization=ORGANIZATION, gate=object())  # type: ignore[arg-type]
    with pytest.raises(ValueError):
        StructuredTimetableLookupService(lookup, organization=" ", gate=gate)
    assert "gate" in inspect.signature(StructuredTimetableLookupService).parameters
    assert inspect.signature(StructuredTimetableLookupService).parameters["gate"].default is inspect.Parameter.empty


def test_a_naive_question_clock_is_refused(tmp_path: Path) -> None:
    _, lookup, _store, gate = make_service(tmp_path)
    service = StructuredTimetableLookupService(
        lookup, organization=ORGANIZATION, gate=gate, clock=lambda: dt.datetime(2026, 11, 11, 9),  # noqa: DTZ001 - naive on purpose
    )
    with pytest.raises(ValueError, match="timezone-aware"):
        service.answer("2학년 1반 오늘 시간표")


def _imports_and_calls(module) -> tuple[set[str], set[str]]:
    tree = ast.parse(Path(module.__file__).read_text(encoding="utf-8"))
    imports: set[str] = set()
    calls: set[str] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            imports.update(alias.name for alias in node.names)
        elif isinstance(node, ast.ImportFrom):
            imports.add(node.module or "")
            imports.update(f"{node.module}.{alias.name}" for alias in node.names)
        elif isinstance(node, ast.Call):
            target = node.func
            calls.add(target.attr if isinstance(target, ast.Attribute) else getattr(target, "id", ""))
    return imports, calls


@pytest.mark.parametrize("module", [service_module, verification_module])
def test_the_request_path_cannot_reach_neis_the_network_or_the_key(module) -> None:
    imports, calls = _imports_and_calls(module)
    forbidden_imports = ("neis_client", "NeisClient", "urllib", "http", "requests", "httpx", "socket", "ssl", "subprocess")
    assert not [i for i in imports if any(part in i.split(".") or i.endswith(part) for part in forbidden_imports)], imports
    assert not {"getenv", "environ", "urlopen", "create_connection", "refresh"} & calls
    source = Path(module.__file__).read_text(encoding="utf-8")
    assert "NEIS_API_KEY" not in source.replace("never reads `NEIS_API_KEY`", "").replace("never needs `NEIS_API_KEY`", "")


def test_no_network_is_touched_while_answering(made, monkeypatch) -> None:
    import socket

    def boom(*_a, **_k):
        raise AssertionError("the request path touched the network")

    monkeypatch.setattr(socket.socket, "connect", boom)
    monkeypatch.setattr(socket, "create_connection", boom)
    monkeypatch.delenv("NEIS_API_KEY", raising=False)
    assert ask(made[0], "2학년 1반 이번 주 시간표").result.structured is not None
