"""The timetable snapshot and its refresh: kept as NEIS gave it, protected when NEIS goes quiet.

Everything runs against `FakeTransport`; the rows are synthetic. What is pinned here is the behaviour
the C-stage design asks of the data layer:

  * every distinct row is kept — an exact duplicate is removed and counted, rows that share a slot but
    say different things are all kept and counted, and there is no limit on how many;
  * "NEIS has nothing registered" (INFO-200) is told apart from an outage, an API error and an answer that
    breaks the contract; only the first can ever be stored as an empty snapshot;
  * an empty answer never replaces data NEIS had given for the window now being fetched;
  * storing an empty snapshot says nothing about any date — that judgement belongs to the lookup;
  * the meals and schedule datasets behave, byte for byte, as they did.
"""

from __future__ import annotations

import dataclasses
import datetime as dt
import json
import logging

import pytest

from dask.structured_lookup import (
    MEALS,
    SCHEDULE,
    TIMETABLE,
    JsonSnapshotStore,
    NeisClient,
    RefreshOutcome,
    RefreshStatus,
    academic_year_window,
    refresh,
    timetable_window,
)
from tests_app.neis_support import (
    KEY,
    SEOUL,
    FakeTransport,
    config,
    meal_row,
    ok,
    result_only,
    timeout_error,
    timetable_row,
)

T0 = dt.datetime(2026, 11, 11, 6, 0, tzinfo=SEOUL)  # a Wednesday
D = "20261112"
EMPTY = result_only("INFO-200")


def at(days: int) -> dt.datetime:
    return T0 + dt.timedelta(days=days)


def tt(*rows, total: int | None = None) -> bytes:
    return ok("hisTimetable", list(rows), total)


def run(tmp_path, *answers, now=T0, spec=TIMETABLE, cfg=None, **kw):
    transport = FakeTransport(*answers)
    client = NeisClient(cfg or config(), transport=transport, sleep=lambda _s: None)
    store = JsonSnapshotStore(tmp_path, spec)
    outcome = refresh(client, store, spec, window=spec.window_for(now.date()), now=now, **kw)
    return outcome, store, transport


# ------------------------------------------------------------------------------ the first refresh


def test_the_window_is_a_week_back_and_five_weeks_ahead() -> None:
    assert timetable_window(dt.date(2026, 11, 11)) == (dt.date(2026, 11, 4), dt.date(2026, 12, 16))
    assert TIMETABLE.window_for(dt.date(2026, 11, 11)) == timetable_window(dt.date(2026, 11, 11))


def test_a_refresh_asks_hisTimetable_for_the_window_only(tmp_path) -> None:
    outcome, store, transport = run(tmp_path, tt(timetable_row(D)))
    assert outcome.status is RefreshStatus.UPDATED and outcome.record_count == 1
    [url] = transport.urls
    assert "/hisTimetable?" in url
    assert "TI_FROM_YMD=20261104" in url and "TI_TO_YMD=20261216" in url
    for other in ("AY=", "SEM=", "ALL_TI_YMD=", "MLSV_", "AA_FROM"):
        assert other not in url
    snap = store.load()
    assert (snap.window_from, snap.window_to) == (dt.date(2026, 11, 4), dt.date(2026, 12, 16))
    assert snap.dataset == "timetable" and snap.created_at == snap.last_success_at == snap.last_changed_at == T0


def test_the_timetable_has_its_own_files_and_touches_no_other(tmp_path) -> None:
    run(tmp_path, tt(timetable_row(D)))
    assert sorted(p.name for p in tmp_path.iterdir()) == ["timetable.json", "timetable.status.json"]


def test_several_pages_are_read_and_kept(tmp_path) -> None:
    rows = [timetable_row(D, period=str(n)) for n in range(1, 6)]
    pages = (tt(*rows[:2], total=5), tt(*rows[2:4], total=5), tt(rows[4], total=5))
    outcome, store, transport = run(tmp_path, *pages, cfg=config(page_size=2))
    assert outcome.record_count == 5 and len(transport.urls) == 3
    assert [r.period for r in store.load().records] == [1, 2, 3, 4, 5]


def test_the_key_is_never_written_to_the_cache(tmp_path) -> None:
    run(tmp_path, tt(timetable_row(D)))
    assert all(KEY not in p.read_text(encoding="utf-8") for p in tmp_path.iterdir())


def test_the_snapshot_does_not_depend_on_the_order_of_the_rows(tmp_path) -> None:
    rows = [timetable_row(D, "2", c, str(p)) for c in "1234" for p in range(1, 4)]
    a, b = tmp_path / "a", tmp_path / "b"
    run(a, tt(*rows))
    run(b, tt(*reversed(rows)))
    assert (a / "timetable.json").read_bytes() == (b / "timetable.json").read_bytes()


# ------------------------------------------------------------------------- repeated and shared slots


def test_a_row_sent_twice_byte_for_byte_is_removed_once_and_counted(tmp_path) -> None:
    row = timetable_row(D, period="5", subject="서버프로그래밍")
    outcome, store, _ = run(tmp_path, tt(row, dict(row), timetable_row(D, period="6")))
    assert outcome.record_count == 2
    assert outcome.observations["rows_reported"] == 3
    assert outcome.observations["exact_duplicate_rows_removed"] == 1
    assert [r.period for r in store.load().records] == [5, 6]


def test_rows_in_one_slot_with_different_content_are_all_kept_and_counted(tmp_path) -> None:
    outcome, store, _ = run(
        tmp_path,
        tt(
            timetable_row(D, period="3", subject="서버프로그래밍"),
            timetable_row(D, period="3", subject="웹 개발 입문"),
            timetable_row(D, period="4", subject="자료 구조"),
        ),
    )
    assert outcome.status is RefreshStatus.UPDATED and outcome.record_count == 3
    assert sorted(r.subject for r in store.load().records if r.period == 3) == ["서버프로그래밍", "웹 개발 입문"]
    obs = outcome.observations
    assert (obs["slots"], obs["multi_record_slots"], obs["max_records_per_slot"]) == (2, 1, 2)


def test_no_number_of_rows_in_a_slot_fails_the_refresh(tmp_path) -> None:
    """The earlier idea of refusing five or more is gone: NEIS is believed, and counted."""
    rows = [timetable_row(D, period="3", subject=f"과목 {n}") for n in range(25)]
    outcome, store, _ = run(tmp_path, tt(*rows))
    assert outcome.status is RefreshStatus.UPDATED and len(store.load().records) == 25
    assert outcome.observations["max_records_per_slot"] == 25 and outcome.observations["multi_record_slots"] == 1


def test_rows_differing_only_in_the_load_date_are_both_kept_and_counted(tmp_path) -> None:
    outcome, store, _ = run(tmp_path, tt(timetable_row(D, load="20261108"), timetable_row(D, load="20261111")))
    assert len(store.load().records) == 2
    assert outcome.observations["load_date_variants"] == 1 and outcome.observations["identical_records"] == 0


def test_records_that_come_out_identical_from_different_rows_are_kept_and_counted(tmp_path) -> None:
    """Two rows that differ only in a field this layer does not store: not 'the same row', so not merged."""
    a = timetable_row(D)
    b = timetable_row(D, extra={"SCHUL_NM": "다른 표기"})
    outcome, store, _ = run(tmp_path, tt(a, b))
    assert len(store.load().records) == 2 and outcome.observations["identical_records"] == 1


# --------------------------------------------------------------------------- changes between refreshes


def test_the_same_rows_the_same_day_are_unchanged(tmp_path) -> None:
    run(tmp_path, tt(timetable_row(D)))
    outcome, store, _ = run(tmp_path, tt(timetable_row(D)), now=at(0) + dt.timedelta(hours=12))
    assert outcome.status is RefreshStatus.UNCHANGED
    assert store.load().last_changed_at == T0


def test_a_new_load_date_alone_is_not_a_change(tmp_path) -> None:
    run(tmp_path, tt(timetable_row(D, load="20261108")))
    outcome, store, _ = run(tmp_path, tt(timetable_row(D, load="20261111")), now=at(0) + dt.timedelta(hours=12))
    assert outcome.status is RefreshStatus.UNCHANGED
    snap = store.load()
    assert snap.last_changed_at == T0 and snap.last_success_at == T0 + dt.timedelta(hours=12)
    # nothing was rewritten: the stored row still carries the load date it was first stored with
    assert snap.records[0].neis_loaded_on == dt.date(2026, 11, 8)


def test_a_window_that_moved_is_saved_even_when_the_rows_are_the_same(tmp_path) -> None:
    """Known and deliberate: the window is part of what a snapshot says, so a new day is an update. The
    counts (added / removed / modified) are what show whether any row really changed."""
    run(tmp_path, tt(timetable_row(D)))
    outcome, store, _ = run(tmp_path, tt(timetable_row(D)), now=at(1))
    assert outcome.status is RefreshStatus.UPDATED
    assert (outcome.added, outcome.removed, outcome.modified) == (0, 0, 0)
    assert store.load().window_from == dt.date(2026, 11, 5)


def test_an_edited_subject_is_one_row_out_and_one_in_with_the_slot_named(tmp_path) -> None:
    run(tmp_path, tt(timetable_row(D, period="3", subject="자료 구조")))
    outcome, _, _ = run(tmp_path, tt(timetable_row(D, period="3", subject="[보강]자료 구조")), now=at(0) + dt.timedelta(hours=12))
    assert outcome.status is RefreshStatus.UPDATED and (outcome.added, outcome.removed) == (1, 1)
    assert sorted(e.split(" ")[0] for e in outcome.changed_examples) == ["+", "-"]
    assert all("2026-11-12 2-1 3" in e for e in outcome.changed_examples)


# ------------------------------------------------------------------------ empty answers: what is what


def test_a_first_refresh_may_store_an_empty_snapshot_and_says_so(tmp_path) -> None:
    outcome, store, _ = run(tmp_path, EMPTY)
    assert outcome.status is RefreshStatus.UPDATED and outcome.record_count == 0
    assert outcome.observations["empty_response"] is True
    snap = store.load()
    assert snap.records == () and snap.latest_record_date is None
    assert (snap.window_from, snap.window_to) == (dt.date(2026, 11, 4), dt.date(2026, 12, 16))
    assert store.load_status()["last_error"] is None and store.load_status()["observations"]["empty_response"] is True


def test_an_empty_answer_over_data_in_the_new_window_is_refused_and_the_snapshot_protected(tmp_path) -> None:
    _, store, _ = run(tmp_path, tt(timetable_row(D), timetable_row(D, period="2")))
    before = store.snapshot_path.read_bytes()
    outcome, _, _ = run(tmp_path, EMPTY, now=at(1))
    assert outcome.status is RefreshStatus.FAILED and outcome.error_code == "EMPTY_REPLACEMENT_REFUSED"
    assert store.snapshot_path.read_bytes() == before
    assert outcome.observations["empty_response"] is True and outcome.observations["previous_records_in_window"] == 2
    status = store.load_status()
    assert status["last_error"]["code"] == "EMPTY_REPLACEMENT_REFUSED" and status["observations"]["previous_records_in_window"] == 2
    assert store.load().last_success_at == T0  # the last success did not move


def test_an_empty_answer_after_the_window_has_moved_past_every_record_is_stored(tmp_path) -> None:
    """The term is over; NEIS never had anything in this window. That is registration, not loss."""
    run(tmp_path, tt(timetable_row(D), timetable_row("20261113")))
    later = T0 + dt.timedelta(days=30)  # window starts 2026-12-04: both records lie before it
    outcome, store, _ = run(tmp_path, EMPTY, now=later)
    assert outcome.status is RefreshStatus.UPDATED and outcome.record_count == 0 and outcome.removed == 2
    assert outcome.observations["previous_records_in_window"] == 0 and outcome.observations["empty_response"] is True
    snap = store.load()
    assert snap.records == () and snap.last_success_at == later and snap.window_from == dt.date(2026, 12, 4)


@pytest.mark.parametrize(
    "days_later, protected",
    [(6, True), (7, True), (8, True), (9, False), (10, False)],
    ids=[
        "record 2 days inside the window",
        "record 1 day inside the window",
        "record on the first day of the window",
        "record 1 day before the window",
        "record 2 days before the window",
    ],
)
def test_the_protection_ends_exactly_when_the_window_passes_the_last_record(tmp_path, days_later, protected) -> None:
    # The record is on 2026-11-12. A refresh `n` days after 2026-11-11 has a window that starts on
    # 2026-11-04 + n, so the record is inside it while n <= 8.
    run(tmp_path, tt(timetable_row(D)))
    outcome, store, _ = run(tmp_path, EMPTY, now=at(days_later))
    assert (outcome.status is RefreshStatus.FAILED) is protected
    assert (store.load().records != ()) is protected
    assert (outcome.error_code == "EMPTY_REPLACEMENT_REFUSED") is protected


def test_an_operator_can_still_force_an_empty_answer_in(tmp_path) -> None:
    run(tmp_path, tt(timetable_row(D)))
    outcome, store, _ = run(tmp_path, EMPTY, now=at(1), allow_empty=True)
    assert outcome.status is RefreshStatus.UPDATED and store.load().records == ()


def test_data_arriving_after_an_empty_snapshot_replaces_it(tmp_path) -> None:
    run(tmp_path, EMPTY)
    outcome, store, _ = run(tmp_path, tt(timetable_row(D)), now=at(1))
    assert outcome.status is RefreshStatus.UPDATED and len(store.load().records) == 1


@pytest.mark.parametrize(
    "failure, code",
    [
        (timeout_error(), "NEIS_TRANSPORT"),
        (result_only("ERROR-500", "server error"), "NEIS_API"),
        (b"not json", "NEIS_TRANSPORT"),
        (ok("hisTimetable", []), "NEIS_SCHEMA"),  # INFO-000 with no rows: a broken answer, not "no data"
        (tt(timetable_row(D, school="9999999")), "NEIS_SCHEMA"),
        (tt(timetable_row(D, grade="x")), "NEIS_SCHEMA"),
        (tt(timetable_row("2026-11-12")), "NEIS_SCHEMA"),
    ],
)
def test_an_outage_an_api_error_or_a_broken_answer_is_never_stored_as_empty(tmp_path, failure, code) -> None:
    _, store, _ = run(tmp_path, tt(timetable_row(D)))
    before = store.snapshot_path.read_bytes()
    outcome, _, _ = run(tmp_path, failure, now=at(30))  # even where an empty answer would be accepted
    assert outcome.status is RefreshStatus.FAILED and outcome.error_code == code
    assert store.snapshot_path.read_bytes() == before
    assert "empty_response" not in outcome.observations


def test_a_failure_with_no_previous_snapshot_stores_nothing_not_an_empty_one(tmp_path) -> None:
    for failure in (timeout_error(), result_only("ERROR-500", "x"), ok("hisTimetable", [])):
        outcome, store, _ = run(tmp_path, failure)
        assert outcome.status is RefreshStatus.FAILED and not store.snapshot_path.exists()


def test_a_refused_empty_answer_and_an_outage_are_told_apart_in_the_status_file(tmp_path) -> None:
    _, store, _ = run(tmp_path, tt(timetable_row(D)))
    run(tmp_path, EMPTY, now=at(1))
    refused = store.load_status()
    run(tmp_path, timeout_error(), now=at(1))
    outage = store.load_status()
    assert refused["last_error"]["code"] == "EMPTY_REPLACEMENT_REFUSED" and "observations" in refused
    assert outage["last_error"]["code"] == "NEIS_TRANSPORT" and "observations" not in outage


def test_saving_an_empty_snapshot_decides_nothing_about_any_date(tmp_path) -> None:
    """The data layer stores the window and the (absent) records. Whether a date is 'not yet registered' or
    'nothing that day' is for the lookup, which reads the window and the records."""
    _, store, _ = run(tmp_path, EMPTY)
    document = json.loads(store.snapshot_path.read_text(encoding="utf-8"))
    assert document["records"] == [] and document["window"] == {"from": "2026-11-04", "to": "2026-12-16"}
    assert not any("PUBLISHED" in key.upper() or "STATUS" in key.upper() for key in document)


# ------------------------------------------------------------------------------------ observations


def test_a_normal_refresh_reports_counts(tmp_path) -> None:
    outcome, store, _ = run(tmp_path, tt(timetable_row(D, period="1"), timetable_row(D, period="2"), timetable_row(D, period="3")))
    assert outcome.observations == {
        "rows_reported": 3, "exact_duplicate_rows_removed": 0, "records": 3, "slots": 3, "multi_record_slots": 0,
        "max_records_per_slot": 1, "identical_records": 0, "load_date_variants": 0, "empty_subject_records": 0,
        "subject_edge_whitespace_records": 0, "rows_missing_optional_fields": 0,
    }
    assert store.load_status()["observations"] == outcome.observations


def test_the_previous_records_in_the_window_are_reported_once_there_was_a_snapshot(tmp_path) -> None:
    run(tmp_path, tt(timetable_row(D), timetable_row("20261201")))
    outcome, _, _ = run(tmp_path, tt(timetable_row(D)), now=at(1))
    assert outcome.observations["previous_records_in_window"] == 2


def test_data_quality_counts(tmp_path) -> None:
    outcome, _, _ = run(
        tmp_path,
        tt(
            timetable_row(D, period="1", subject=""),
            timetable_row(D, period="2", subject=" 앞뒤 "),
            timetable_row(D, period="3", department=None),
            timetable_row(D, period="4", drop=("CLRM_NM",)),
            timetable_row(D, period="5", extra={"BRAND_NEW": "x", "ANOTHER": "y"}),
        ),
    )
    obs = outcome.observations
    assert (obs["empty_subject_records"], obs["subject_edge_whitespace_records"], obs["rows_missing_optional_fields"]) == (1, 1, 2)
    assert obs["unknown_fields"] == ["ANOTHER", "BRAND_NEW"]


def test_the_report_holds_counts_and_names_never_a_subject(tmp_path) -> None:
    _, store, _ = run(tmp_path, tt(timetable_row(D, subject="서버프로그래밍비밀과목"), timetable_row(D, extra={"새필드": "값"})))
    text = store.status_path.read_text(encoding="utf-8")
    assert "서버프로그래밍비밀과목" not in text and "값" not in text


def test_a_fault_in_producing_the_report_does_not_change_the_outcome(tmp_path, caplog) -> None:
    def broken(*_args):
        raise RuntimeError("boom")

    spec = dataclasses.replace(TIMETABLE, observe=broken)
    with caplog.at_level(logging.WARNING, logger="dask.structured_lookup.snapshot"):
        outcome, store, _ = run(tmp_path, tt(timetable_row(D)), spec=spec)
    assert outcome.status is RefreshStatus.UPDATED and outcome.observations == {}
    assert "observations" not in store.load_status() and "observations failed" in caplog.text


def test_a_write_that_fails_keeps_the_old_snapshot_and_still_reports(tmp_path, monkeypatch) -> None:
    _, store, _ = run(tmp_path, tt(timetable_row(D)))
    before = store.snapshot_path.read_bytes()
    real = JsonSnapshotStore._atomic_write

    def write(self, path, document):
        if path.name == "timetable.json":
            raise OSError(28, "No space left on device")
        return real(self, path, document)

    monkeypatch.setattr(JsonSnapshotStore, "_atomic_write", write)
    outcome, _, _ = run(tmp_path, tt(timetable_row(D), timetable_row(D, period="2")), now=at(1))
    assert outcome.status is RefreshStatus.FAILED and outcome.error_code == "SNAPSHOT_WRITE_FAILED"
    assert store.snapshot_path.read_bytes() == before
    assert outcome.observations["records"] == 2 and store.load_status()["observations"]["records"] == 2


# ----------------------------------------------------- meals and schedule: exactly what they were


@pytest.mark.parametrize("spec", [MEALS, SCHEDULE], ids=["meals", "schedule"])
def test_the_older_datasets_have_every_new_option_off(spec) -> None:
    assert spec.window_rule is None and spec.empty_replacement is None and spec.observe is None
    for today in (dt.date(2026, 3, 1), dt.date(2026, 11, 11), dt.date(2027, 2, 28)):
        assert spec.window_for(today) == academic_year_window(today)


def test_a_refresh_outcome_observes_nothing_unless_told_to() -> None:
    assert RefreshOutcome(RefreshStatus.UNCHANGED, "meals").observations == {}


def test_a_meals_status_file_has_the_keys_it_always_had(tmp_path) -> None:
    window = academic_year_window(T0.date())
    client = NeisClient(config(), transport=FakeTransport(ok("mealServiceDietInfo", [meal_row("20261112")])), sleep=lambda _s: None)
    store = JsonSnapshotStore(tmp_path, MEALS)
    outcome = refresh(client, store, MEALS, window=window, now=T0)
    assert outcome.observations == {}
    assert set(store.load_status()) == {"schema_version", "last_attempt_at", "last_outcome", "last_error"}


def test_a_schedule_status_file_has_the_keys_it_always_had_after_a_failure_too(tmp_path) -> None:
    window = academic_year_window(T0.date())
    store = JsonSnapshotStore(tmp_path, SCHEDULE)
    client = NeisClient(config(), transport=FakeTransport(timeout_error()), sleep=lambda _s: None)
    outcome = refresh(client, store, SCHEDULE, window=window, now=T0)
    assert outcome.status is RefreshStatus.FAILED
    assert set(store.load_status()) == {"schema_version", "last_attempt_at", "last_outcome", "last_error"}


def test_an_empty_answer_over_old_meals_is_still_refused_without_any_exception_for_a_moved_window(tmp_path) -> None:
    """The vacation rule belongs to the timetable alone."""
    window = academic_year_window(T0.date())
    first = NeisClient(config(), transport=FakeTransport(ok("mealServiceDietInfo", [meal_row("20261112")])), sleep=lambda _s: None)
    store = JsonSnapshotStore(tmp_path, MEALS)
    refresh(first, store, MEALS, window=window, now=T0)
    second = NeisClient(config(), transport=FakeTransport(EMPTY), sleep=lambda _s: None)
    outcome = refresh(second, store, MEALS, window=(dt.date(2027, 3, 1), dt.date(2028, 2, 29)), now=at(200))
    assert outcome.status is RefreshStatus.FAILED and outcome.error_code == "EMPTY_REPLACEMENT_REFUSED"
    assert outcome.observations == {}


# ------------------------------------------------------- `allow_empty` is not a way to store a failure


FAILURES = [
    (timeout_error(), "NEIS_TRANSPORT"),
    (result_only("ERROR-500", "server error"), "NEIS_API"),
    (result_only("ERROR-336", "pSize too large"), "NEIS_API"),
    (b"not json", "NEIS_TRANSPORT"),
    (ok("hisTimetable", []), "NEIS_SCHEMA"),  # INFO-000 with no rows
    (tt(timetable_row(D, school="9999999")), "NEIS_SCHEMA"),
    (tt(timetable_row(D, drop=("ITRT_CNTNT",))), "NEIS_SCHEMA"),
    (tt(timetable_row("2026-11-12")), "NEIS_SCHEMA"),
    (tt(timetable_row(D, grade="x")), "NEIS_SCHEMA"),
]
FAILURE_IDS = ["timeout", "api error", "api error 336", "garbage", "info-000 no rows", "other school",
               "missing subject", "bad date", "bad grade"]


@pytest.mark.parametrize("failure, code", FAILURES, ids=FAILURE_IDS)
def test_allow_empty_does_not_turn_a_failure_into_an_empty_snapshot(tmp_path, failure, code) -> None:
    """`allow_empty` lets *NEIS saying "no data"* replace data. It is not read for a failure at all."""
    _, store, _ = run(tmp_path, tt(timetable_row(D), timetable_row(D, period="2")))
    before = store.snapshot_path.read_bytes()
    status_before = store.status_path.read_bytes()
    for days in (1, 30):  # a window that still holds the records, and one that has passed them
        outcome, _, _ = run(tmp_path, failure, now=at(days), allow_empty=True)
        assert outcome.status is RefreshStatus.FAILED and outcome.error_code == code
        assert store.snapshot_path.read_bytes() == before
        assert "empty_response" not in outcome.observations
    assert store.load_status()["last_outcome"] == "FAILED" and store.status_path.read_bytes() != status_before


@pytest.mark.parametrize("failure, code", FAILURES, ids=FAILURE_IDS)
def test_allow_empty_with_no_snapshot_stores_nothing_on_a_failure(tmp_path, failure, code) -> None:
    outcome, store, _ = run(tmp_path, failure, allow_empty=True)
    assert outcome.status is RefreshStatus.FAILED and outcome.error_code == code
    assert not store.snapshot_path.exists()


def test_allow_empty_does_not_change_what_a_normal_answer_does(tmp_path) -> None:
    run(tmp_path, tt(timetable_row(D)))
    outcome, store, _ = run(tmp_path, tt(timetable_row(D), timetable_row(D, period="2")), now=at(0) + dt.timedelta(hours=12), allow_empty=True)
    assert outcome.status is RefreshStatus.UPDATED and len(store.load().records) == 2
    assert "empty_response" not in outcome.observations


def test_allow_empty_only_ever_stores_what_neis_said_was_empty(tmp_path) -> None:
    run(tmp_path, tt(timetable_row(D)))
    outcome, store, _ = run(tmp_path, EMPTY, now=at(1), allow_empty=True)
    assert outcome.status is RefreshStatus.UPDATED and store.load().records == ()
    assert outcome.observations["empty_response"] is True and outcome.observations["previous_records_in_window"] == 1


# ----------------------------- exact_duplicate_rows_removed is the number of rows really removed


def test_the_count_is_rows_received_minus_rows_kept_for_three_copies(tmp_path) -> None:
    row = timetable_row(D, subject="서버프로그래밍")
    outcome, store, _ = run(tmp_path, tt(row, dict(row), dict(row), timetable_row(D, period="2")))
    assert outcome.observations["exact_duplicate_rows_removed"] == 2 and outcome.observations["rows_reported"] == 4
    assert len(store.load().records) == 2


def test_the_count_includes_copies_that_arrive_on_different_pages(tmp_path) -> None:
    row = timetable_row(D, subject="서버프로그래밍")
    other = timetable_row(D, period="2")
    pages = (tt(row, other, total=5), tt(dict(row), timetable_row(D, period="3"), total=5), tt(dict(row), total=5))
    outcome, store, transport = run(tmp_path, *pages, cfg=config(page_size=2))
    assert len(transport.urls) == 3
    assert outcome.observations["rows_reported"] == 5 and outcome.observations["exact_duplicate_rows_removed"] == 2
    assert [r.period for r in store.load().records] == [1, 2, 3]


def test_a_row_with_its_keys_in_another_order_is_still_the_same_row(tmp_path) -> None:
    row = timetable_row(D)
    reordered = dict(reversed(list(row.items())))
    assert list(row) != list(reordered) and row == reordered
    outcome, store, _ = run(tmp_path, tt(row, reordered))
    assert outcome.observations["exact_duplicate_rows_removed"] == 1 and len(store.load().records) == 1


@pytest.mark.parametrize(
    "other",
    [
        timetable_row(D, subject="자료 구조 "),          # a trailing space
        timetable_row(D, load="20261108"),              # another load date
        timetable_row(D, classroom="실습실"),           # another room
        timetable_row(D, extra={"SCHUL_NM": "다른 표기"}),  # a field this layer does not store
    ],
    ids=["whitespace", "load date", "classroom", "unstored field"],
)
def test_a_row_that_differs_in_any_way_is_not_counted_as_a_duplicate(tmp_path, other) -> None:
    outcome, store, _ = run(tmp_path, tt(timetable_row(D), other))
    assert outcome.observations["exact_duplicate_rows_removed"] == 0 and len(store.load().records) == 2


def test_rows_reported_less_duplicates_removed_is_always_the_records_kept(tmp_path) -> None:
    """A mixture of everything: exact copies, one slot with several contents, identical-looking records."""
    row = timetable_row(D, period="3", subject="서버프로그래밍")
    rows = [
        row, dict(row), dict(row),
        timetable_row(D, period="3", subject="웹 개발 입문"),
        timetable_row(D, period="3", subject="웹 개발 입문", load="20261108"),
        timetable_row(D, period="4", extra={"SCHUL_NM": "다른 표기"}), timetable_row(D, period="4"),
        timetable_row(D, period="5"), dict(timetable_row(D, period="5")),
    ]
    outcome, store, _ = run(tmp_path, tt(*rows))
    obs = outcome.observations
    assert obs["rows_reported"] == len(rows) == 9 and obs["exact_duplicate_rows_removed"] == 3
    assert obs["rows_reported"] - obs["exact_duplicate_rows_removed"] == obs["records"] == len(store.load().records) == 6


def test_no_duplicates_means_a_count_of_zero_and_the_same_number_of_records(tmp_path) -> None:
    outcome, store, _ = run(tmp_path, tt(*(timetable_row(D, period=str(n)) for n in range(1, 8))))
    assert outcome.observations["exact_duplicate_rows_removed"] == 0
    assert outcome.observations["rows_reported"] == outcome.observations["records"] == len(store.load().records) == 7


# ------------------ an empty snapshot keeps what the lookup needs to judge a date later (PR-2)

SNAPSHOT_KEYS = sorted(
    ["schema_version", "dataset", "school", "window", "created_at", "last_success_at", "last_changed_at",
     "content_sha256", "records"]
)


def test_an_empty_snapshot_has_the_same_shape_as_one_with_records(tmp_path) -> None:
    _, with_records, _ = run(tmp_path / "full", tt(timetable_row(D)))
    _, empty, _ = run(tmp_path / "empty", EMPTY)
    def keys(store) -> list[str]:
        return sorted(json.loads(store.snapshot_path.read_text(encoding="utf-8")))

    assert keys(empty) == keys(with_records) == SNAPSHOT_KEYS


def test_a_first_empty_snapshot_keeps_the_window_school_and_times(tmp_path) -> None:
    from dask.structured_lookup.snapshot import content_hash

    _, store, _ = run(tmp_path, EMPTY)
    document = json.loads(store.snapshot_path.read_text(encoding="utf-8"))
    assert document["schema_version"] == 1 and document["dataset"] == "timetable" and document["records"] == []
    assert document["school"] == {"atpt_code": "G10", "school_code": "7430310"}
    assert document["window"] == {"from": "2026-11-04", "to": "2026-12-16"}
    assert document["created_at"] == document["last_success_at"] == document["last_changed_at"] == T0.isoformat()
    assert document["content_sha256"] == content_hash(())
    snap = store.load()  # reads back, and the hash check passes
    assert (snap.atpt_code, snap.school_code, snap.window_from, snap.window_to) == ("G10", "7430310", dt.date(2026, 11, 4), dt.date(2026, 12, 16))


def test_an_empty_snapshot_that_replaces_data_keeps_the_lineage_and_moves_the_times(tmp_path) -> None:
    run(tmp_path, tt(timetable_row(D)))
    later = T0 + dt.timedelta(days=30)
    _, store, _ = run(tmp_path, EMPTY, now=later)
    snap = store.load()
    assert snap.created_at == T0                 # the first snapshot of this lineage is not rewritten
    assert snap.last_success_at == later         # freshness is judged on this
    assert snap.last_changed_at == later         # the content did change (to nothing)
    assert (snap.window_from, snap.window_to) == timetable_window(later.date())
    assert (snap.atpt_code, snap.school_code) == ("G10", "7430310") and snap.records == () and snap.latest_record_date is None
    assert store.load_status()["last_outcome"] == "UPDATED" and store.load_status()["last_error"] is None


def test_a_repeated_empty_answer_in_the_same_window_is_unchanged_and_only_freshness_moves(tmp_path) -> None:
    run(tmp_path, EMPTY)
    _, store, _ = run(tmp_path, EMPTY, now=T0 + dt.timedelta(hours=12))
    snap = store.load()
    assert snap.created_at == snap.last_changed_at == T0 and snap.last_success_at == T0 + dt.timedelta(hours=12)


def test_an_empty_snapshot_says_nothing_about_any_date(tmp_path) -> None:
    """The date-by-date judgement is the lookup's. The snapshot holds the window and no record: no status
    word, no 'published through', no per-date field a reader could mistake for a verdict."""
    _, store, _ = run(tmp_path, EMPTY)
    document = json.loads(store.snapshot_path.read_text(encoding="utf-8"))
    assert sorted(document) == SNAPSHOT_KEYS
    assert store.load().latest_record_date is None
