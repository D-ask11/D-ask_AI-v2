"""Snapshot cache and refresh: replace only on success, keep the old data on failure."""

from __future__ import annotations

import datetime as dt
import json
import os

import pytest

from dask.structured_lookup import (
    MEALS,
    SCHEDULE,
    JsonSnapshotStore,
    NeisClient,
    RefreshStatus,
    SnapshotCorruptError,
    academic_year_window,
    refresh,
)
from tests_app.neis_support import (
    KEY,
    SEOUL,
    FakeTransport,
    config,
    meal_row,
    ok,
    result_only,
    schedule_row,
    timeout_error,
)

WINDOW = (dt.date(2026, 3, 1), dt.date(2027, 2, 28))
T0 = dt.datetime(2026, 10, 19, 6, 0, tzinfo=SEOUL)
T1 = T0 + dt.timedelta(days=1)
T2 = T0 + dt.timedelta(days=2)


def run(tmp_path, answer, now, spec=MEALS, **kw):
    transport = FakeTransport(answer)
    client = NeisClient(config(), transport=transport, sleep=lambda _s: None)
    store = JsonSnapshotStore(tmp_path, spec)
    return refresh(client, store, spec, window=WINDOW, now=now, **kw), store, transport


def meals(*days: str, load: str = "20261019") -> bytes:
    return ok("mealServiceDietInfo", [meal_row(d, load=load) for d in days])


def test_a_successful_refresh_creates_the_snapshot(tmp_path) -> None:
    outcome, store, transport = run(tmp_path, meals("20261019", "20261020"), T0)
    assert outcome.status is RefreshStatus.UPDATED and outcome.record_count == 2
    assert outcome.added == 2 and outcome.removed == 0
    snap = store.load()
    assert snap.created_at == snap.last_success_at == snap.last_changed_at == T0
    assert (snap.window_from, snap.window_to) == WINDOW
    assert "MLSV_FROM_YMD=20260301" in transport.urls[0] and "MLSV_TO_YMD=20270228" in transport.urls[0]
    assert store.load_status()["last_outcome"] == "UPDATED"


def test_an_unchanged_refresh_moves_only_the_success_time(tmp_path) -> None:
    run(tmp_path, meals("20261019"), T0)
    outcome, store, _ = run(tmp_path, meals("20261019"), T1)
    assert outcome.status is RefreshStatus.UNCHANGED
    snap = store.load()
    assert snap.created_at == T0 and snap.last_changed_at == T0 and snap.last_success_at == T1


def test_a_changed_refresh_keeps_created_at_and_reports_the_difference(tmp_path) -> None:
    run(tmp_path, meals("20261019", "20261020"), T0)
    changed = ok(
        "mealServiceDietInfo",
        [meal_row("20261019", dishes="새밥 (1)"), meal_row("20261021")],
    )
    outcome, store, _ = run(tmp_path, changed, T1)
    assert outcome.status is RefreshStatus.UPDATED
    assert (outcome.added, outcome.removed, outcome.modified) == (1, 1, 1)
    assert set(outcome.changed_examples) == {
        "+ 2026-10-21 중식",
        "- 2026-10-20 중식",
        "~ 2026-10-19 중식",
    }
    snap = store.load()
    assert snap.created_at == T0 and snap.last_changed_at == snap.last_success_at == T1


def test_a_new_neis_load_date_alone_is_not_a_change(tmp_path) -> None:
    """SchoolSchedule stamps every row with the day it was loaded; that is not an edit."""
    rows = [schedule_row("20261019", "신입생 원서접수", load="20261019")]
    run(tmp_path, ok("SchoolSchedule", rows), T0, SCHEDULE)
    later = [schedule_row("20261019", "신입생 원서접수", load="20261020")]
    outcome, store, _ = run(tmp_path, ok("SchoolSchedule", later), T1, SCHEDULE)
    assert outcome.status is RefreshStatus.UNCHANGED
    assert store.load().last_changed_at == T0


@pytest.mark.parametrize(
    "failure",
    [
        timeout_error(),
        result_only("ERROR-500", "server error"),
        b"not json",
        ok("mealServiceDietInfo", [meal_row("20261019", school="9999999")]),  # wrong school
        ok("mealServiceDietInfo", [meal_row("2026101X")]),  # bad date
    ],
)
def test_a_failed_refresh_leaves_the_previous_snapshot_byte_identical(tmp_path, failure) -> None:
    _, store, _ = run(tmp_path, meals("20261019"), T0)
    before = store.snapshot_path.read_bytes()
    outcome, _, _ = run(tmp_path, failure, T1)
    assert outcome.status is RefreshStatus.FAILED and outcome.error_code
    assert store.snapshot_path.read_bytes() == before
    status = store.load_status()
    assert status["last_outcome"] == "FAILED" and status["last_attempt_at"] == T1.isoformat()
    assert store.load().last_success_at == T0  # the last *success* did not move


def test_a_later_success_clears_the_recorded_failure(tmp_path) -> None:
    _, store, _ = run(tmp_path, meals("20261019"), T0)
    run(tmp_path, timeout_error(), T1)
    run(tmp_path, meals("20261019"), T2)
    assert store.load_status()["last_error"] is None


def test_an_empty_answer_does_not_wipe_a_non_empty_snapshot(tmp_path) -> None:
    _, store, _ = run(tmp_path, meals("20261019"), T0)
    before = store.snapshot_path.read_bytes()
    outcome, _, _ = run(tmp_path, result_only("INFO-200"), T1)
    assert outcome.status is RefreshStatus.FAILED
    assert outcome.error_code == "EMPTY_REPLACEMENT_REFUSED"
    assert store.snapshot_path.read_bytes() == before


def test_an_empty_answer_may_replace_when_explicitly_allowed(tmp_path) -> None:
    _, store, _ = run(tmp_path, meals("20261019"), T0)
    outcome, _, _ = run(tmp_path, result_only("INFO-200"), T1, allow_empty=True)
    assert outcome.status is RefreshStatus.UPDATED and store.load().records == ()


def test_a_first_refresh_may_store_an_empty_snapshot(tmp_path) -> None:
    outcome, store, _ = run(tmp_path, result_only("INFO-200"), T0)
    assert outcome.status is RefreshStatus.UPDATED and store.load().records == ()


def test_a_failure_with_no_previous_snapshot_creates_none(tmp_path) -> None:
    outcome, store, _ = run(tmp_path, timeout_error(), T0)
    assert outcome.status is RefreshStatus.FAILED
    assert store.load() is None and not store.snapshot_path.exists()


def test_no_temporary_file_is_left_behind(tmp_path) -> None:
    run(tmp_path, meals("20261019"), T0)
    run(tmp_path, timeout_error(), T1)
    assert sorted(p.name for p in tmp_path.iterdir()) == ["meals.json", "meals.status.json"]


def test_a_write_that_fails_keeps_the_old_snapshot(tmp_path, monkeypatch) -> None:
    _, store, _ = run(tmp_path, meals("20261019"), T0)
    before = store.snapshot_path.read_bytes()

    def broken_replace(src, dst):  # noqa: ANN001
        raise OSError(28, f"disk full {KEY}")

    monkeypatch.setattr(os, "replace", broken_replace)
    outcome, _, _ = run(tmp_path, meals("20261019", "20261020"), T1)
    monkeypatch.undo()
    # A failed write is a recorded FAILED outcome, not an exception; type and errno only.
    assert outcome.status is RefreshStatus.FAILED
    assert outcome.error_code == "SNAPSHOT_WRITE_FAILED"
    assert outcome.error_message == "OSError (errno 28)" and KEY not in outcome.error_message
    assert store.snapshot_path.read_bytes() == before
    assert not [p for p in tmp_path.iterdir() if p.name.endswith(".tmp")]
    assert store.load().last_success_at == T0


def test_a_status_file_that_cannot_be_written_does_not_change_the_outcome(tmp_path, monkeypatch) -> None:
    store = JsonSnapshotStore(tmp_path, MEALS)
    monkeypatch.setattr(store, "save_status", lambda _doc: (_ for _ in ()).throw(PermissionError(13, "no")))
    client = NeisClient(config(), transport=FakeTransport(meals("20261019")), sleep=lambda _s: None)
    outcome = refresh(client, store, MEALS, window=WINDOW, now=T0)
    assert outcome.status is RefreshStatus.UPDATED  # the snapshot was saved
    assert store.load().records


@pytest.mark.parametrize(
    "mutate",
    [
        lambda d: d.update(schema_version=99),
        lambda d: d["records"][0].update(dish_text_raw="tampered"),
        lambda d: d.pop("window"),
        lambda d: d.update(created_at="2026-10-19T06:00:00"),  # no offset
    ],
)
def test_a_corrupt_or_tampered_snapshot_is_detected(tmp_path, mutate) -> None:
    _, store, _ = run(tmp_path, meals("20261019"), T0)
    data = json.loads(store.snapshot_path.read_text(encoding="utf-8"))
    mutate(data)
    store.snapshot_path.write_text(json.dumps(data, ensure_ascii=False), encoding="utf-8")
    with pytest.raises(SnapshotCorruptError):
        store.load()


def test_a_corrupt_snapshot_can_be_replaced_by_a_good_fetch(tmp_path) -> None:
    store = JsonSnapshotStore(tmp_path, MEALS)
    store.snapshot_path.write_text("{broken", encoding="utf-8")
    outcome, store, _ = run(tmp_path, meals("20261019"), T0)
    assert outcome.status is RefreshStatus.UPDATED and store.load().created_at == T0


def test_a_snapshot_of_another_school_is_not_diffed_or_preserved(tmp_path) -> None:
    _, store, _ = run(tmp_path, meals("20261019"), T0)
    data = json.loads(store.snapshot_path.read_text(encoding="utf-8"))
    data["school"]["school_code"] = "1111111"
    store.snapshot_path.write_text(json.dumps(data, ensure_ascii=False), encoding="utf-8")
    outcome, store, _ = run(tmp_path, result_only("INFO-200"), T1)  # nothing to protect
    assert outcome.status is RefreshStatus.UPDATED


def test_the_key_is_never_written_to_the_cache(tmp_path) -> None:
    run(tmp_path, meals("20261019"), T0)
    run(tmp_path, timeout_error(), T1)
    assert all(KEY not in p.read_text(encoding="utf-8") for p in tmp_path.iterdir())


@pytest.mark.parametrize(
    "today,expected",
    [
        (dt.date(2026, 10, 19), (dt.date(2026, 3, 1), dt.date(2027, 2, 28))),
        (dt.date(2027, 1, 5), (dt.date(2026, 3, 1), dt.date(2027, 2, 28))),
        (dt.date(2027, 3, 1), (dt.date(2027, 3, 1), dt.date(2028, 2, 29))),
        (dt.date(2026, 2, 28), (dt.date(2025, 3, 1), dt.date(2026, 2, 28))),
    ],
)
def test_the_academic_year_window(today: dt.date, expected) -> None:
    assert academic_year_window(today) == expected
