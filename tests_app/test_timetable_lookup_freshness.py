"""How old the snapshot is, a collection time that cannot be believed, and a snapshot that cannot be read.

The timetable is held to 24 h (warn) / 72 h (refuse), tighter than meals and schedule. That is this class's own
policy: the shared `FreshnessPolicy` and the meal and schedule lookups keep their defaults.
"""

from __future__ import annotations

import datetime as dt
import inspect
import json
import logging

import pytest

from dask.structured_lookup import (
    TIMETABLE,
    TIMETABLE_FRESHNESS,
    Freshness,
    FreshnessPolicy,
    JsonSnapshotStore,
    MealLookup,
    ScheduleLookup,
    TimetableLookup,
    TimetableStatus,
    UnavailableReason,
)
from dask.structured_lookup.timetable_lookup import MAX_FUTURE_COLLECTION_SKEW
from tests_app.neis_support import timeout_error
from tests_app.timetable_lookup_support import (
    T0,
    WINDOW,
    collect,
    d,
    lookup,
    make_store,
)

ST = TimetableStatus
H = dt.timedelta(hours=1)
S = dt.timedelta(seconds=1)


@pytest.fixture
def store(tmp_path):
    return make_store(tmp_path)  # collected at T0


def at_age(store, age: dt.timedelta, day: dt.date | None = None, grade=2, name="1"):
    return lookup(store, T0 + age).for_date(day or d(11, 12), grade, name)


# ======================================================================================== the policy


def test_the_timetable_policy_is_24_hours_and_72_hours() -> None:
    assert (TIMETABLE_FRESHNESS.warn_after, TIMETABLE_FRESHNESS.refuse_after) == (24 * H, 72 * H)


def test_the_shared_policy_and_the_other_lookups_keep_their_own_defaults() -> None:
    assert (FreshnessPolicy().warn_after, FreshnessPolicy().refuse_after) == (48 * H, dt.timedelta(days=7))
    for lookup_class in (MealLookup, ScheduleLookup):
        assert inspect.signature(lookup_class).parameters["policy"].default == FreshnessPolicy()
    assert inspect.signature(TimetableLookup).parameters["policy"].default is TIMETABLE_FRESHNESS


@pytest.mark.parametrize(
    "age, freshness, served",
    [
        (dt.timedelta(0), Freshness.FRESH, True),
        (23 * H, Freshness.FRESH, True),
        (24 * H, Freshness.FRESH, True),                              # exactly 24 h is still fresh
        (24 * H + S, Freshness.STALE_WARNING, True),
        (48 * H, Freshness.STALE_WARNING, True),
        (72 * H, Freshness.STALE_WARNING, True),                      # exactly 72 h is still served, with the warning
        (72 * H + S, Freshness.STALE_REFUSED, False),
        (10 * 24 * H, Freshness.STALE_REFUSED, False),
    ],
    ids=["0", "23h", "24h", "24h+1s", "48h", "72h", "72h+1s", "10d"],
)
def test_the_freshness_boundaries(store, age, freshness, served) -> None:
    result = at_age(store, age)
    assert result.cache.freshness is freshness
    assert (result.status is ST.OK) is served and bool(result.days) is served
    assert result.stale_warning is (freshness is Freshness.STALE_WARNING)
    assert (result.status is ST.STALE_REFUSED) is (not served)


def test_a_warning_changes_nothing_but_the_flag(store) -> None:
    fresh, warned = at_age(store, 2 * H), at_age(store, 30 * H)
    assert fresh.days == warned.days and fresh.status is warned.status
    assert (fresh.stale_warning, warned.stale_warning) == (False, True)


def test_a_refused_snapshot_returns_nothing_from_it_and_says_when_it_was_collected(store) -> None:
    result = at_age(store, 73 * H)
    assert result.status is ST.STALE_REFUSED and result.days == ()
    assert result.known_classes == () and result.class_match is None and result.matched_class_names == ()
    assert (result.registered_from, result.registered_through) == (None, None)
    assert result.cache.last_success_at == T0 and result.cache.freshness is Freshness.STALE_REFUSED
    assert (result.cache.window_from, result.cache.window_to) == WINDOW


def test_a_refused_snapshot_beats_every_other_answer_and_leaks_no_class_list(store) -> None:
    for day, grade, name in ((d(11, 12), 2, "9"), (d(11, 1), 2, "1"), (d(12, 6), 2, "1"), (d(11, 12), 4, "zzz")):
        result = at_age(store, 73 * H, day, grade, name)
        assert result.status is ST.STALE_REFUSED and result.known_classes == ()


def test_a_policy_can_be_given(store) -> None:
    tight = FreshnessPolicy(warn_after=H, refuse_after=2 * H)
    assert lookup(store, T0 + 90 * 60 * S, policy=tight).for_date(d(11, 12), 2, "1").stale_warning
    assert lookup(store, T0 + 2 * H + S, policy=tight).for_date(d(11, 12), 2, "1").status is ST.STALE_REFUSED


def test_a_successful_unchanged_refresh_makes_the_snapshot_fresh_again(tmp_path) -> None:
    store = make_store(tmp_path)
    assert at_age(store, 80 * H).status is ST.STALE_REFUSED
    collect(tmp_path, _same_answer(), now=T0 + 79 * H)
    assert lookup(store, T0 + 80 * H).for_date(d(11, 12), 2, "1").cache.freshness is Freshness.FRESH


def _same_answer() -> bytes:
    from tests_app.neis_support import ok
    from tests_app.timetable_lookup_support import timetable_rows

    return ok("hisTimetable", timetable_rows())


# ===================================================================== a collection time from the future


@pytest.mark.parametrize(
    "ahead",
    [dt.timedelta(0), 30 * S, 59 * S, 60 * S],
    ids=["now", "30s", "59s", "60s exactly"],
)
def test_a_collection_up_to_60_seconds_ahead_of_the_clock_is_accepted_as_fresh(store, ahead, caplog) -> None:
    with caplog.at_level(logging.WARNING):
        result = at_age(store, -ahead)
    assert result.status is ST.OK and result.cache.freshness is Freshness.FRESH and result.days
    assert result.unavailable_reason is None and not caplog.records


@pytest.mark.parametrize(
    "ahead",
    [60 * S + dt.timedelta(microseconds=1), 61 * S, 5 * 60 * S, 24 * H, 400 * 24 * H],
    ids=["60.000001s", "61s", "5min", "1d", "400d"],
)
def test_a_collection_more_than_60_seconds_ahead_is_not_used(store, ahead, caplog) -> None:
    with caplog.at_level(logging.WARNING, logger="dask.structured_lookup.timetable_lookup"):
        result = at_age(store, -ahead)
    assert result.status is ST.CACHE_UNAVAILABLE and result.unavailable_reason is UnavailableReason.COLLECTED_IN_THE_FUTURE
    assert result.days == () and result.known_classes == () and result.registered_through is None
    assert result.cache.freshness is Freshness.UNAVAILABLE and result.cache.last_success_at is None
    [record] = caplog.records
    assert record.levelno == logging.WARNING and record.seconds_ahead >= 60


def test_the_allowed_skew_is_exactly_60_seconds() -> None:
    assert MAX_FUTURE_COLLECTION_SKEW == dt.timedelta(seconds=60)


def test_a_future_collection_beats_every_other_answer(store) -> None:
    for day, grade, name in ((d(11, 12), 2, "9"), (d(11, 1), 2, "1"), (d(12, 6), 2, "1")):
        assert at_age(store, -61 * S, day, grade, name).status is ST.CACHE_UNAVAILABLE


def test_the_shared_lookups_are_untouched_by_the_future_rule() -> None:
    """The 60-second rule lives in `TimetableLookup`; `FreshnessPolicy.classify` still treats a negative age as fresh."""
    assert FreshnessPolicy().classify(-dt.timedelta(days=3)) is Freshness.FRESH
    assert "seconds=60" not in inspect.getsource(FreshnessPolicy)


# ================================================================================== an unusable snapshot


def _write(store: JsonSnapshotStore, text: str | bytes) -> None:
    path = store.snapshot_path
    path.write_bytes(text if isinstance(text, bytes) else text.encode("utf-8"))


def _edit(store: JsonSnapshotStore, change) -> None:
    document = json.loads(store.snapshot_path.read_text(encoding="utf-8"))
    change(document)
    store.snapshot_path.write_text(json.dumps(document, ensure_ascii=False), encoding="utf-8")


def test_no_snapshot_file_is_cache_unavailable_not_an_error(tmp_path) -> None:
    result = lookup(JsonSnapshotStore(tmp_path, TIMETABLE)).for_date(d(11, 12), 2, "1")
    assert result.status is ST.CACHE_UNAVAILABLE and result.unavailable_reason is UnavailableReason.MISSING
    assert result.days == () and result.cache.freshness is Freshness.UNAVAILABLE


@pytest.mark.parametrize(
    "damage",
    [
        lambda s: _write(s, "{not json"),
        lambda s: _write(s, ""),
        lambda s: _write(s, s.snapshot_path.read_bytes()[:200]),                       # cut short
        lambda s: _write(s, b"\xff\xfe\x00 not utf-8"),
        lambda s: _write(s, "[]"),
        lambda s: _write(s, b"[" * 200000),                                              # nested too deep for the parser
        lambda s: _edit(s, lambda doc: doc["records"][0].update(subject="이름이 바뀐 과목")),  # content no longer matches its hash
        lambda s: _edit(s, lambda doc: doc.update(dataset="meals")),                    # another dataset's file
        lambda s: _edit(s, lambda doc: doc.update(schema_version=2)),
        lambda s: _edit(s, lambda doc: doc.update(last_success_at="2026-11-11T06:00:00")),  # no UTC offset
        lambda s: _edit(s, lambda doc: doc.pop("window")),
        lambda s: _edit(s, lambda doc: doc["records"].append({"date": "2026-11-12"})),
    ],
    ids=["not json", "empty", "truncated", "not utf-8", "wrong shape", "too deep", "tampered subject", "other dataset",
         "schema 2", "naive time", "no window", "incomplete record"],
)
def test_a_snapshot_that_cannot_be_trusted_is_cache_unavailable(store, damage) -> None:
    damage(store)
    result = lookup(store).for_date(d(11, 12), 2, "1")
    assert result.status is ST.CACHE_UNAVAILABLE and result.unavailable_reason is UnavailableReason.CORRUPT
    assert result.days == () and result.cache.freshness is Freshness.UNAVAILABLE


def test_a_snapshot_path_that_is_a_directory_is_cache_unavailable(tmp_path) -> None:
    store = JsonSnapshotStore(tmp_path, TIMETABLE)
    store.snapshot_path.mkdir()
    assert lookup(store).for_date(d(11, 12), 2, "1").status is ST.CACHE_UNAVAILABLE


def test_an_unusable_snapshot_beats_every_other_answer(store) -> None:
    _write(store, "{")
    for day, grade, name in ((d(11, 12), 2, "9"), (d(11, 1), 2, "1"), (d(12, 6), 2, "1")):
        assert lookup(store).for_date(day, grade, name).status is ST.CACHE_UNAVAILABLE


def test_a_lookup_never_raises_for_a_bad_file(store) -> None:
    for text in ("{", "", "null", '{"records": 5}', "\x00" * 10):
        _write(store, text)
        assert lookup(store).for_range(d(11, 9), d(11, 15), 2, "1").status is ST.CACHE_UNAVAILABLE


# ============================================================================ the status file is only a note


def test_a_damaged_status_file_does_not_stop_the_lookup(store) -> None:
    store.status_path.write_text("{garbage", encoding="utf-8")
    result = lookup(store).for_date(d(11, 12), 2, "1")
    assert result.status is ST.OK and result.cache.last_attempt_at is None and result.cache.last_error_code is None


def test_a_missing_status_file_does_not_stop_the_lookup(store) -> None:
    store.status_path.unlink()
    assert lookup(store).for_date(d(11, 12), 2, "1").status is ST.OK


def test_the_last_failed_refresh_is_reported_while_the_old_snapshot_keeps_answering(tmp_path) -> None:
    store = make_store(tmp_path)
    _, outcome = collect(tmp_path, timeout_error(), now=T0 + 6 * H)
    assert outcome.status.value == "FAILED"
    result = lookup(store, T0 + 7 * H).for_date(d(11, 12), 2, "1")
    assert result.status is ST.OK and result.cache.last_success_at == T0
    assert result.cache.last_error_code == "NEIS_TRANSPORT" and result.cache.last_attempt_at == T0 + 6 * H


def test_a_failed_refresh_does_not_extend_the_life_of_the_snapshot(tmp_path) -> None:
    store = make_store(tmp_path)
    collect(tmp_path, timeout_error(), now=T0 + 70 * H)
    assert lookup(store, T0 + 73 * H).for_date(d(11, 12), 2, "1").status is ST.STALE_REFUSED


@pytest.mark.parametrize("payload, error_type", [(b"\xff\xfe\x00 x", "UnicodeDecodeError"), (b"[" * 200000, "RecursionError")])
def test_the_two_errors_the_store_lets_through_are_logged_by_type_only(store, caplog, payload, error_type) -> None:
    _write(store, payload)
    with caplog.at_level(logging.WARNING, logger="dask.structured_lookup.timetable_lookup"):
        result = lookup(store).for_date(d(11, 12), 2, "1")
    assert result.status is ST.CACHE_UNAVAILABLE and result.unavailable_reason is UnavailableReason.CORRUPT
    [record] = caplog.records
    assert record.error_type == error_type and "\xff" not in record.getMessage()


def test_an_error_that_is_a_bug_is_not_swallowed(store, monkeypatch) -> None:
    def boom(self):
        raise TypeError("a bug, not a damaged file")

    monkeypatch.setattr(JsonSnapshotStore, "load", boom)
    with pytest.raises(TypeError):
        lookup(store).for_date(d(11, 12), 2, "1")
