"""The lookup only reads, reads once, and reads one snapshot — even while the refresh replaces it.

  * it writes nothing and builds no NEIS client (checked by behaviour and by what the module imports and calls);
  * one call reads the snapshot once, however many days it covers, and nothing it returns comes from another read;
  * a snapshot replaced in the middle of a call, or all the time by a writer thread, is seen whole — the old one
    or the new one — and every field of a result belongs to the same snapshot;
  * one lookup object can be shared by many threads.
"""

from __future__ import annotations

import ast
import dataclasses
import datetime as dt
import hashlib
import inspect
import threading
import time

import pytest

from dask.structured_lookup import (
    TIMETABLE,
    JsonSnapshotStore,
    TimetableLookup,
    TimetableStatus,
)
from dask.structured_lookup import timetable_lookup as module
from tests_app.neis_support import ok
from tests_app.timetable_lookup_support import (
    T0,
    collect,
    d,
    lookup,
    make_store,
    school_days,
    timetable_rows,
)

ST = TimetableStatus
H = dt.timedelta(hours=1)


def tagged(tag: str, **kw):
    return timetable_rows(subject=lambda g, c, day, p: f"{tag} {g}-{c} {day:%m%d} P{p}", **kw)


def fingerprint(directory) -> dict:
    return {
        p.name: (hashlib.sha256(p.read_bytes()).hexdigest(), p.stat().st_mtime_ns, p.stat().st_ino)
        for p in sorted(directory.iterdir())
    }


# ============================================================================================ it only reads


def test_lookups_write_nothing(tmp_path) -> None:
    store = make_store(tmp_path)
    before = fingerprint(tmp_path)
    look = lookup(store)
    look.for_date(d(11, 12), 2, "1")
    look.for_range(d(11, 4), d(12, 4), 2, "1")
    look.for_date(d(11, 12), 2, "9")        # not found
    look.for_date(d(11, 1), 2, "1")         # out of window
    look.today(2, "1"), look.tomorrow(2, "1"), look.this_week(2, "1"), look.week_of(d(11, 30), 3, "1")
    assert fingerprint(tmp_path) == before and sorted(before) == ["timetable.json", "timetable.status.json"]


def test_a_lookup_of_a_missing_snapshot_creates_nothing(tmp_path) -> None:
    store = JsonSnapshotStore(tmp_path, TIMETABLE)
    assert lookup(store).for_date(d(11, 12), 2, "1").status is ST.CACHE_UNAVAILABLE
    assert list(tmp_path.iterdir()) == []


def test_no_neis_client_is_built_and_no_request_is_made(tmp_path, monkeypatch) -> None:
    from dask.structured_lookup import neis_client

    store = make_store(tmp_path)

    def forbidden(*_a, **_k):
        raise AssertionError("a lookup must not build or use a NEIS client")

    monkeypatch.setattr(neis_client.NeisClient, "__init__", forbidden)
    monkeypatch.setattr(neis_client, "urllib_transport", forbidden)
    monkeypatch.delenv("NEIS_API_KEY", raising=False)
    result = lookup(store).for_range(d(11, 9), d(11, 15), 2, "1")
    assert result.status is ST.OK


def test_the_module_imports_and_calls_nothing_that_writes_or_reaches_out() -> None:
    tree = ast.parse(inspect.getsource(module))
    imported = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            imported |= {alias.name.split(".")[0] for alias in node.names}
        elif isinstance(node, ast.ImportFrom):
            imported.add((node.module or "").split(".")[0])
            imported |= {f"{node.module}.{alias.name}" for alias in node.names}
    assert not imported & {"os", "shutil", "tempfile", "urllib", "http", "socket", "subprocess", "requests"}
    assert not [name for name in imported if "neis_client" in name or "NeisClient" in name or "neis_parsing" in name]
    called = {n.attr for n in ast.walk(tree) if isinstance(n, ast.Attribute)} | {
        n.id for n in ast.walk(tree) if isinstance(n, ast.Name)
    }
    assert not called & {
        "save", "save_status", "_atomic_write", "write_text", "write_bytes", "unlink", "rename", "replace",
        "mkdir", "open", "refresh", "urlopen",
    }


def test_the_module_does_not_touch_the_older_lookups() -> None:
    source = inspect.getsource(module)
    for name in ("MealLookup", "ScheduleLookup", "DayLookup", "RangeLookup"):
        assert name not in source


# ========================================================================================= it reads once


class CountingStore(JsonSnapshotStore):
    loads = 0
    status_loads = 0

    def load(self):
        type(self).loads += 1
        return super().load()

    def load_status(self):
        type(self).status_loads += 1
        return super().load_status()


@pytest.fixture
def counting(tmp_path):
    make_store(tmp_path)
    CountingStore.loads = CountingStore.status_loads = 0
    return CountingStore(tmp_path, TIMETABLE)


@pytest.mark.parametrize(
    "call",
    [
        lambda look: look.for_date(d(11, 12), 2, "1"),
        lambda look: look.for_range(d(11, 4), d(12, 4), 2, "1"),   # 31 days
        lambda look: look.today(2, "1"),
        lambda look: look.tomorrow(2, "1"),
        lambda look: look.this_week(2, "1"),
        lambda look: look.week_of(d(11, 16), 3, "1"),
        lambda look: look.for_date(d(11, 12), 2, "9"),             # a class that is not there
        lambda look: look.for_date(d(11, 1), 2, "1"),              # a day outside the window
    ],
    ids=["date", "31 days", "today", "tomorrow", "this week", "week of", "no class", "out of window"],
)
def test_one_call_reads_the_snapshot_and_the_status_once(counting, call) -> None:
    call(lookup(counting))
    assert (CountingStore.loads, CountingStore.status_loads) == (1, 1)


def test_a_wrong_argument_is_refused_before_anything_is_read(counting) -> None:
    good = {"first": d(11, 12), "last": d(11, 12), "grade": 2, "class_name": "1"}
    for bad in ({"grade": 0}, {"class_name": " "}, {"last": d(11, 1)}):
        with pytest.raises(ValueError):
            lookup(counting).for_range(**{**good, **bad})
    assert (CountingStore.loads, CountingStore.status_loads) == (0, 0)


def test_every_call_reads_afresh_there_is_no_cache(counting) -> None:
    look = lookup(counting)
    for _ in range(5):
        look.for_date(d(11, 12), 2, "1")
    assert CountingStore.loads == 5


# ============================================================ a snapshot replaced while a call is running


class ReplacingStore(JsonSnapshotStore):
    """Reads the snapshot and, before handing it over, has the refresh replace the file with a newer one — the
    worst moment a replacement can pick."""

    after_load = None

    def load(self):
        snapshot = super().load()
        action, type(self).after_load = type(self).after_load, None
        if action:
            action()
        return snapshot


@pytest.fixture(autouse=True)
def _no_pending_replacement():
    ReplacingStore.after_load = None
    yield
    ReplacingStore.after_load = None


def test_a_snapshot_replaced_during_a_call_does_not_leak_into_that_call(tmp_path) -> None:
    make_store(tmp_path, tagged("OLD"), now=T0)
    new_rows = tagged("NEW", days=school_days(d(11, 4), d(12, 12)))
    ReplacingStore.after_load = lambda: collect(tmp_path, ok("hisTimetable", new_rows), now=T0 + H)
    store = ReplacingStore(tmp_path, TIMETABLE)

    during = lookup(store, T0 + 2 * H).for_range(d(11, 9), d(11, 15), 2, "1")
    assert during.status is ST.OK
    assert {r.subject.split()[0] for day in during.days for r in day.entries} == {"OLD"}
    assert during.cache.last_success_at == T0 and during.registered_through == d(12, 5)
    assert during.registered_from == d(11, 4) and during.cache.published_through == d(12, 5)

    after = lookup(store, T0 + 2 * H).for_range(d(11, 9), d(11, 15), 2, "1")
    assert {r.subject.split()[0] for day in after.days for r in day.entries} == {"NEW"}
    assert after.cache.last_success_at == T0 + H and after.registered_through == d(12, 12)


def test_a_snapshot_replaced_by_a_damaged_file_during_a_call_still_answers_that_call(tmp_path) -> None:
    store0 = make_store(tmp_path, tagged("OLD"))
    ReplacingStore.after_load = lambda: store0.snapshot_path.write_text("{ damaged", encoding="utf-8")
    store = ReplacingStore(tmp_path, TIMETABLE)
    assert lookup(store).for_date(d(11, 12), 2, "1").status is ST.OK            # the snapshot it had read
    assert lookup(store).for_date(d(11, 12), 2, "1").status is ST.CACHE_UNAVAILABLE  # the next call sees the damage


# ====================================================================== a writer replacing it all the time


def test_readers_see_the_old_snapshot_or_the_new_one_whole_while_a_writer_replaces_it(tmp_path) -> None:
    old = make_store(tmp_path / "old", tagged("OLD"), now=T0).load()
    new = make_store(tmp_path / "new", tagged("NEW", days=school_days(d(11, 4), d(12, 12))), now=T0 + H).load()
    live = JsonSnapshotStore(tmp_path / "live", TIMETABLE)
    live.save(old)
    expected = {"OLD": (T0, d(12, 5)), "NEW": (T0 + H, d(12, 12))}

    look = TimetableLookup(live, clock=lambda: T0 + 3 * H)
    stop = threading.Event()
    problems: list[str] = []
    seen: dict[str, int] = {"OLD": 0, "NEW": 0}
    lock = threading.Lock()

    def writer() -> None:
        flip = False
        while not stop.is_set():
            live.save(new if flip else old)
            flip = not flip

    def reader() -> None:
        while not stop.is_set():
            result = look.for_range(d(11, 9), d(11, 15), 2, "1")
            if result.status is not ST.OK:
                problems.append(f"status {result.status}")
                continue
            tags = {r.subject.split()[0] for day in result.days for r in day.entries}
            if len(tags) != 1:
                problems.append(f"mixed {tags}")
                continue
            [tag] = tags
            if (result.cache.last_success_at, result.registered_through) != expected[tag]:
                problems.append(f"{tag} with the other snapshot's times")
            if [day.status.value for day in result.days] != ["OK"] * 6 + ["NO_DATA"]:
                problems.append("statuses")
            with lock:
                seen[tag] += 1

    threads = [threading.Thread(target=writer)] + [threading.Thread(target=reader) for _ in range(4)]
    for t in threads:
        t.start()
    time.sleep(1.5)
    stop.set()
    for t in threads:
        t.join()
    assert problems == [], problems[:5]
    assert sum(seen.values()) >= 20  # the readers really ran


def test_one_lookup_object_can_be_shared_by_many_threads(tmp_path) -> None:
    store = make_store(tmp_path)
    look = lookup(store)
    expected = look.for_range(d(11, 9), d(11, 15), 2, "1")
    results: list = []

    def work() -> None:
        for _ in range(20):
            results.append(look.for_range(d(11, 9), d(11, 15), 2, "1"))

    threads = [threading.Thread(target=work) for _ in range(8)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert len(results) == 160 and all(r == expected for r in results)


# ======================================================================================== what it returns


def test_a_result_cannot_be_changed_by_its_reader(tmp_path) -> None:
    result = lookup(make_store(tmp_path)).for_range(d(11, 9), d(11, 10), 2, "1")
    with pytest.raises(dataclasses.FrozenInstanceError):
        result.status = ST.STALE_REFUSED  # type: ignore[misc]
    with pytest.raises(dataclasses.FrozenInstanceError):
        result.days[0].status = None  # type: ignore[misc]
    assert isinstance(result.days, tuple) and isinstance(result.days[0].entries, tuple)
    assert isinstance(result.known_classes, tuple) and isinstance(result.matched_class_names, tuple)


def test_two_results_for_the_same_question_are_equal(tmp_path) -> None:
    look = lookup(make_store(tmp_path))
    assert look.for_range(d(11, 9), d(11, 15), 2, "1") == look.for_range(d(11, 9), d(11, 15), 2, "1")


def test_a_second_snapshot_of_other_content_gives_other_results_at_once(tmp_path) -> None:
    """No cache: the very next call sees a replacement."""
    store = make_store(tmp_path, tagged("OLD"))
    look = lookup(store, T0 + 2 * H)
    assert look.for_date(d(11, 12), 2, "1").days[0].entries[0].subject.startswith("OLD")
    collect(tmp_path, ok("hisTimetable", tagged("NEW")), now=T0 + H)
    assert look.for_date(d(11, 12), 2, "1").days[0].entries[0].subject.startswith("NEW")
