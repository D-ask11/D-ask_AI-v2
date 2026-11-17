"""`Settings.structured_timetable_*` / `DASK_STRUCTURED_TIMETABLE_*` and `build_structured_timetable_service`.

Off by default, and a flag alone is not enough: the lookup path exists only with a verification record that is valid
today, so a typo, a copied flag or an old record cannot publish a timetable. With it off the composite is exactly
what it was before this path existed (meal, schedule, the fixed timetable guidance).
"""

from __future__ import annotations

import datetime as dt
import logging
from pathlib import Path

import pytest

from dask.application.structured_composite import CompositeStructuredService
from dask.application.structured_meal import StructuredMealService
from dask.application.structured_schedule import StructuredScheduleService
from dask.application.structured_timetable import StructuredTimetableService
from dask.application.structured_timetable_lookup import (
    StructuredTimetableLookupService,
)
from dask.composition_root import Settings, load_settings
from dask.composition_root.wiring import (
    build_chat_use_case,
    build_structured_service,
    build_structured_timetable_service,
)
from dask.structured_lookup import NeisClient
from dask.structured_lookup.timetable_verification import KST
from tests_app.structured_timetable_support import (
    ORGANIZATION,
    changed,
    entry_data,
    replace_record,
    verification_data,
    write_record,
)
from tests_app.timetable_lookup_support import T0, make_store, timetable_rows

ENV = {
    "DASK_STRUCTURED_LOOKUP_ENABLED": "true",
    "DASK_STRUCTURED_LOOKUP_CACHE_DIR": "/var/lib/dask/neis-cache",
    "DASK_STRUCTURED_LOOKUP_SCHOOL_NAME": ORGANIZATION,
    "DASK_STRUCTURED_TIMETABLE_ENABLED": "true",
    "DASK_STRUCTURED_TIMETABLE_VERIFICATION_FILE": "/etc/dask/timetable-verification.json",
}


def settings_for(tmp: Path, record_path: Path | None, **over) -> Settings:
    fields = {
        "app_name": "d-ask-test", "environment": "test", "log_level": "WARNING",
        "structured_lookup_enabled": True, "structured_lookup_cache_dir": str(tmp),
        "structured_lookup_school_name": ORGANIZATION, "structured_timetable_enabled": True,
        "structured_timetable_verification_file": None if record_path is None else str(record_path),
    }
    fields.update(over)
    return Settings(**fields)


def fresh_record(store, *, days_ago: int = 1, **over) -> dict:
    """A record verified `days_ago` days before the real today (start-up judges it with the real clock)."""
    verified = (dt.datetime.now(KST).date() - dt.timedelta(days=days_ago)).isoformat()
    data = verification_data(store, verification_id=f"v-{verified.replace('-', '')}-aaaa0001", verified_on=verified, **over)
    data["verifications"][0]["official_source"]["provided_on"] = verified
    return data


# ================================================================== settings


def test_the_default_is_off_everywhere() -> None:
    for settings in (Settings(), load_settings({})):
        assert settings.structured_timetable_enabled is False
        assert settings.structured_timetable_verification_file is None


@pytest.mark.parametrize("raw", ["false", "FALSE", " false ", "0"])
def test_explicitly_off_is_accepted(raw: str) -> None:
    assert load_settings({"DASK_STRUCTURED_TIMETABLE_ENABLED": raw}).structured_timetable_enabled is False


@pytest.mark.parametrize("raw", ["true", "TRUE", "1"])
def test_on_is_accepted_with_the_lookup_flag_and_a_record_path(raw: str) -> None:
    settings = load_settings({**ENV, "DASK_STRUCTURED_TIMETABLE_ENABLED": raw})
    assert settings.structured_timetable_enabled is True
    assert settings.structured_timetable_verification_file == "/etc/dask/timetable-verification.json"


@pytest.mark.parametrize("raw", ["yes", "on", "enabled", "2", ""])
def test_anything_but_true_or_false_is_refused(raw: str) -> None:
    with pytest.raises(ValueError, match="DASK_STRUCTURED_TIMETABLE_ENABLED"):
        load_settings({**ENV, "DASK_STRUCTURED_TIMETABLE_ENABLED": raw})


def test_a_flag_alone_does_not_enable_the_timetable() -> None:
    env = {k: v for k, v in ENV.items() if k != "DASK_STRUCTURED_TIMETABLE_VERIFICATION_FILE"}
    with pytest.raises(ValueError, match="a flag alone does not enable it"):
        load_settings(env)


def test_a_verification_value_that_is_not_a_record_path_does_not_enable_it() -> None:
    """The old idea — a token in the environment — opens nothing: the only key is a path to a real record."""
    env = {**ENV, "DASK_STRUCTURED_TIMETABLE_VERIFICATION_FILE": "approved-2026-11-10"}
    with pytest.raises(ValueError, match="absolute path"):
        load_settings(env)


def test_the_timetable_flag_needs_the_lookup_flag() -> None:
    env = {**ENV, "DASK_STRUCTURED_LOOKUP_ENABLED": "false"}
    with pytest.raises(ValueError, match="requires structured_lookup_enabled"):
        load_settings(env)


def test_the_record_path_must_be_absolute_and_not_blank() -> None:
    with pytest.raises(ValueError, match="absolute"):
        Settings(
            structured_lookup_enabled=True, structured_lookup_cache_dir="/var/lib/dask/neis-cache",
            structured_lookup_school_name=ORGANIZATION, structured_timetable_enabled=True,
            structured_timetable_verification_file="relative/record.json",
        )
    with pytest.raises(ValueError, match="non-empty"):
        Settings(structured_timetable_verification_file="  ")


def test_a_record_path_with_the_flag_off_is_allowed_and_ignored() -> None:
    """So a rollback is 'turn the flag off', not 'also remove the path'."""
    settings = load_settings({**ENV, "DASK_STRUCTURED_TIMETABLE_ENABLED": "false"})
    assert settings.structured_timetable_enabled is False
    assert settings.structured_timetable_verification_file == "/etc/dask/timetable-verification.json"


def test_an_explicitly_empty_path_clears_an_inherited_one() -> None:
    env = {**ENV, "DASK_STRUCTURED_TIMETABLE_ENABLED": "false", "DASK_STRUCTURED_TIMETABLE_VERIFICATION_FILE": ""}
    assert load_settings(env).structured_timetable_verification_file is None


# ================================================================== the builder


def test_off_builds_no_lookup_path(tmp_path: Path) -> None:
    assert build_structured_timetable_service(Settings()) is None
    settings = settings_for(tmp_path, None, structured_timetable_enabled=False)
    assert build_structured_timetable_service(settings) is None


def test_a_valid_record_builds_the_lookup_path(tmp_path: Path) -> None:
    store = make_store(tmp_path)
    path = write_record(tmp_path, fresh_record(store))
    service = build_structured_timetable_service(settings_for(tmp_path, path))
    assert isinstance(service, StructuredTimetableLookupService)


def test_on_the_composite_holds_exactly_one_timetable_path_and_it_is_the_lookup(tmp_path: Path) -> None:
    store = make_store(tmp_path)
    path = write_record(tmp_path, fresh_record(store))
    composite = build_structured_service(settings_for(tmp_path, path))
    assert isinstance(composite, CompositeStructuredService)
    assert [type(p) for p in composite._paths] == [
        StructuredMealService, StructuredScheduleService, StructuredTimetableLookupService,
    ]


def test_off_the_composite_is_exactly_what_it_was(tmp_path: Path) -> None:
    settings = settings_for(tmp_path, None, structured_timetable_enabled=False)
    composite = build_structured_service(settings)
    assert [type(p) for p in composite._paths] == [StructuredMealService, StructuredScheduleService, StructuredTimetableService]


def test_the_default_leaves_the_chat_use_case_as_it_always_was(tmp_path: Path, conversations) -> None:
    settings = Settings(app_name="d-ask-test", environment="test", log_level="WARNING")
    assert build_chat_use_case(conversations, None, settings=settings)._structured is None


def test_a_record_path_with_the_flag_off_is_never_opened(tmp_path: Path) -> None:
    settings = settings_for(tmp_path, tmp_path / "does-not-exist.json", structured_timetable_enabled=False)
    assert isinstance(build_structured_service(settings)._paths[-1], StructuredTimetableService)


# ------------------------------------------------------------------ a record that stops start-up


def test_a_missing_record_stops_start_up(tmp_path: Path) -> None:
    with pytest.raises(ValueError, match="DASK_STRUCTURED_TIMETABLE_VERIFICATION_FILE is not usable"):
        build_structured_timetable_service(settings_for(tmp_path, tmp_path / "nothing.json"))


@pytest.mark.parametrize("junk", ["approved", {}, {"result": "PASS"}, [], None], ids=["string", "empty", "partial", "list", "null"])
def test_a_record_that_is_not_complete_stops_start_up(tmp_path: Path, junk) -> None:
    path = write_record(tmp_path, junk)
    with pytest.raises(ValueError, match="is not usable"):
        build_structured_timetable_service(settings_for(tmp_path, path))


def test_a_record_with_an_unexplained_difference_stops_start_up(tmp_path: Path) -> None:
    store = make_store(tmp_path)
    path = write_record(tmp_path, changed(fresh_record(store), "verifications.0.comparison.unexplained_mismatches", 3))
    with pytest.raises(ValueError, match="unexplained_mismatches"):
        build_structured_timetable_service(settings_for(tmp_path, path))


def test_a_record_with_no_usable_verification_stops_start_up_at_exactly_ninety_days(tmp_path: Path) -> None:
    store = make_store(tmp_path)
    ok = write_record(tmp_path, fresh_record(store, days_ago=89), "ok.json")
    assert build_structured_timetable_service(settings_for(tmp_path, ok)) is not None
    old = write_record(tmp_path, fresh_record(store, days_ago=90), "old.json")
    with pytest.raises(ValueError, match="EXPIRED"):
        build_structured_timetable_service(settings_for(tmp_path, old))


def test_one_usable_verification_is_enough_to_start_whatever_else_the_ledger_holds(tmp_path: Path) -> None:
    store = make_store(tmp_path)
    today = dt.datetime.now(KST).date()
    stamps = [today - dt.timedelta(days=200), today - dt.timedelta(days=1), today + dt.timedelta(days=9)]
    entries = []
    for number, day in enumerate(stamps):
        entry = entry_data(store, verification_id=f"v-{day:%Y%m%d}-aaaa000{number}", verified_on=day.isoformat())
        entry["official_source"]["provided_on"] = day.isoformat()
        entries.append(entry)
    path = write_record(tmp_path, verification_data(None, *entries))
    assert build_structured_timetable_service(settings_for(tmp_path, path)) is not None


def test_a_record_dated_in_the_future_stops_start_up(tmp_path: Path) -> None:
    store = make_store(tmp_path)
    path = write_record(tmp_path, fresh_record(store, days_ago=-5))
    with pytest.raises(ValueError, match="DATED_IN_THE_FUTURE"):
        build_structured_timetable_service(settings_for(tmp_path, path))


def test_a_record_made_for_another_school_stops_start_up(tmp_path: Path) -> None:
    store = make_store(tmp_path)
    path = write_record(tmp_path, changed(fresh_record(store), "school.school_code", "9999999"))
    with pytest.raises(ValueError, match="another school"):
        build_structured_timetable_service(settings_for(tmp_path, path))


def test_a_cache_directory_that_does_not_exist_stops_start_up(tmp_path: Path) -> None:
    store = make_store(tmp_path / "real")
    path = write_record(tmp_path, fresh_record(store))
    with pytest.raises(ValueError, match="not an existing directory"):
        build_structured_timetable_service(settings_for(tmp_path / "missing", path))


# ------------------------------------------------------------------ a snapshot that may not be there yet


def test_a_missing_snapshot_does_not_stop_start_up(tmp_path: Path) -> None:
    """The record names a lineage; the file may not exist yet (collection not started). Requests then fail as a
    System Failure while meals and the schedule keep answering."""
    store = make_store(tmp_path / "elsewhere")
    path = write_record(tmp_path, fresh_record(store))
    assert build_structured_timetable_service(settings_for(tmp_path, path)) is not None


def test_a_corrupt_snapshot_does_not_stop_start_up(tmp_path: Path) -> None:
    store = make_store(tmp_path)
    path = write_record(tmp_path, fresh_record(store))
    (tmp_path / "timetable.json").write_bytes(b"\xff\xfe not json")
    assert build_structured_timetable_service(settings_for(tmp_path, path)) is not None


def test_a_snapshot_that_has_moved_on_since_the_verification_starts_without_comment(tmp_path: Path, caplog) -> None:
    """Start-up compares nothing about days: what a request may serve is decided per day, per request."""
    store = make_store(tmp_path)
    path = write_record(tmp_path, fresh_record(store))
    make_store(tmp_path, timetable_rows(subject=lambda g, c, d, p: "바뀐 과목"), now=T0 + dt.timedelta(hours=1))
    with caplog.at_level(logging.WARNING, logger="dask.composition_root.wiring"):
        assert build_structured_timetable_service(settings_for(tmp_path, path)) is not None
    assert not caplog.records


def test_start_up_logs_counts_and_a_date_but_no_name_or_text_from_the_record(tmp_path: Path, caplog) -> None:
    store = make_store(tmp_path)
    path = write_record(tmp_path, fresh_record(store))
    with caplog.at_level(logging.INFO, logger="dask.composition_root.wiring"):
        build_structured_timetable_service(settings_for(tmp_path, path))
    text = " ".join(f"{r.getMessage()} {r.__dict__}" for r in caplog.records)
    assert "structured timetable lookup enabled" in text and "'verified_days': 36" in text
    for private in ("기술 담당", "데이터 담당", "교무부", "학교가 제공한"):
        assert private not in text


def test_building_the_path_needs_no_neis_client_and_no_key(tmp_path: Path, monkeypatch) -> None:
    store = make_store(tmp_path)  # the snapshot is made by the refresh job, which does use the client
    path = write_record(tmp_path, fresh_record(store))

    def forbidden(*_a, **_k):
        raise AssertionError("the request path must not build or use a NEIS client")

    monkeypatch.setattr(NeisClient, "__init__", forbidden)
    monkeypatch.delenv("NEIS_API_KEY", raising=False)
    assert build_structured_timetable_service(settings_for(tmp_path, path)) is not None


# ------------------------------------------------------------------ the record is read again after start-up


def test_the_built_path_reads_the_record_again_when_the_file_is_replaced(tmp_path: Path) -> None:
    store = make_store(tmp_path)
    path = write_record(tmp_path, fresh_record(store))
    service = build_structured_timetable_service(settings_for(tmp_path, path))
    assert service is not None
    first = service._gate.view().record
    assert first is not None and len(first.entries) == 1
    other = fresh_record(store, days_ago=2)
    other["verifications"][0]["cells"] = other["verifications"][0]["cells"][:1]
    other["verifications"][0]["comparison"]["cells_compared"] = 1
    replace_record(path, other)  # the tool's way: a new file renamed over the old one
    second = service._gate.view().record
    assert second is not None and len(second.entries[0].cells) == 1


def test_a_record_that_breaks_after_start_up_closes_the_path_but_does_not_stop_the_process(tmp_path: Path) -> None:
    store = make_store(tmp_path)
    path = write_record(tmp_path, fresh_record(store))
    service = build_structured_timetable_service(settings_for(tmp_path, path))
    path.write_text("not json", encoding="utf-8")
    assert service._gate.view().record is None
