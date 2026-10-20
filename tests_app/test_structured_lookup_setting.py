"""`Settings.structured_lookup_*` / `DASK_STRUCTURED_LOOKUP_*` — R3: default off; on needs its own paths.

The flag turns on the structured meal path (`dask.application.structured_meal`). It has no
defaults for the cache directory or the school name: a deployment states both, so that it never
serves a school name or a cache nobody confirmed. Off, nothing else is read or required.
"""

from __future__ import annotations

import pytest

from dask.composition_root import Settings, load_settings

ENV = {
    "DASK_STRUCTURED_LOOKUP_ENABLED": "true",
    "DASK_STRUCTURED_LOOKUP_CACHE_DIR": "/var/lib/dask/neis-cache",
    "DASK_STRUCTURED_LOOKUP_SCHOOL_NAME": "대덕소프트웨어마이스터고등학교",
}


def test_the_default_is_off_everywhere() -> None:
    for settings in (Settings(), load_settings({})):
        assert settings.structured_lookup_enabled is False
        assert settings.structured_lookup_cache_dir is None
        assert settings.structured_lookup_school_name is None


@pytest.mark.parametrize("raw", ["false", "FALSE", " false ", "0"])
def test_explicitly_off_is_accepted(raw: str) -> None:
    assert load_settings({"DASK_STRUCTURED_LOOKUP_ENABLED": raw}).structured_lookup_enabled is False


@pytest.mark.parametrize("raw", ["true", "TRUE", "1"])
def test_on_is_accepted_with_a_cache_directory_and_a_school_name(raw: str) -> None:
    settings = load_settings({**ENV, "DASK_STRUCTURED_LOOKUP_ENABLED": raw})
    assert settings.structured_lookup_enabled is True
    assert settings.structured_lookup_cache_dir == "/var/lib/dask/neis-cache"
    assert settings.structured_lookup_school_name == "대덕소프트웨어마이스터고등학교"


@pytest.mark.parametrize("missing", ["DASK_STRUCTURED_LOOKUP_CACHE_DIR", "DASK_STRUCTURED_LOOKUP_SCHOOL_NAME"])
def test_on_without_a_required_setting_is_refused(missing: str) -> None:
    env = {k: v for k, v in ENV.items() if k != missing}
    with pytest.raises(ValueError, match="requires structured_lookup_cache_dir and"):
        load_settings(env)


def test_on_with_nothing_else_is_refused_for_settings_built_in_code_too() -> None:
    with pytest.raises(ValueError, match="requires"):
        Settings(structured_lookup_enabled=True)


@pytest.mark.parametrize("cache_dir", ["relative/dir", "./neis", "~/neis"])
def test_a_relative_cache_directory_is_refused(cache_dir: str) -> None:
    with pytest.raises(ValueError, match="absolute path"):
        load_settings({**ENV, "DASK_STRUCTURED_LOOKUP_CACHE_DIR": cache_dir})


@pytest.mark.parametrize("name", [" 학교", "학교 ", "가" * 201])
def test_a_malformed_school_name_is_refused(name: str) -> None:
    with pytest.raises(ValueError, match="school_name"):
        load_settings({**ENV, "DASK_STRUCTURED_LOOKUP_SCHOOL_NAME": name})


def test_a_blank_value_is_not_a_decision() -> None:
    """An explicitly empty variable means unset, so it cannot satisfy the requirement."""
    with pytest.raises(ValueError, match="requires"):
        load_settings({**ENV, "DASK_STRUCTURED_LOOKUP_SCHOOL_NAME": ""})
    with pytest.raises(ValueError, match="non-empty"):
        Settings(structured_lookup_school_name="  ")


@pytest.mark.parametrize("raw", ["yes", "on", "", "maybe"])
def test_a_malformed_flag_is_refused_like_every_other_flag(raw: str) -> None:
    with pytest.raises(ValueError, match="DASK_STRUCTURED_LOOKUP_ENABLED must be true or false"):
        load_settings({"DASK_STRUCTURED_LOOKUP_ENABLED": raw})


def test_the_paths_do_not_matter_while_the_flag_is_off() -> None:
    settings = load_settings({k: v for k, v in ENV.items() if k != "DASK_STRUCTURED_LOOKUP_ENABLED"})
    assert settings.structured_lookup_enabled is False and settings.structured_lookup_cache_dir is not None


def test_the_refresh_key_is_not_a_setting_of_the_service() -> None:
    """The request path never reads NEIS_API_KEY: it is not part of Settings at all."""
    import dataclasses

    settings = load_settings({**ENV, "NEIS_API_KEY": "sentinel-key-value", "DASK_NEIS_API_KEY": "sentinel-key-value"})
    assert "sentinel-key-value" not in repr(settings)
    assert not [f.name for f in dataclasses.fields(settings) if "neis" in f.name or "api_key" in f.name]
