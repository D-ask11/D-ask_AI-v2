"""Settings boundary — NFR-M02 / NFR-S04."""

from __future__ import annotations

import pytest

from dask.composition_root import Settings, load_settings


def test_defaults_are_usable_without_any_environment() -> None:
    settings = load_settings({})
    assert settings.app_name == "d-ask"
    assert settings.environment == "local"
    assert settings.log_level == "INFO"
    assert settings.log_format == "json"


def test_environment_overrides_are_read_with_the_dask_prefix() -> None:
    settings = load_settings(
        {"DASK_ENVIRONMENT": "staging", "DASK_LOG_LEVEL": "debug", "DASK_LOG_FORMAT": "TEXT"}
    )
    assert settings.environment == "staging"
    assert settings.log_level == "DEBUG"
    assert settings.log_format == "text"


def test_invalid_values_fail_at_load_time() -> None:
    with pytest.raises(ValueError):
        load_settings({"DASK_LOG_LEVEL": "LOUD"})
    with pytest.raises(ValueError):
        load_settings({"DASK_LOG_FORMAT": "xml"})


def test_no_undecided_technology_default_is_smuggled_in() -> None:
    # Guards the M2-1 open decisions: embedding baseline, generation
    # provider/model, top_k, prompt version and the relational database are all
    # still OPEN, so Settings must not quietly adopt one.
    forbidden = {
        "embedding_model",
        "embedding_provider",
        "generation_model",
        "llm_provider",
        "top_k",
        "prompt_version",
        "database_url",
        "vector_store",
    }
    assert not forbidden & set(Settings.__dataclass_fields__)
