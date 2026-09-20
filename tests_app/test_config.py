"""Settings boundary — NFR-M02 / NFR-S04."""

from __future__ import annotations

import pytest

from dask.composition_root import (
    DEFAULT_EMBEDDING_CANDIDATE_ID,
    DEFAULT_PARSE_TIMEOUT_SECONDS,
    DEFAULT_RETRIEVAL_TOP_K,
    Settings,
    load_settings,
)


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


def test_the_m2_3_provisional_baselines_have_defaults() -> None:
    settings = load_settings({})
    # F-006 lists `top_k` as an Open Decision and no canonical document gives a
    # service value, so this default is a provisional application choice
    # (documented in config.py), not an inherited benchmark K.
    assert settings.retrieval_top_k == DEFAULT_RETRIEVAL_TOP_K
    # ADR-001 is still `Proposed`; this is the Stage 2 leading candidate carried
    # in as a provisional baseline, and it is injectable.
    assert settings.embedding_candidate_id == DEFAULT_EMBEDDING_CANDIDATE_ID
    assert settings.embedding_device == "cpu"
    assert settings.pdftotext_path == "pdftotext"
    # NFR-R02 bounds the wait but defers the number to benchmark evidence.
    assert settings.parse_timeout_seconds == DEFAULT_PARSE_TIMEOUT_SECONDS


def test_the_m2_3_settings_are_overridable_from_the_environment() -> None:
    settings = load_settings(
        {
            "DASK_RETRIEVAL_TOP_K": "3",
            "DASK_EMBEDDING_CANDIDATE_ID": "bge-m3",
            "DASK_EMBEDDING_DEVICE": "CUDA",
            "DASK_EMBEDDING_LOCAL_FILES_ONLY": "true",
            "DASK_EMBEDDING_CACHE_DIR": "/models",
            "DASK_HWP_PYTHON_PATH": "/opt/p0/bin/python",
            "DASK_PARSE_TIMEOUT_SECONDS": "7.5",
        }
    )
    assert settings.retrieval_top_k == 3
    assert settings.embedding_candidate_id == "bge-m3"
    assert settings.embedding_device == "cuda"
    assert settings.embedding_local_files_only is True
    assert settings.embedding_cache_dir == "/models"
    assert settings.hwp_python_path == "/opt/p0/bin/python"
    assert settings.parse_timeout_seconds == 7.5


def test_invalid_m2_3_settings_fail_at_load_time() -> None:
    with pytest.raises(ValueError, match="must be an integer"):
        load_settings({"DASK_RETRIEVAL_TOP_K": "many"})
    with pytest.raises(ValueError, match="retrieval_top_k must be positive"):
        load_settings({"DASK_RETRIEVAL_TOP_K": "0"})
    with pytest.raises(ValueError, match="embedding_device"):
        load_settings({"DASK_EMBEDDING_DEVICE": "tpu"})
    with pytest.raises(ValueError, match="must be true or false"):
        load_settings({"DASK_EMBEDDING_LOCAL_FILES_ONLY": "maybe"})
    with pytest.raises(ValueError, match="must be a number"):
        load_settings({"DASK_PARSE_TIMEOUT_SECONDS": "soon"})
    for bad in ("0", "-1", "nan", "inf", "-inf"):
        # NFR-R02: an unbounded or non-finite wait must be impossible to
        # configure, including via the environment.
        with pytest.raises(ValueError, match="finite positive number"):
            load_settings({"DASK_PARSE_TIMEOUT_SECONDS": bad})


def test_an_explicitly_empty_optional_clears_rather_than_defaults() -> None:
    assert load_settings({"DASK_EMBEDDING_CACHE_DIR": ""}).embedding_cache_dir is None


def test_no_undecided_technology_default_is_smuggled_in() -> None:
    # Still-open decisions must not acquire a default. Generation
    # provider/model and prompt version are M2-4; the relational database and
    # the search store product remain Open Decisions (§42, ADR-003 §7).
    #
    # `retrieval_top_k` and `embedding_candidate_id` are deliberately absent
    # from this set: M2-3 needs both to run and both are recorded as
    # provisional, reversible baselines rather than adoptions.
    forbidden = {
        "generation_model",
        "generation_provider",
        "llm_provider",
        "llm_model",
        "prompt_version",
        "database_url",
        "vector_store",
        "vector_store_url",
        # Chunk size belongs to a frozen chunk identity; see config.py.
        "chunk_size",
        "chunk_overlap",
    }
    assert not forbidden & set(Settings.__dataclass_fields__)
