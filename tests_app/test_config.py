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
    # Still-open decisions must not acquire a default: the relational database
    # and the search store product remain Open Decisions (§42, ADR-003 §7).
    #
    # `retrieval_top_k`, `embedding_candidate_id` and — since M2-4 —
    # `generation_model` are deliberately absent from this set. Each is needed to
    # run and each is recorded as a provisional, reversible baseline in
    # `docs/m2-service-baseline.md` rather than as an adoption.
    #
    # `prompt_version` stays forbidden, and for the same reason as chunk size: it
    # identifies a fixed artifact, so a configurable version would let two
    # processes claim one version while sending different prompt text.
    forbidden = {
        "prompt_version",
        "database_url",
        "vector_store",
        "vector_store_url",
        # Chunk size belongs to a frozen chunk identity; see config.py.
        "chunk_size",
        "chunk_overlap",
    }
    assert not forbidden & set(Settings.__dataclass_fields__)


def test_the_generation_credential_is_not_a_configuration_field() -> None:
    # NFR-S04 / NFR-S05: the secret lives in the execution environment and is
    # resolved by the provider adapter, so it cannot reach a `Settings` repr, a
    # log record or a traceback frame.
    fields = set(Settings.__dataclass_fields__)
    assert not {
        "generation_api_key",
        "api_key",
        "openai_api_key",
        "llm_api_key",
    } & fields


def test_the_generation_call_cannot_be_configured_to_wait_forever() -> None:
    # NFR-R02: bounded like the parser timeout, and for the same reasons.
    assert load_settings({"DASK_GENERATION_TIMEOUT_SECONDS": "30"}).generation_timeout_seconds == 30.0
    for bad in ("0", "-1", "inf", "nan"):
        with pytest.raises(ValueError, match="finite positive number"):
            load_settings({"DASK_GENERATION_TIMEOUT_SECONDS": bad})


def test_no_generation_model_is_chosen_by_default() -> None:
    # The LLM Provider and Model are an Open Decision settled by candidates →
    # trade-off → PoC/benchmark → ADR (§42, NFR §15), and this repository holds no
    # such comparison. NFR-M02 makes this field configurable; it does not grant
    # the right to pick a value, and a default here would decide by omission.
    assert load_settings({}).generation_model is None
    assert Settings().generation_model is None
    assert Settings.__dataclass_fields__["generation_model"].default is None


def test_a_generation_model_must_be_named_explicitly() -> None:
    settings = load_settings(
        {"DASK_GENERATION_MODEL": "some-model", "DASK_GENERATION_MAX_OUTPUT_TOKENS": "256"}
    )
    assert settings.generation_model == "some-model"
    assert settings.generation_max_output_tokens == 256
    # Blank is a misconfiguration, not a decision; unset (null) is the honest
    # "undecided" state and is allowed.
    with pytest.raises(ValueError, match="generation_model must be null or non-empty"):
        load_settings({"DASK_GENERATION_MODEL": "   "})
    with pytest.raises(ValueError, match="generation_max_output_tokens must be positive"):
        load_settings({"DASK_GENERATION_MAX_OUTPUT_TOKENS": "0"})


def test_no_provider_name_appears_in_the_configuration_defaults() -> None:
    # A provider must not be selectable by omission anywhere in the config
    # surface: the adapter that exists is one candidate, named at its call site.
    defaults = {
        name: field.default for name, field in Settings.__dataclass_fields__.items()
    }
    rendered = " ".join(str(value).lower() for value in defaults.values())
    for provider in ("anthropic", "claude", "openai", "gpt", "vllm"):
        assert provider not in rendered
