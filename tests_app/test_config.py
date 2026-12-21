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
    # ADR-001 accepted this candidate as the Phase 1 embedding; it stays
    # injectable so a revisit trigger is a configuration change.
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


def test_the_embedding_device_accepts_mps_and_nothing_picks_it_automatically() -> None:
    assert load_settings({"DASK_EMBEDDING_DEVICE": "MPS"}).embedding_device == "mps"
    assert load_settings({}).embedding_device == "cpu"  # the default is still CPU, never detected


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
    # Still-open decisions must not acquire a default: the search store product
    # remains an Open Decision (§42, ADR-003 §7). The relational database was one
    # until ADR-016 (Accepted, M8-5) closed it for Conversation persistence, which
    # is why `database_url` is a field now — with no default and out of `repr`
    # (`test_conversation_store_config.py`). It selects nothing by itself.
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


def test_no_cors_origin_is_allowed_by_default() -> None:
    # Which frontend a deployment serves is the deployment's statement (service
    # baseline §2.14); the application names none, not even localhost.
    assert load_settings({}).cors_allow_origins == ()
    assert Settings().cors_allow_origins == ()


def test_cors_origins_are_read_as_a_comma_separated_list() -> None:
    settings = load_settings(
        {"DASK_CORS_ALLOW_ORIGINS": " http://localhost:5173 , https://app.example.test "}
    )
    assert settings.cors_allow_origins == ("http://localhost:5173", "https://app.example.test")
    assert load_settings(
        {"DASK_CORS_ALLOW_ORIGINS": "http://[::1]:5173"}
    ).cors_allow_origins == ("http://[::1]:5173",)


def test_an_empty_cors_variable_allows_no_origin() -> None:
    assert load_settings({"DASK_CORS_ALLOW_ORIGINS": ""}).cors_allow_origins == ()
    assert load_settings({"DASK_CORS_ALLOW_ORIGINS": "  "}).cors_allow_origins == ()


# Every value here is exactly the serialized origin a browser sends in `Origin`.
CANONICAL_ORIGINS = [
    "http://localhost",
    "http://localhost:5173",
    "http://127.0.0.1",
    "http://127.0.0.1:5173",
    "http://[::1]:5173",
    "http://[::1]",
    "http://[2001:db8::1]:8080",
    "https://example.com",
    "https://example.com:8443",
    "http://my_host.internal:3000",
]


@pytest.mark.parametrize("origin", CANONICAL_ORIGINS)
def test_a_canonical_browser_origin_is_accepted(origin: str) -> None:
    assert load_settings({"DASK_CORS_ALLOW_ORIGINS": origin}).cors_allow_origins == (origin,)


@pytest.mark.parametrize(
    ("raw", "reason"),
    [
        # Policy: never a wildcard or an opaque origin.
        ("*", "wildcard"),
        ("https://*.example.test", "wildcard"),
        ("null", "wildcard"),
        # Not an http(s) origin at all.
        ("localhost:5173", "scheme://host"),
        ("ftp://localhost", "scheme://host"),
        ("file://", "scheme://host"),
        ("http://", "scheme://host"),
        # More than an origin.
        ("http://localhost:5173/", "path"),  # trailing slash
        ("http://localhost:5173/app", "path"),
        ("http://localhost:5173?x=1", "path"),
        ("http://localhost:5173#x", "path"),
        ("https://example.com\\path", "path"),  # browsers read \ as /
        ("http://user@localhost:5173", "userinfo"),
        # Valid URL, but the browser sends a different string (silent mismatch).
        ("http://LOCALHOST:5173", "configure 'http://localhost:5173'"),
        ("HTTP://localhost:5173", "configure 'http://localhost:5173'"),
        ("http://localhost:05173", "configure 'http://localhost:5173'"),
        ("https://example.com:", "configure 'https://example.com'"),
        ("http://localhost:80", "configure 'http://localhost'"),
        ("https://app.example.test:443", "configure 'https://app.example.test'"),
        ("http://[0:0:0:0:0:0:0:1]:5173", "configure 'http://[::1]:5173'"),
        ("http://[::FFFF:1]:5173", "configure 'http://[::ffff:1]:5173'"),
        # Outside the supported scope: the browser's serialization differs or is
        # not certain here.
        ("https://éxample.com", "IDN/punycode"),
        ("https://xn--fa-hia.de", "IDN/punycode"),  # valid in browsers (UTS #46)
        ("https://xn--zca.example", "IDN/punycode"),  # valid in browsers (UTS #46)
        ("https://xn--fiqs8s.example", "IDN/punycode"),
        ("https://www.xn--fiqs8s.example", "IDN/punycode"),  # any label, not just the first
        ("https://XN--FIQS8S.example", "IDN/punycode"),
        ("https://%65xample.com", "outside [a-z0-9-._]"),
        ("https://127.1", "dotted-quad"),
        ("https://256.256.256.256", "dotted-quad"),
        ("http://127.000.000.001", "dotted-quad"),
        ("http://0x7f.0.0.1", "dotted-quad"),
        ("http://example.0x10", "dotted-quad"),
        # IPv4-mapped IPv6 is out of scope by what the address *is*, so every
        # spelling fails for that reason — including the dot-free one browsers
        # use, whose Python text form varies across 3.12 patch releases.
        ("http://[::ffff:102:304]", "IPv4-mapped"),
        ("http://[::ffff:1.2.3.4]", "IPv4-mapped"),
        ("http://[0:0:0:0:0:ffff:102:304]", "IPv4-mapped"),
        ("http://[0000:0000:0000:0000:0000:ffff:0102:0304]", "IPv4-mapped"),
        ("http://[::FFFF:102:304]:5173", "IPv4-mapped"),
        ("http://[::ffff:0:0]", "IPv4-mapped"),
        # Not mapped, but written with a dotted tail: not the browser's text.
        ("http://[::1.2.3.4]", "is not the origin a browser sends"),
        ("http://[fe80::1%25eth0]", "IPv6 form"),
        ("http://[::1", "unterminated"),
        ("http://[zz::1]", "invalid IPv6"),
        ("http://example.com.", "empty host label"),
        ("http://xn--a.example", "IDN/punycode"),
        ("http://localhost:99999", "outside 1-65535"),
        ("http://localhost:0", "outside 1-65535"),
        ("http://localhost:x", "invalid port"),
        # List shape.
        ("http://localhost:5173,", "non-empty"),  # an empty item is refused, not dropped
        ("http://localhost:5173,,https://app.example.test", "non-empty"),
        ("http://localhost:5173,http://localhost:5173", "repeat"),
        # Two spellings of one browser origin never both reach the stored list.
        ("http://localhost:5173,http://localhost:05173", "configure 'http://localhost:5173'"),
        ("http://[::1]:5173,http://[0::1]:5173", "configure 'http://[::1]:5173'"),
    ],
)
def test_an_origin_a_browser_would_not_send_fails_at_load_time(raw: str, reason: str) -> None:
    with pytest.raises(ValueError, match="cors_allow_origins") as excinfo:
        load_settings({"DASK_CORS_ALLOW_ORIGINS": raw})
    assert reason in str(excinfo.value)


def test_cors_origins_are_validated_on_direct_construction_too() -> None:
    with pytest.raises(ValueError, match="cors_allow_origins"):
        Settings(cors_allow_origins=("*",))


@pytest.mark.parametrize("raw", ["", " ", "   ", "\t\n"])
def test_a_blank_hwp_python_path_means_the_application_interpreter(raw: str) -> None:
    # ADR-006: unset, empty and whitespace-only are all "no interpreter injected",
    # which is what scripts/deploy/preflight.py also treats as unset.
    assert load_settings({"DASK_HWP_PYTHON_PATH": raw}).hwp_python_path is None


def test_an_unset_hwp_python_path_is_none() -> None:
    assert load_settings({}).hwp_python_path is None


@pytest.mark.parametrize(
    ("raw", "expected"),
    [("/opt/dask/current/.venv/bin/python", "/opt/dask/current/.venv/bin/python"),
     ("  /opt/x/bin/python \n", "/opt/x/bin/python")],
)
def test_an_hwp_python_path_value_is_kept_trimmed(raw: str, expected: str) -> None:
    assert load_settings({"DASK_HWP_PYTHON_PATH": raw}).hwp_python_path == expected


def test_other_optional_settings_keep_their_semantics() -> None:
    # Only the HWP path trims; the shared `optional` helper is unchanged.
    assert load_settings({"DASK_EMBEDDING_CACHE_DIR": " "}).embedding_cache_dir == " "
    assert load_settings({"DASK_EMBEDDING_CACHE_DIR": ""}).embedding_cache_dir is None
