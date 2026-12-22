"""Deterministic tests for the host deployment preflight."""

from __future__ import annotations

import importlib.util
import subprocess
import sys
from datetime import timedelta
from pathlib import Path
from types import SimpleNamespace

import pytest

from dask.composition_root.bootstrap import LoadedCorpus

ROOT = Path(__file__).resolve().parents[1]
SPEC = importlib.util.spec_from_file_location(
    "dask_deploy_preflight", ROOT / "scripts/deploy/preflight.py"
)
assert SPEC is not None and SPEC.loader is not None
preflight = importlib.util.module_from_spec(SPEC)
sys.modules[SPEC.name] = preflight
SPEC.loader.exec_module(preflight)


# Test values only (M11-4 S11): none of these is a confirmed production value. The exchange-rate ceiling, the penalty
# and the service-tier policy of production are decided by the G-1 probe; a production env file never copies this block.
BUDGET_TEST_ENV = {
    "DASK_CONVERSATION_STORE": "postgres",
    "DASK_DATABASE_URL": "postgresql+psycopg://rehearsal-user:rehearsal-pw@127.0.0.1:5433/rehearsal_db",
    "DASK_USAGE_LEDGER_ENABLED": "true",
    "DASK_BUDGET_GUARD_MODE": "SHADOW",
    "DASK_BUDGET_MONTHLY_KRW": "5000",
    "DASK_BUDGET_KRW_PER_USD_CEILING": "2000",
    "DASK_BUDGET_UNKNOWN_CALL_PENALTY_USD": "0.5",
    "DASK_BUDGET_SERVICE_TIER_POLICY": "PINNED_DEFAULT",
}


@pytest.fixture(autouse=True)
def no_database_in_preflight_tests(monkeypatch) -> None:
    """The unit tests open no connection: the default budget probe is a stand-in. The probe's own contract
    (`build_budget_guard(start=False)`) is tested against a real database in test_postgres_budget_preflight.py."""
    monkeypatch.setattr(preflight, "_probe_budget_guard", lambda _settings: None)


@pytest.fixture
def runtime_paths(tmp_path: Path) -> dict[str, str]:
    cache = tmp_path / "cache"
    cache.mkdir()
    triton_cache = tmp_path / "triton-cache"
    triton_cache.mkdir()
    manifest = tmp_path / "manifest.jsonl"
    manifest.write_text("", encoding="utf-8")
    pdf = tmp_path / "pdftotext"
    pdf.write_text("stub", encoding="utf-8")
    pdf.chmod(0o755)
    return {
        "OPENAI_API_KEY": "must-not-appear",
        "DASK_GENERATION_MODEL": "test-model",
        "DASK_ENVIRONMENT": "production",
        "DASK_ADMIN_BEARER_SECRET": "A" * 43,
        "DASK_CORS_ALLOW_ORIGINS": "https://app.example.test",
        "DASK_PUBLIC_RATE_LIMIT_REQUESTS": "60",
        "DASK_PUBLIC_RATE_LIMIT_WINDOW_SECONDS": "60",
        "DASK_DOCUMENT_UPLOAD_MAX_BYTES": "10485760",
        "DASK_RETRIEVAL_MODE": "DENSE",
        "DASK_EMBEDDING_CANDIDATE_ID": "kanana-nano-2-1b-embedding",
        "DASK_EMBEDDING_DEVICE": "cuda",
        "DASK_EMBEDDING_CACHE_DIR": str(cache),
        "DASK_EMBEDDING_LOCAL_FILES_ONLY": "true",
        "HF_HOME": str(cache),
        "HF_HUB_OFFLINE": "1",
        "TRANSFORMERS_OFFLINE": "1",
        "TRITON_CACHE_DIR": str(triton_cache),
        "DASK_CORPUS_MANIFEST_PATH": str(manifest),
        "DASK_PDFTOTEXT_PATH": str(pdf),
        **BUDGET_TEST_ENV,
    }


@pytest.fixture(autouse=True)
def shared_python_runtime(tmp_path: Path, monkeypatch) -> Path:
    root = tmp_path / "opt" / "dask" / "python"
    executable = root / "cpython-3.12" / "bin" / "python3.12"
    executable.parent.mkdir(parents=True)
    executable.write_text("stub", encoding="utf-8")
    monkeypatch.setattr(preflight, "_SHARED_PYTHON_ROOT", root)
    monkeypatch.setattr(preflight.sys, "_base_executable", str(executable))
    return executable


def _hwp_probe_output(python: str = "3.12", pyhwp: str = "0.1b15", prefix: str | None = None):
    # The probe reports the interpreter's version, pyhwp and environment prefix.
    return f"{python}\t{pyhwp}\t{sys.prefix if prefix is None else prefix}\n".encode()


def _command(command, **_kwargs):
    if command[-1] == "-v":
        return subprocess.CompletedProcess(command, 1, b"", b"pdftotext version 22.02.0\n")
    return subprocess.CompletedProcess(command, 0, _hwp_probe_output(), b"")


def _import(name: str):
    assert name == "torch"
    cuda = SimpleNamespace(
        is_available=lambda: True,
        device_count=lambda: 1,
        get_device_name=lambda _index: "test GPU",
    )
    return SimpleNamespace(cuda=cuda, empty=lambda *_args, **_kwargs: object())


def _import_mps(available: bool = True, creatable: bool = True):
    """A torch stand-in on an Apple host: no CUDA, `mps` per the arguments."""

    def _import_with_mps(name: str):
        assert name == "torch"

        def empty(*_args, device=None, **_kwargs):
            assert device == "mps"
            if not creatable:
                raise RuntimeError("MPS backend out of memory")
            return object()

        cuda = SimpleNamespace(is_available=lambda: False)
        mps = SimpleNamespace(is_available=lambda: available)
        return SimpleNamespace(cuda=cuda, backends=SimpleNamespace(mps=mps), empty=empty)

    return _import_with_mps


def _run(runtime_paths, tmp_path, importer):
    return preflight.run_preflight(
        runtime_paths,
        python_version=(3, 12),
        run_command=_command,
        import_module=importer,
        corpus_loader=_no_corpus,
        snapshot_resolver=lambda *_args, **_kwargs: str(
            tmp_path / preflight.KANANA_NANO_2_1B.revision
        ),
    )


def test_mps_host_passes_with_an_mps_check_and_no_cuda_or_triton_check(runtime_paths, tmp_path) -> None:
    runtime_paths["DASK_EMBEDDING_DEVICE"] = "mps"
    del runtime_paths["TRITON_CACHE_DIR"]  # not needed, and not asked for, off CUDA

    checks = _run(runtime_paths, tmp_path, _import_mps())

    assert all(check.passed for check in checks), [c for c in checks if not c.passed]
    components = [check.component for check in checks]
    assert "MPS" in components
    assert "CUDA" not in components and "Triton cache" not in components
    assert next(c for c in checks if c.component == "embedding contract").detail.startswith("mps;")


@pytest.mark.parametrize("fault", ["unavailable", "not creatable"])
def test_mps_requested_but_unusable_is_not_ready(runtime_paths, tmp_path, fault: str) -> None:
    runtime_paths["DASK_EMBEDDING_DEVICE"] = "mps"
    importer = _import_mps(available=fault != "unavailable", creatable=fault != "not creatable")

    result = next(c for c in _run(runtime_paths, tmp_path, importer) if c.component == "MPS")

    assert not result.passed


def test_cuda_host_is_unchanged_by_the_mps_option(runtime_paths, tmp_path) -> None:
    checks = _run(runtime_paths, tmp_path, _import)
    components = [check.component for check in checks]

    assert "CUDA" in components and "Triton cache" in components and "MPS" not in components
    assert next(c for c in checks if c.component == "embedding contract").detail.startswith("cuda;")


def test_cpu_stays_refused_by_the_contract(runtime_paths, tmp_path) -> None:
    runtime_paths["DASK_EMBEDDING_DEVICE"] = "cpu"

    checks = _run(runtime_paths, tmp_path, _import)
    contract = next(c for c in checks if c.component == "embedding contract")

    assert not contract.passed and "cuda or mps" in contract.detail
    assert not any(c.component in {"CUDA", "MPS"} for c in checks)


def _no_corpus(_path, **_settings) -> LoadedCorpus:
    """Stand-in for the corpus load (preflight always calls `load_corpus` with the settings)."""
    return LoadedCorpus(documents=())


def test_ready_contract_passes_without_loading_the_model(runtime_paths, tmp_path) -> None:
    revision = preflight.KANANA_NANO_2_1B.revision
    checks = preflight.run_preflight(
        runtime_paths,
        python_version=(3, 12),
        run_command=_command,
        import_module=_import,
        corpus_loader=_no_corpus,
        snapshot_resolver=lambda *_args, **_kwargs: str(tmp_path / revision),
    )

    assert checks
    assert all(check.passed for check in checks)
    assert not any("must-not-appear" in check.detail for check in checks)
    assert next(check for check in checks if check.component == "OPENAI_API_KEY").detail == "SET"
    access = next(check for check in checks if check.component == "public access contract")
    assert access.detail.startswith("admin secret VALID")
    assert runtime_paths["DASK_ADMIN_BEARER_SECRET"] not in access.detail


@pytest.mark.parametrize("environment", [" production", "production ", "production", "Production"])
def test_preflight_uses_runtime_environment_normalization(
    runtime_paths, tmp_path, environment: str
) -> None:
    runtime_paths["DASK_ENVIRONMENT"] = environment
    checks = preflight.run_preflight(
        runtime_paths,
        python_version=(3, 12),
        run_command=_command,
        import_module=_import,
        corpus_loader=_no_corpus,
        snapshot_resolver=lambda *_args, **_kwargs: str(
            tmp_path / preflight.KANANA_NANO_2_1B.revision
        ),
    )
    assert next(
        check for check in checks if check.component == "public access contract"
    ).passed


@pytest.mark.parametrize(
    ("name", "value", "component"),
    [
        ("DASK_EMBEDDING_DEVICE", "cpu", "embedding contract"),
        ("DASK_RETRIEVAL_MODE", "HYBRID", "retrieval mode"),
        ("DASK_EMBEDDING_LOCAL_FILES_ONLY", "false", "embedding contract"),
        ("OPENAI_API_KEY", "", "OPENAI_API_KEY"),
        ("DASK_ADMIN_BEARER_SECRET", "", "public access contract"),
        ("DASK_CORS_ALLOW_ORIGINS", "", "public access contract"),
        ("DASK_PUBLIC_RATE_LIMIT_REQUESTS", "61", "public access contract"),
        ("DASK_DOCUMENT_UPLOAD_MAX_BYTES", "1", "public access contract"),
    ],
)
def test_required_deployment_contract_fails_closed(
    runtime_paths, tmp_path, name: str, value: str, component: str
) -> None:
    runtime_paths[name] = value
    checks = preflight.run_preflight(
        runtime_paths,
        python_version=(3, 12),
        run_command=_command,
        import_module=_import,
        corpus_loader=_no_corpus,
        snapshot_resolver=lambda *_args, **_kwargs: str(
            tmp_path / preflight.KANANA_NANO_2_1B.revision
        ),
    )
    result = next(check for check in checks if check.component == component)
    assert not result.passed


def test_parser_and_snapshot_versions_are_exact(runtime_paths, tmp_path) -> None:
    def wrong_command(command, **_kwargs):
        if command[-1] == "-v":
            return subprocess.CompletedProcess(command, 0, b"pdftotext version 24.0\n", b"")
        return subprocess.CompletedProcess(
            command, 0, _hwp_probe_output(pyhwp="0.1b14"), b""
        )

    checks = preflight.run_preflight(
        runtime_paths,
        python_version=(3, 12),
        run_command=wrong_command,
        import_module=_import,
        corpus_loader=_no_corpus,
        snapshot_resolver=lambda *_args, **_kwargs: str(tmp_path / "moving-main"),
    )
    failed = {check.component for check in checks if not check.passed}
    assert {"Kanana snapshot", "PDF parser", "HWP parser"} <= failed


def test_missing_explicit_hwp_interpreter_is_not_ready(runtime_paths, tmp_path) -> None:
    runtime_paths["DASK_HWP_PYTHON_PATH"] = str(tmp_path / "missing-python")
    checks = preflight.run_preflight(
        runtime_paths,
        python_version=(3, 12),
        run_command=_command,
        import_module=_import,
        corpus_loader=_no_corpus,
        snapshot_resolver=lambda *_args, **_kwargs: str(
            tmp_path / preflight.KANANA_NANO_2_1B.revision
        ),
    )
    assert not next(check for check in checks if check.component == "HWP parser").passed


def test_corpus_failure_is_reported(runtime_paths, tmp_path) -> None:
    def bad_corpus(_path, **_settings):
        raise ValueError("corpus package is invalid")

    checks = preflight.run_preflight(
        runtime_paths,
        python_version=(3, 12),
        run_command=_command,
        import_module=_import,
        corpus_loader=bad_corpus,
        snapshot_resolver=lambda *_args, **_kwargs: str(
            tmp_path / preflight.KANANA_NANO_2_1B.revision
        ),
    )
    corpus = next(check for check in checks if check.component == "corpus")
    assert not corpus.passed
    assert "invalid" in corpus.detail


# ------------------------------------------------- HWPX (ADR-012 §3.3)


def _preflight(runtime_paths, tmp_path, *, loader, parser_factory=None):
    options = {} if parser_factory is None else {"parser_factory": parser_factory}
    return preflight.run_preflight(
        runtime_paths,
        python_version=(3, 12),
        run_command=_command,
        import_module=_import,
        corpus_loader=loader,
        snapshot_resolver=lambda *_args, **_kwargs: str(
            tmp_path / preflight.KANANA_NANO_2_1B.revision
        ),
        **options,
    )


def _loader_with(*types: str):
    from dask.knowledge.document import SourceDocument

    documents = tuple(
        SourceDocument(
            document_id=f"doc-{index}", source_type=source_type, title="t",
            source_name="n", content=b"x",
        )
        for index, source_type in enumerate(types)
    )
    return lambda _path, **_settings: LoadedCorpus(documents=documents)


def test_preflight_reports_the_production_parsers_hwpx_support(runtime_paths, tmp_path) -> None:
    checks = _preflight(runtime_paths, tmp_path, loader=_no_corpus)

    hwpx = next(check for check in checks if check.component == "HWPX parser")
    assert hwpx.passed
    assert "no external tool" in hwpx.detail and "HWP/HWPX/PDF" in hwpx.detail
    assert all(check.passed for check in checks)


def test_preflight_fails_when_the_production_parser_cannot_read_hwpx(
    runtime_paths, tmp_path
) -> None:
    from dask.infrastructure.parsing.p0_compatible import P0CompatibleParser

    checks = _preflight(
        runtime_paths, tmp_path, loader=_no_corpus, parser_factory=lambda _s: P0CompatibleParser()
    )

    hwpx = next(check for check in checks if check.component == "HWPX parser")
    assert not hwpx.passed and "does not support HWPX" in hwpx.detail


def test_a_served_hwpx_document_passes_with_the_production_parser(runtime_paths, tmp_path) -> None:
    checks = _preflight(runtime_paths, tmp_path, loader=_loader_with("PDF", "HWP", "HWPX"))
    assert next(c for c in checks if c.component == "corpus").passed


def test_a_served_hwpx_document_fails_preflight_if_the_parser_cannot_read_it(
    runtime_paths, tmp_path
) -> None:
    # The runtime bootstrap is all-or-nothing, so preflight must say so before start.
    from dask.infrastructure.parsing.p0_compatible import P0CompatibleParser

    checks = _preflight(
        runtime_paths, tmp_path, loader=_loader_with("PDF", "HWPX"),
        parser_factory=lambda _s: P0CompatibleParser(),
    )

    corpus = next(check for check in checks if check.component == "corpus")
    assert not corpus.passed
    assert "doc-1 (HWPX)" in corpus.detail and "doc-0" not in corpus.detail


def test_preflight_and_runtime_build_the_same_parser_support(runtime_paths, tmp_path) -> None:
    from dask.composition_root.config import Settings
    from dask.composition_root.wiring import build_parser

    # The default factory is the service's own `build_parser`, not a copy of it.
    assert preflight.build_parser is build_parser
    assert build_parser(Settings()).supported_source_types == frozenset({"PDF", "HWP", "HWPX", "TXT"})


def test_main_python_rejects_base_interpreter_outside_shared_root(
    runtime_paths, tmp_path
) -> None:
    unsafe = tmp_path / "home" / "operator" / "python3.12"
    unsafe.parent.mkdir(parents=True)
    unsafe.write_text("stub", encoding="utf-8")
    checks = preflight.run_preflight(
        runtime_paths,
        python_version=(3, 12),
        base_python_executable=unsafe,
        run_command=_command,
        import_module=_import,
        corpus_loader=_no_corpus,
        snapshot_resolver=lambda *_args, **_kwargs: str(
            tmp_path / preflight.KANANA_NANO_2_1B.revision
        ),
    )
    result = next(check for check in checks if check.component == "python")
    assert not result.passed
    assert str(preflight._SHARED_PYTHON_ROOT) in result.detail


def _hwp_check(env, tmp_path, run_command=_command):
    checks = preflight.run_preflight(
        env,
        python_version=(3, 12),
        run_command=run_command,
        import_module=_import,
        corpus_loader=_no_corpus,
        snapshot_resolver=lambda *_args, **_kwargs: str(
            tmp_path / preflight.KANANA_NANO_2_1B.revision
        ),
    )
    return next(check for check in checks if check.component == "HWP parser")


def _probe_command(output: bytes, seen: list[str] | None = None):
    def command(command, **_kwargs):
        if command[-1] == "-v":
            return subprocess.CompletedProcess(
                command, 1, b"", b"pdftotext version 22.02.0\n"
            )
        if seen is not None:
            seen.append(command[0])
        return subprocess.CompletedProcess(command, 0, output, b"")

    return command


def test_hwp_parser_defaults_to_the_application_interpreter(runtime_paths, tmp_path) -> None:
    assert "DASK_HWP_PYTHON_PATH" not in runtime_paths
    seen: list[str] = []
    result = _hwp_check(runtime_paths, tmp_path, _probe_command(_hwp_probe_output(), seen))
    assert result.passed
    assert "application runtime CPython 3.12" in result.detail
    assert seen == [sys.executable]


@pytest.mark.parametrize("raw", ["", " ", "   "])
def test_blank_hwp_path_is_treated_as_unset_like_the_runtime(
    runtime_paths, tmp_path, raw: str
) -> None:
    from dask.composition_root.config import load_settings

    runtime_paths["DASK_HWP_PYTHON_PATH"] = raw
    assert load_settings(runtime_paths).hwp_python_path is None
    seen: list[str] = []
    result = _hwp_check(runtime_paths, tmp_path, _probe_command(_hwp_probe_output(), seen))
    assert result.passed
    assert seen == [sys.executable]


def test_hwp_parser_may_name_the_application_interpreter(runtime_paths, tmp_path) -> None:
    runtime_paths["DASK_HWP_PYTHON_PATH"] = sys.executable
    seen: list[str] = []
    result = _hwp_check(runtime_paths, tmp_path, _probe_command(_hwp_probe_output(), seen))
    assert result.passed
    assert seen == [sys.executable]


def test_hwp_parser_rejects_a_separate_legacy_310_environment(
    runtime_paths, tmp_path
) -> None:
    legacy = tmp_path / "parser" / "p0" / ".venv" / "bin" / "python"
    legacy.parent.mkdir(parents=True)
    legacy.write_text("stub", encoding="utf-8")
    legacy.chmod(0o755)
    runtime_paths["DASK_HWP_PYTHON_PATH"] = str(legacy)
    output = _hwp_probe_output(python="3.10", prefix=str(legacy.parent.parent))
    result = _hwp_check(runtime_paths, tmp_path, _probe_command(output))
    assert not result.passed
    assert "application runtime environment" in result.detail


def test_hwp_parser_rejects_non_312_python(runtime_paths, tmp_path) -> None:
    result = _hwp_check(
        runtime_paths, tmp_path, _probe_command(_hwp_probe_output(python="3.10"))
    )
    assert not result.passed
    assert "CPython 3.12" in result.detail


def test_hwp_parser_rejects_a_different_pyhwp(runtime_paths, tmp_path) -> None:
    result = _hwp_check(
        runtime_paths, tmp_path, _probe_command(_hwp_probe_output(pyhwp="0.1b14"))
    )
    assert not result.passed
    assert "pyhwp 0.1b15 required" in result.detail


def test_hwp_parser_import_failure_is_not_ready(runtime_paths, tmp_path) -> None:
    def failing(command, **_kwargs):
        if command[-1] == "-v":
            return subprocess.CompletedProcess(
                command, 1, b"", b"pdftotext version 22.02.0\n"
            )
        return subprocess.CompletedProcess(command, 1, b"", b"ModuleNotFoundError")

    result = _hwp_check(runtime_paths, tmp_path, failing)
    assert not result.passed
    assert "probe failed" in result.detail


def _triton_check(env, tmp_path):
    checks = preflight.run_preflight(
        env,
        python_version=(3, 12),
        run_command=_command,
        import_module=_import,
        corpus_loader=_no_corpus,
        snapshot_resolver=lambda *_args, **_kwargs: str(
            tmp_path / preflight.KANANA_NANO_2_1B.revision
        ),
    )
    return next(check for check in checks if check.component == "Triton cache")


def test_triton_cache_passes_for_writable_absolute_directory(runtime_paths, tmp_path) -> None:
    assert _triton_check(runtime_paths, tmp_path).passed


def test_triton_cache_unset_fails_closed(runtime_paths, tmp_path) -> None:
    del runtime_paths["TRITON_CACHE_DIR"]
    result = _triton_check(runtime_paths, tmp_path)
    assert not result.passed
    assert "TRITON_CACHE_DIR is required" in result.detail


@pytest.mark.parametrize("kind", ["relative", "missing", "file"])
def test_triton_cache_invalid_values_fail_closed(runtime_paths, tmp_path, kind: str) -> None:
    if kind == "relative":
        value = "triton-cache"
    elif kind == "missing":
        value = str(tmp_path / "absent")
    else:
        target = tmp_path / "triton-file"
        target.write_text("", encoding="utf-8")
        value = str(target)
    runtime_paths["TRITON_CACHE_DIR"] = value
    assert not _triton_check(runtime_paths, tmp_path).passed


def test_triton_cache_unwritable_fails_closed(runtime_paths, tmp_path, monkeypatch) -> None:
    # Mocked so the result does not depend on the invoking user (e.g. root).
    original = preflight.os.access
    target = runtime_paths["TRITON_CACHE_DIR"]
    monkeypatch.setattr(
        preflight.os,
        "access",
        lambda path, mode: False if str(path) == target else original(path, mode),
    )
    result = _triton_check(runtime_paths, tmp_path)
    assert not result.passed
    assert "not writable" in result.detail


# ---------------------------------------------- active-only policy (ADR-009)


def _chain_manifest(tmp_path: Path, *, fork: bool) -> Path:
    from tests_app.test_active_selection import rec, write_package

    records = [
        rec("memo-a", "2026-01-01"),
        rec("memo-b", "2026-02-01", "memo-a"),
        rec("solo-a", None),
    ]
    if fork:
        records.append(rec("memo-c", "2026-03-01", "memo-a"))
    return write_package(tmp_path / "package", records)


def _corpus_check(runtime_paths, tmp_path, manifest: Path, *, active_only: bool):
    env = {**runtime_paths, "DASK_CORPUS_MANIFEST_PATH": str(manifest)}
    if active_only:
        env["DASK_CORPUS_ACTIVE_ONLY"] = "true"
    checks = preflight.run_preflight(
        env,
        python_version=(3, 12),
        run_command=_command,
        import_module=_import,
        snapshot_resolver=lambda *_args, **_kwargs: str(
            tmp_path / preflight.KANANA_NANO_2_1B.revision
        ),
    )
    return next(check for check in checks if check.component == "corpus"), checks


def test_policy_on_preflight_reports_total_active_and_superseded(runtime_paths, tmp_path) -> None:
    manifest = _chain_manifest(tmp_path, fork=False)

    corpus, checks = _corpus_check(runtime_paths, tmp_path, manifest, active_only=True)

    assert corpus.passed
    assert corpus.detail == (
        "manifest/raw integrity valid; active selection applied; "
        "documents=3; active=2; superseded=1"
    )
    assert all(check.passed for check in checks)


def test_policy_on_preflight_fails_a_refused_selection_naming_the_documents(
    runtime_paths, tmp_path
) -> None:
    manifest = _chain_manifest(tmp_path, fork=True)

    corpus, _ = _corpus_check(runtime_paths, tmp_path, manifest, active_only=True)

    assert not corpus.passed
    assert "active selection is refused" in corpus.detail
    assert "memo-a is superseded by more than one document (memo-b, memo-c)" in corpus.detail


def test_policy_off_preflight_is_unchanged_even_for_a_package_the_policy_refuses(
    runtime_paths, tmp_path
) -> None:
    manifest = _chain_manifest(tmp_path, fork=True)

    corpus, _ = _corpus_check(runtime_paths, tmp_path, manifest, active_only=False)

    assert corpus.passed
    assert corpus.detail == "manifest/raw integrity valid; documents=4"


# ---- Conversation store (ADR-016 §10.10): the host stays on the in-process store


def _store_preflight(env: dict[str, str], tmp_path: Path):
    return preflight.run_preflight(
        env,
        python_version=(3, 12),
        run_command=_command,
        import_module=_import,
        corpus_loader=_no_corpus,
        snapshot_resolver=lambda *_args, **_kwargs: str(
            tmp_path / preflight.KANANA_NANO_2_1B.revision
        ),
    )


_STORE = {
    "DASK_CONVERSATION_STORE": "postgres",
    "DASK_DATABASE_URL": "postgresql+psycopg://leak-user:leak-pw@leak-host.invalid:5432/leak_db",
}


def test_preflight_refuses_postgres_on_the_production_host_with_a_remote_database(
    runtime_paths, tmp_path
) -> None:
    checks = _store_preflight({**runtime_paths, **_STORE}, tmp_path)
    access = next(check for check in checks if check.component == "public access contract")
    assert not access.passed and "directly on this host" in access.detail
    assert not all(check.passed for check in checks)  # main() prints NOT READY
    assert all("leak-pw" not in check.detail and "leak-host" not in check.detail for check in checks)


def test_preflight_accepts_postgres_on_the_production_host_with_a_local_direct_url(
    runtime_paths, tmp_path
) -> None:
    """M11-5-10: the settings no longer refuse production, and preflight still opens no connection."""
    local = {
        **_STORE,
        "DASK_DATABASE_URL": "postgresql+psycopg://leak-user:leak-pw@127.0.0.1:5433/leak_db",
    }
    checks = _store_preflight({**runtime_paths, **local}, tmp_path)
    access = next(check for check in checks if check.component == "public access contract")
    assert access.passed, access.detail
    assert all("leak-pw" not in check.detail and "leak-user" not in check.detail for check in checks)


def test_preflight_refuses_postgres_when_the_environment_variable_is_missing(
    runtime_paths, tmp_path
) -> None:
    env = {**runtime_paths, **_STORE}
    del env["DASK_ENVIRONMENT"]
    checks = _store_preflight(env, tmp_path)
    access = next(check for check in checks if check.component == "public access contract")
    assert not access.passed and "DASK_ENVIRONMENT" in access.detail


def test_a_stray_database_url_does_not_stop_a_memory_host(runtime_paths, tmp_path) -> None:
    """A stray URL is not read when the store is memory. Since M11-4 a production *provider* host also needs the
    budget guard, which needs the PostgreSQL store, so the only check that still fails here is the guard's."""
    memory = {k: v for k, v in runtime_paths.items() if k not in BUDGET_TEST_ENV}
    checks = _store_preflight({**memory, "DASK_DATABASE_URL": _STORE["DASK_DATABASE_URL"]}, tmp_path)
    assert [c.component for c in checks if not c.passed] == ["monthly budget guard"]
    assert all("leak-pw" not in check.detail for check in checks)


# ------------------------------------------------ database socket directory (M11-5-11)


def _socket_url(directory: Path | str) -> dict[str, str]:
    return {
        "DASK_CONVERSATION_STORE": "postgres",
        "DASK_DATABASE_URL": f"postgresql+psycopg://leak-user@/leak_db?host={directory}&port=5433",
    }


def _allow_tmp_paths(monkeypatch) -> None:
    """pytest's tmp_path is under /tmp, which both the settings rule and the preflight refuse."""
    from dask.composition_root import config

    monkeypatch.setattr(config, "_SHARED_WRITABLE_ROOTS", ())
    monkeypatch.setattr(preflight, "_SHARED_WRITABLE_ROOTS", ())


def _socket_check(env: dict[str, str], tmp_path: Path, owners):
    checks = preflight.run_preflight(
        env,
        python_version=(3, 12),
        run_command=_command,
        import_module=_import,
        corpus_loader=_no_corpus,
        snapshot_resolver=lambda *_a, **_k: str(tmp_path / preflight.KANANA_NANO_2_1B.revision),
        socket_owners=lambda: frozenset(owners),
    )
    return [c for c in checks if c.component == "conversation database socket"]


def test_the_socket_check_runs_only_for_a_postgres_store(runtime_paths, tmp_path) -> None:
    memory = {k: v for k, v in runtime_paths.items() if k not in BUDGET_TEST_ENV}
    assert _socket_check(memory, tmp_path, {0}) == []
    local = {**runtime_paths, **_STORE, "DASK_DATABASE_URL": "postgresql+psycopg://u@127.0.0.1:5433/d"}
    [tcp] = _socket_check(local, tmp_path, {0})
    assert tcp.passed and "loopback TCP" in tcp.detail


def test_a_root_or_postgres_owned_private_socket_directory_passes(
    runtime_paths, tmp_path, monkeypatch
) -> None:
    import os

    _allow_tmp_paths(monkeypatch)
    sockets = tmp_path / "pgsock"
    sockets.mkdir(mode=0o755)
    sockets.chmod(0o755)
    [check] = _socket_check({**runtime_paths, **_socket_url(sockets)}, tmp_path, {os.getuid()})
    assert check.passed, check.detail


@pytest.mark.parametrize(
    ("prepare", "expected"),
    [
        ("world_writable", "world-writable"),
        ("missing", "does not exist"),
        ("file", "not a directory"),
        ("untrusted_owner", "owned by an account other than root or postgres"),
        ("shared_root", "shared writable location"),
        ("writable_ancestor", "world-writable ancestor"),
    ],
)
def test_an_untrustworthy_socket_directory_fails_the_preflight(
    runtime_paths, tmp_path, monkeypatch, prepare, expected
) -> None:
    import os

    owners = {os.getuid()}
    _allow_tmp_paths(monkeypatch)
    target = tmp_path / "pgsock"
    if prepare == "world_writable":
        target.mkdir()
        target.chmod(0o777)
    elif prepare == "missing":
        pass
    elif prepare == "file":
        target.write_text("x", encoding="utf-8")
    elif prepare == "untrusted_owner":
        target.mkdir()
        owners = {os.getuid() + 1}
    elif prepare == "shared_root":
        monkeypatch.setattr(preflight, "_SHARED_WRITABLE_ROOTS", (str(tmp_path),))
        target.mkdir()
    elif prepare == "writable_ancestor":
        ancestor = tmp_path / "open"
        ancestor.mkdir()
        ancestor.chmod(0o777)  # world-writable, no sticky bit: anyone could replace what is below
        target = ancestor / "pgsock"
        target.mkdir()
    [check] = _socket_check({**runtime_paths, **_socket_url(target)}, tmp_path, owners)
    assert not check.passed and expected in check.detail
    assert "leak-user" not in check.detail


def test_a_symlink_into_a_shared_location_is_resolved_before_it_is_trusted(
    runtime_paths, tmp_path, monkeypatch
) -> None:
    from dask.composition_root import config

    monkeypatch.setattr(config, "_SHARED_WRITABLE_ROOTS", ())  # the settings see only the link's name
    link = tmp_path / "pgsock-link"
    link.symlink_to("/tmp")
    [check] = _socket_check({**runtime_paths, **_socket_url(link)}, tmp_path, {0})
    assert not check.passed and "shared writable location" in check.detail


# ------------------------------------------------ monthly budget guard (M11-4 S11, ADR-023 P-1)


def _guard_check(env: dict[str, str], tmp_path: Path, probe=None):
    checks = preflight.run_preflight(
        env,
        python_version=(3, 12),
        run_command=_command,
        import_module=_import,
        corpus_loader=_no_corpus,
        snapshot_resolver=lambda *_args, **_kwargs: str(tmp_path / preflight.KANANA_NANO_2_1B.revision),
        budget_guard_probe=probe,
    )
    [check] = [c for c in checks if c.component == "monthly budget guard"]
    return check


def _service_accepts(env: dict[str, str]) -> bool:
    """What the service does with this environment before it builds anything (`create_openai_app`)."""
    from dask.composition_root.config import load_settings
    from dask.composition_root.wiring import require_budget_guard_for_serving

    try:
        require_budget_guard_for_serving(load_settings(env))
    except ValueError:
        return False
    return True


class _Handle:
    closed = 0

    def close(self) -> None:
        self.closed += 1


def test_a_production_environment_without_the_guard_is_not_ready_and_says_why(runtime_paths, tmp_path) -> None:
    for name in [k for k in runtime_paths if k.startswith("DASK_BUDGET_")]:
        del runtime_paths[name]
    check = _guard_check(runtime_paths, tmp_path)
    assert not check.passed
    assert "DASK_BUDGET_GUARD_MODE" in check.detail
    # The first thing the operator reads is the gate, not a hint to switch something off.
    assert "G-1" in check.detail and "G-2" in check.detail
    assert "no way to switch the guard off" in check.detail
    assert not _service_accepts(runtime_paths)


@pytest.mark.parametrize("mode", ["SHADOW", "ENFORCE"])
def test_a_complete_guard_configuration_passes_without_recording_anything(runtime_paths, tmp_path, mode) -> None:
    runtime_paths["DASK_BUDGET_GUARD_MODE"] = mode
    handle = _Handle()
    seen = []
    check = _guard_check(runtime_paths, tmp_path, probe=lambda settings: seen.append(settings) or handle)
    assert check.passed, check.detail
    assert f"mode {mode}" in check.detail and "no epoch recorded" in check.detail
    assert len(seen) == 1 and seen[0].budget_guard_mode == mode
    assert handle.closed == 1  # the probe's pool is not left behind
    assert "rehearsal-pw" not in check.detail and "must-not-appear" not in check.detail
    assert _service_accepts(runtime_paths)


@pytest.mark.parametrize(
    ("missing", "named"),
    [
        ("DASK_BUDGET_GUARD_MODE", "DASK_BUDGET_GUARD_MODE"),
        ("DASK_BUDGET_MONTHLY_KRW", "DASK_BUDGET_MONTHLY_KRW"),
        ("DASK_BUDGET_KRW_PER_USD_CEILING", "DASK_BUDGET_KRW_PER_USD_CEILING"),
        ("DASK_BUDGET_UNKNOWN_CALL_PENALTY_USD", "DASK_BUDGET_UNKNOWN_CALL_PENALTY_USD"),
        ("DASK_BUDGET_SERVICE_TIER_POLICY", "DASK_BUDGET_SERVICE_TIER_POLICY"),
        ("DASK_USAGE_LEDGER_ENABLED", "DASK_USAGE_LEDGER_ENABLED"),
        ("DASK_CONVERSATION_STORE", "conversation_store=postgres"),
        ("DASK_GENERATION_MODEL", "DASK_GENERATION_MODEL"),
    ],
)
def test_every_required_value_that_is_missing_fails_the_check_and_the_service(
    runtime_paths, tmp_path, missing, named
) -> None:
    del runtime_paths[missing]
    check = _guard_check(runtime_paths, tmp_path)
    assert not check.passed
    assert named in check.detail  # the operator is told which variable, not that "something" is wrong
    assert "G-1" in check.detail
    assert not _service_accepts(runtime_paths)


@pytest.mark.parametrize(
    ("name", "value"),
    [
        ("DASK_BUDGET_MONTHLY_KRW", "five thousand"),
        ("DASK_BUDGET_MONTHLY_KRW", "1e999999999999"),
        ("DASK_BUDGET_MONTHLY_KRW", "NaN"),
        ("DASK_BUDGET_KRW_PER_USD_CEILING", "0.12345678901"),
        ("DASK_BUDGET_UNKNOWN_CALL_PENALTY_USD", "-1"),
        ("DASK_BUDGET_SERVICE_TIER_POLICY", "ANYTHING"),
        ("DASK_BUDGET_GUARD_MODE", "ON"),
        ("DASK_BUDGET_USABLE_RATIO", "1.5"),
        ("DASK_USAGE_LEDGER_ENABLED", "maybe"),
    ],
)
def test_a_malformed_value_is_found_before_the_service_starts(runtime_paths, tmp_path, name, value) -> None:
    runtime_paths[name] = value
    check = _guard_check(runtime_paths, tmp_path)
    assert not check.passed and "G-1" in check.detail
    assert not _service_accepts(runtime_paths)


def test_an_attested_default_needs_its_dated_evidence_in_the_preflight_too(runtime_paths, tmp_path) -> None:
    runtime_paths["DASK_BUDGET_SERVICE_TIER_POLICY"] = "PROJECT_ATTESTED_DEFAULT"
    check = _guard_check(runtime_paths, tmp_path)
    assert not check.passed and "budget_tier_attestation_by" in check.detail
    runtime_paths.update(_attestation_env(timedelta(days=1)))
    assert _guard_check(runtime_paths, tmp_path, probe=lambda _s: None).passed


def _attestation_env(age: timedelta) -> dict[str, str]:
    """A PROJECT_ATTESTED_DEFAULT environment whose statement is `age` old now (relative: a fixed date would expire)."""
    from datetime import datetime, timezone

    return {
        "DASK_BUDGET_SERVICE_TIER_POLICY": "PROJECT_ATTESTED_DEFAULT",
        "DASK_BUDGET_TIER_ATTESTATION_BY": "reviewer",
        "DASK_BUDGET_TIER_ATTESTATION_CHECKED_AT": (datetime.now(timezone.utc) - age).isoformat(),
        "DASK_BUDGET_TIER_ATTESTATION_EVIDENCE_URLS": "https://example.test/evidence",
    }


@pytest.mark.parametrize(
    ("age", "problem"),
    [
        (timedelta(days=35), "expired"),
        (timedelta(days=36), "expired"),
        (timedelta(days=400), "expired"),
        (-timedelta(hours=1), "dated in the future"),
        (-timedelta(days=3), "dated in the future"),
    ],
)
def test_an_attestation_the_adapter_would_refuse_every_call_for_fails_the_preflight_and_the_start(
    runtime_paths, tmp_path, age, problem
) -> None:
    """M11-4 R3 (review F-D): the statement is judged before the first call, not only on each call. The preflight and
    the service's start-up use one rule (`attestation_problem`), so the preflight is never READY for a process that
    would start and then refuse every request."""
    from datetime import datetime, timezone

    from dask.composition_root.config import load_settings
    from dask.composition_root.wiring import check_service_tier_attestation, require_budget_guard_for_serving

    runtime_paths.update(_attestation_env(age))
    calls: list[object] = []
    check = _guard_check(runtime_paths, tmp_path, probe=lambda settings: calls.append(settings))

    assert not check.passed and "DASK_BUDGET_TIER_ATTESTATION_CHECKED_AT" in check.detail and problem in check.detail
    assert "G-1" in check.detail and calls == []  # (the database is not approached for a process that cannot start)
    settings = load_settings(runtime_paths)
    with pytest.raises(ValueError, match=problem):
        require_budget_guard_for_serving(settings)  # the service refuses with the same words
    with pytest.raises(ValueError, match=problem):
        check_service_tier_attestation(settings, now=datetime.now(timezone.utc))
    assert runtime_paths["DASK_BUDGET_TIER_ATTESTATION_CHECKED_AT"] not in check.detail  # (never the date)


@pytest.mark.parametrize("age", [timedelta(0), timedelta(days=1), timedelta(days=34, hours=23)])
def test_a_usable_attestation_passes_the_preflight_and_the_start(runtime_paths, tmp_path, age) -> None:
    from dask.composition_root.config import load_settings
    from dask.composition_root.wiring import require_budget_guard_for_serving

    runtime_paths.update(_attestation_env(age))
    assert _guard_check(runtime_paths, tmp_path, probe=lambda _s: None).passed
    require_budget_guard_for_serving(load_settings(runtime_paths))  # no raise


def test_the_boundaries_of_the_attestation_rule_are_exact_and_closed() -> None:
    from datetime import datetime, timezone

    from dask.composition_root.config import load_settings
    from dask.composition_root.wiring import check_service_tier_attestation

    checked = datetime(2026, 11, 2, 12, 0, tzinfo=timezone.utc)
    env = {**_attestation_env(timedelta(0)), "DASK_ENVIRONMENT": "test", "DASK_CONVERSATION_STORE": "postgres",
           "DASK_DATABASE_URL": "postgresql+psycopg://u@127.0.0.1:5433/d_test", "DASK_USAGE_LEDGER_ENABLED": "true",
           "DASK_GENERATION_MODEL": "m-1", "DASK_BUDGET_GUARD_MODE": "ENFORCE", "DASK_BUDGET_KRW_PER_USD_CEILING": "1500",
           "DASK_BUDGET_UNKNOWN_CALL_PENALTY_USD": "0.05",
           "DASK_BUDGET_TIER_ATTESTATION_CHECKED_AT": checked.isoformat()}
    settings = load_settings(env)
    tick = timedelta(microseconds=1)
    check_service_tier_attestation(settings, now=checked)  # dated this very instant: usable
    check_service_tier_attestation(settings, now=checked + timedelta(days=35) - tick)  # a tick short of 35 days: usable
    with pytest.raises(ValueError, match="expired"):
        check_service_tier_attestation(settings, now=checked + timedelta(days=35))  # exactly 35 days: expired (closed)
    with pytest.raises(ValueError, match="in the future"):
        check_service_tier_attestation(settings, now=checked - tick)  # a tick before it was made: not believed


def test_the_attestation_rule_applies_only_where_there_is_an_attestation_to_judge(runtime_paths, tmp_path) -> None:
    """Pinned tier: nothing to expire. Guard off: nothing is asked (and the guard-off preflight failure is its own)."""
    from datetime import datetime, timezone

    from dask.composition_root.config import load_settings
    from dask.composition_root.wiring import check_service_tier_attestation

    check_service_tier_attestation(load_settings(runtime_paths))  # PINNED_DEFAULT
    off = {k: v for k, v in runtime_paths.items() if k != "DASK_BUDGET_GUARD_MODE"}
    check_service_tier_attestation(load_settings(off), now=datetime.now(timezone.utc))


def test_a_store_failure_keeps_its_redacted_message_and_names_the_gate(runtime_paths, tmp_path) -> None:
    from dask.errors import FailedComponent, SystemFailure

    def refused(_settings):
        raise SystemFailure(
            FailedComponent.DATABASE,
            "database schema revision ['0003'] is not the revision this release supports ('0004'); "
            "migrate or deploy the matching release",
        )

    check = _guard_check(runtime_paths, tmp_path, probe=refused)
    assert not check.passed
    assert "'0004'" in check.detail and "G-1" in check.detail
    assert "rehearsal" not in check.detail


def test_an_unknown_exception_is_reported_by_class_only(runtime_paths, tmp_path) -> None:
    def broken(_settings):
        raise RuntimeError("could not connect to rehearsal-user:rehearsal-pw@127.0.0.1")

    check = _guard_check(runtime_paths, tmp_path, probe=broken)
    assert not check.passed
    assert "RuntimeError" in check.detail
    assert "rehearsal" not in check.detail


def test_a_production_start_refusal_for_the_price_is_a_failed_check(runtime_paths, tmp_path) -> None:
    def unprepared(_settings):
        raise ValueError(
            "production start refused: the model has no usable price declaration (PRICE_MISSING); register the "
            "price and its attestation (deploy/postgres/04_register_price.sql) before the first start"
        )

    check = _guard_check(runtime_paths, tmp_path, probe=unprepared)
    assert not check.passed and "PRICE_MISSING" in check.detail and "04_register_price.sql" in check.detail


def test_the_default_probe_is_the_services_own_construction_without_an_epoch(monkeypatch) -> None:
    """The check runs `build_budget_guard(start=False)`: not a copy of its rules."""
    monkeypatch.undo()  # the autouse stand-in
    calls = []
    monkeypatch.setattr(preflight, "build_budget_guard", lambda settings, **kw: calls.append(kw) or None)
    preflight._probe_budget_guard(object())
    assert calls == [{"start": False}]


def test_the_preflight_and_the_service_never_disagree_on_the_settings(runtime_paths, tmp_path) -> None:
    """READY while the service refuses must be impossible: over many environments, the check passes exactly
    when the service's own pre-build refusal does not fire (the database part is `build_budget_guard`, shared)."""
    variants = [{}]
    variants += [{name: None} for name in runtime_paths if name.startswith("DASK_BUDGET_")]
    variants += [{"DASK_BUDGET_GUARD_MODE": mode} for mode in ("OFF", "SHADOW", "ENFORCE", "off", " SHADOW ", "")]
    variants += [{"DASK_USAGE_LEDGER_ENABLED": "false"}, {"DASK_CONVERSATION_STORE": "memory"}]
    for override in variants:
        env = {**runtime_paths}
        for name, value in override.items():
            if value is None:
                env.pop(name, None)
            else:
                env[name] = value
        check = _guard_check(env, tmp_path, probe=lambda _s: None)
        assert check.passed == _service_accepts(env), (override, check.detail)


# ------------------------------------------------ OFF outside production (M11-4 R6, N-9)
#
# OFF is the default and is what a development or CI host runs: the service builds no guard and starts. The check used to
# fail there (its success line asked an OFF `Settings` for a budget configuration, which does not exist); production OFF
# is refused by ADR-023 P-1 before that line is reached and still is.


def _non_production(runtime_paths: dict[str, str], **override: str | None) -> dict[str, str]:
    env = {**runtime_paths, "DASK_ENVIRONMENT": "test"}
    for name, value in override.items():
        if value is None:
            env.pop(name, None)
        else:
            env[name] = value
    return env


@pytest.mark.parametrize("mode", ["OFF", None], ids=["explicit OFF", "mode unset"])
def test_outside_production_an_off_guard_passes_and_the_service_starts(runtime_paths, tmp_path, mode) -> None:
    env = _non_production(runtime_paths, DASK_BUDGET_GUARD_MODE=mode)
    for name in [k for k in env if k.startswith("DASK_BUDGET_") and k != "DASK_BUDGET_GUARD_MODE"]:
        del env[name]  # (nothing is required with the guard off)
    seen = []
    check = _guard_check(env, tmp_path, probe=lambda settings: seen.append(settings) or None)
    assert check.passed, check.detail
    assert "mode OFF" in check.detail and "no epoch recorded" in check.detail
    assert len(seen) == 1 and seen[0].budget_guard_mode == "OFF"  # (the probe is still the service's own construction)
    assert "rehearsal-pw" not in check.detail and "must-not-appear" not in check.detail
    assert _service_accepts(env)


def test_outside_production_an_off_guard_passes_with_the_budget_values_left_in_the_file(runtime_paths, tmp_path) -> None:
    env = _non_production(runtime_paths, DASK_BUDGET_GUARD_MODE="OFF")  # (the fixture's values are ignored, not required)
    check = _guard_check(env, tmp_path, probe=lambda _s: None)
    assert check.passed, check.detail
    assert _service_accepts(env)


@pytest.mark.parametrize("mode", ["OFF", None], ids=["explicit OFF", "mode unset"])
def test_in_production_an_off_guard_is_still_refused_by_the_check_and_the_service(runtime_paths, tmp_path, mode) -> None:
    runtime_paths.pop("DASK_BUDGET_GUARD_MODE")
    if mode is not None:
        runtime_paths["DASK_BUDGET_GUARD_MODE"] = mode
    calls = []
    check = _guard_check(runtime_paths, tmp_path, probe=lambda settings: calls.append(settings) or None)
    assert not check.passed
    assert "ADR-023 P-1" in check.detail and "DASK_BUDGET_GUARD_MODE" in check.detail
    assert "G-1" in check.detail and "G-2" in check.detail
    assert calls == []  # (refused before any probe)
    assert not _service_accepts(runtime_paths)


@pytest.mark.parametrize("mode", ["SHADOW", "ENFORCE"])
def test_outside_production_a_complete_guard_passes_and_an_incomplete_one_still_fails(runtime_paths, tmp_path, mode) -> None:
    env = _non_production(runtime_paths, DASK_BUDGET_GUARD_MODE=mode)
    assert _guard_check(env, tmp_path, probe=lambda _s: None).passed and _service_accepts(env)
    for name in (
        "DASK_BUDGET_KRW_PER_USD_CEILING",
        "DASK_BUDGET_UNKNOWN_CALL_PENALTY_USD",
        "DASK_BUDGET_SERVICE_TIER_POLICY",
        "DASK_USAGE_LEDGER_ENABLED",
        "DASK_GENERATION_MODEL",
    ):
        broken = _non_production(runtime_paths, DASK_BUDGET_GUARD_MODE=mode, **{name: None})
        check = _guard_check(broken, tmp_path, probe=lambda _s: None)
        assert not check.passed and name in check.detail, (mode, name, check.detail)
        assert not _service_accepts(broken)


def test_the_preflight_and_the_service_never_disagree_outside_production_either(runtime_paths, tmp_path) -> None:
    """The same sweep as the production one, in a non-production environment: the case that used to disagree (OFF)."""
    variants = [{}]
    variants += [{name: None} for name in runtime_paths if name.startswith("DASK_BUDGET_")]
    variants += [{"DASK_BUDGET_GUARD_MODE": mode} for mode in ("OFF", "SHADOW", "ENFORCE", "off", " SHADOW ", "")]
    variants += [{"DASK_USAGE_LEDGER_ENABLED": "false"}, {"DASK_CONVERSATION_STORE": "memory"}]
    variants += [{"DASK_BUDGET_GUARD_MODE": "OFF", "DASK_CONVERSATION_STORE": "memory"}]
    variants += [{"DASK_BUDGET_GUARD_MODE": None, "DASK_CONVERSATION_STORE": "memory"}]
    for override in variants:
        env = _non_production(runtime_paths, **override)
        check = _guard_check(env, tmp_path, probe=lambda _s: None)
        assert check.passed == _service_accepts(env), (override, check.detail)


@pytest.mark.parametrize("kind", ["world_writable", "untrusted_owner"])
def test_an_off_guard_does_not_loosen_the_untrusted_socket_rule(runtime_paths, tmp_path, monkeypatch, kind) -> None:
    """The order is unchanged: the socket check first, and no probe through a directory that failed it."""
    target, owners = _prepare_socket_directory(kind, tmp_path, monkeypatch)
    env = _non_production(runtime_paths, DASK_BUDGET_GUARD_MODE="OFF", **_socket_url(target))
    checks, calls = _preflight_with_recorded_probe(env, tmp_path, owners)
    assert calls == []
    assert not _component(checks, "conversation database socket").passed
    budget = _component(checks, "monthly budget guard")
    assert not budget.passed and "no connection was attempted" in budget.detail


# ------------------------------------------------ the database probe waits for the socket check (M11-4 review F-G)
#
# The budget check connects to the database with the runtime role. When the database is reached through a socket
# directory, that connection must not be made through a directory the host check has not verified: whoever put a
# socket there would be offered the login. So the check runs after `conversation database socket`, and connects only
# if that check passed.


def _prepare_socket_directory(kind: str, tmp_path: Path, monkeypatch) -> tuple[Path, set[int]]:
    """A socket directory in one of the states the host check judges, and the owners the host trusts."""
    import os

    _allow_tmp_paths(monkeypatch)
    owners = {os.getuid()}
    target = tmp_path / "pgsock"
    if kind == "trusted":
        target.mkdir(mode=0o755)
        target.chmod(0o755)
    elif kind == "world_writable":
        target.mkdir()
        target.chmod(0o777)
    elif kind == "missing":
        pass
    elif kind == "file":
        target.write_text("x", encoding="utf-8")
    elif kind == "untrusted_owner":
        target.mkdir(mode=0o755)
        owners = {0} - {os.getuid()} or {99999}
    else:  # pragma: no cover
        raise AssertionError(kind)
    return target, owners


def _preflight_with_recorded_probe(env, tmp_path: Path, owners, *, via_default: bool = False, monkeypatch=None):
    """Every check, with a probe that only records that it was called. Returns (the checks, the calls)."""
    calls: list[object] = []
    kwargs = {}
    if via_default:
        # The default probe, looked up by name when the check runs: what the real `ExecStartPre` uses.
        monkeypatch.setattr(preflight, "_probe_budget_guard", lambda settings: calls.append(settings) or None)
    else:
        kwargs["budget_guard_probe"] = lambda settings: calls.append(settings) or None
    checks = preflight.run_preflight(
        env,
        python_version=(3, 12),
        run_command=_command,
        import_module=_import,
        corpus_loader=_no_corpus,
        snapshot_resolver=lambda *_a, **_k: str(tmp_path / preflight.KANANA_NANO_2_1B.revision),
        socket_owners=lambda: frozenset(owners),
        **kwargs,
    )
    return checks, calls


def _component(checks, name: str):
    [check] = [c for c in checks if c.component == name]
    return check


@pytest.mark.parametrize("via_default", [False, True], ids=["injected probe", "default probe"])
@pytest.mark.parametrize("kind", ["world_writable", "missing", "file", "untrusted_owner"])
def test_no_connection_is_attempted_through_a_socket_directory_that_failed_the_host_check(
    runtime_paths, tmp_path, monkeypatch, kind, via_default
) -> None:
    target, owners = _prepare_socket_directory(kind, tmp_path, monkeypatch)
    env = {**runtime_paths, **_socket_url(target)}

    checks, calls = _preflight_with_recorded_probe(env, tmp_path, owners, via_default=via_default, monkeypatch=monkeypatch)

    assert calls == []  # the database was not approached
    socket_check = _component(checks, "conversation database socket")
    assert not socket_check.passed and "database socket directory" in socket_check.detail
    budget = _component(checks, "monthly budget guard")
    assert not budget.passed  # a check that did not run is not a pass
    assert "no connection was attempted" in budget.detail and "G-1" in budget.detail
    assert str(target) not in budget.detail  # (the directory is the socket check's to name)


@pytest.mark.parametrize("via_default", [False, True], ids=["injected probe", "default probe"])
def test_the_probe_runs_once_a_socket_directory_passed_the_host_check(runtime_paths, tmp_path, monkeypatch, via_default) -> None:
    target, owners = _prepare_socket_directory("trusted", tmp_path, monkeypatch)
    env = {**runtime_paths, **_socket_url(target)}

    checks, calls = _preflight_with_recorded_probe(env, tmp_path, owners, via_default=via_default, monkeypatch=monkeypatch)

    assert len(calls) == 1
    assert _component(checks, "conversation database socket").passed
    assert _component(checks, "monthly budget guard").passed, _component(checks, "monthly budget guard").detail


def test_the_probe_runs_for_a_loopback_database_where_there_is_no_directory_to_distrust(runtime_paths, tmp_path) -> None:
    checks, calls = _preflight_with_recorded_probe(runtime_paths, tmp_path, set())  # (the fixture's URL is loopback TCP)

    assert len(calls) == 1
    assert "loopback TCP" in _component(checks, "conversation database socket").detail
    assert _component(checks, "monthly budget guard").passed


def test_the_budget_check_comes_after_the_socket_check_in_the_report(runtime_paths, tmp_path) -> None:
    checks, _ = _preflight_with_recorded_probe(runtime_paths, tmp_path, set())
    names = [c.component for c in checks]
    assert names.index("conversation database socket") < names.index("monthly budget guard")


@pytest.mark.parametrize("kind", ["world_writable", "untrusted_owner"])
def test_the_socket_check_and_the_settings_failures_are_reported_as_before(runtime_paths, tmp_path, monkeypatch, kind) -> None:
    """Skipping the probe changes nothing else: the socket check says what it always said, the settings-level rules of
    the budget check still apply before the connection would be made, and nothing but the budget check is added."""
    target, owners = _prepare_socket_directory(kind, tmp_path, monkeypatch)
    env = {**runtime_paths, **_socket_url(target)}
    before = {c.component: (c.passed, c.detail) for c in _preflight_with_recorded_probe(env, tmp_path, owners)[0]}
    expected = {"world_writable": "world-writable", "untrusted_owner": "owned by an account other than root or postgres"}[kind]
    assert expected in before["conversation database socket"][1]
    assert [name for name, (passed, _) in before.items() if not passed] == [
        "conversation database socket",
        "monthly budget guard",
    ]
    # a settings-level failure is still named, not hidden behind the skipped connection
    broken = {k: v for k, v in env.items() if k != "DASK_BUDGET_KRW_PER_USD_CEILING"}
    checks, calls = _preflight_with_recorded_probe(broken, tmp_path, owners)
    assert calls == []
    assert "DASK_BUDGET_KRW_PER_USD_CEILING" in _component(checks, "monthly budget guard").detail


@pytest.mark.parametrize(("kind", "expected_calls"), [("world_writable", []), ("trusted", [{"start": False}])])
def test_the_real_probe_reaches_the_guard_construction_only_through_a_trusted_directory(
    runtime_paths, tmp_path, monkeypatch, kind, expected_calls
) -> None:
    """The default probe itself (not a stand-in for it): `build_budget_guard` is what opens the connection."""
    monkeypatch.undo()  # the autouse stand-in for the probe
    target, owners = _prepare_socket_directory(kind, tmp_path, monkeypatch)
    calls: list[dict] = []
    monkeypatch.setattr(preflight, "build_budget_guard", lambda settings, **kw: calls.append(kw) or None)
    preflight.run_preflight(
        {**runtime_paths, **_socket_url(target)},
        python_version=(3, 12),
        run_command=_command,
        import_module=_import,
        corpus_loader=_no_corpus,
        snapshot_resolver=lambda *_a, **_k: str(tmp_path / preflight.KANANA_NANO_2_1B.revision),
        socket_owners=lambda: frozenset(owners),
    )
    assert calls == expected_calls


def test_socket_check_resolves_shared_root_alias(tmp_path, monkeypatch):
    shared = tmp_path / "physical"
    shared.mkdir()
    alias = tmp_path / "alias"
    alias.symlink_to(shared, target_is_directory=True)
    monkeypatch.setattr(preflight, "_SHARED_WRITABLE_ROOTS", (str(alias),))
    problem = preflight._socket_directory_problem(str(shared), frozenset({shared.stat().st_uid}))
    assert problem and "shared writable location" in problem
