"""Deterministic tests for the host deployment preflight."""

from __future__ import annotations

import importlib.util
import subprocess
import sys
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
    checks = _store_preflight({**runtime_paths, "DASK_DATABASE_URL": _STORE["DASK_DATABASE_URL"]}, tmp_path)
    assert all(check.passed for check in checks)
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
    assert _socket_check(runtime_paths, tmp_path, {0}) == []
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
