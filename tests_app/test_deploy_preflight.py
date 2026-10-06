"""Deterministic tests for the host deployment preflight."""

from __future__ import annotations

import importlib.util
import subprocess
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest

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
    hwp = tmp_path / "python"
    hwp.write_text("stub", encoding="utf-8")
    hwp.chmod(0o755)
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
        "DASK_HWP_PYTHON_PATH": str(hwp),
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


def _command(command, **_kwargs):
    if command[-1] == "-v":
        return subprocess.CompletedProcess(command, 1, b"", b"pdftotext version 22.02.0\n")
    return subprocess.CompletedProcess(command, 0, b"3.10\t0.1b15\n", b"")


def _import(name: str):
    assert name == "torch"
    cuda = SimpleNamespace(
        is_available=lambda: True,
        device_count=lambda: 1,
        get_device_name=lambda _index: "test GPU",
    )
    return SimpleNamespace(cuda=cuda, empty=lambda *_args, **_kwargs: object())


def test_ready_contract_passes_without_loading_the_model(runtime_paths, tmp_path) -> None:
    revision = preflight.KANANA_NANO_2_1B.revision
    checks = preflight.run_preflight(
        runtime_paths,
        python_version=(3, 12),
        run_command=_command,
        import_module=_import,
        corpus_loader=lambda _path: (object(), object()),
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
        corpus_loader=lambda _path: (object(), object()),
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
        corpus_loader=lambda _path: (),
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
        return subprocess.CompletedProcess(command, 0, b"3.10\t0.1b14\n", b"")

    checks = preflight.run_preflight(
        runtime_paths,
        python_version=(3, 12),
        run_command=wrong_command,
        import_module=_import,
        corpus_loader=lambda _path: (),
        snapshot_resolver=lambda *_args, **_kwargs: str(tmp_path / "moving-main"),
    )
    failed = {check.component for check in checks if not check.passed}
    assert {"Kanana snapshot", "PDF parser", "HWP parser"} <= failed


def test_missing_parser_is_not_ready(runtime_paths, tmp_path) -> None:
    runtime_paths["DASK_HWP_PYTHON_PATH"] = str(tmp_path / "missing-python")
    checks = preflight.run_preflight(
        runtime_paths,
        python_version=(3, 12),
        run_command=_command,
        import_module=_import,
        corpus_loader=lambda _path: (),
        snapshot_resolver=lambda *_args, **_kwargs: str(
            tmp_path / preflight.KANANA_NANO_2_1B.revision
        ),
    )
    assert not next(check for check in checks if check.component == "HWP parser").passed


def test_corpus_failure_is_reported(runtime_paths, tmp_path) -> None:
    def bad_corpus(_path):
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
        corpus_loader=lambda _path: (),
        snapshot_resolver=lambda *_args, **_kwargs: str(
            tmp_path / preflight.KANANA_NANO_2_1B.revision
        ),
    )
    result = next(check for check in checks if check.component == "python")
    assert not result.passed
    assert str(preflight._SHARED_PYTHON_ROOT) in result.detail


def test_hwp_parser_rejects_non_310_python(runtime_paths, tmp_path) -> None:
    def python_312_parser(command, **_kwargs):
        if command[-1] == "-v":
            return subprocess.CompletedProcess(
                command, 1, b"", b"pdftotext version 22.02.0\n"
            )
        return subprocess.CompletedProcess(command, 0, b"3.12\t0.1b15\n", b"")

    checks = preflight.run_preflight(
        runtime_paths,
        python_version=(3, 12),
        run_command=python_312_parser,
        import_module=_import,
        corpus_loader=lambda _path: (),
        snapshot_resolver=lambda *_args, **_kwargs: str(
            tmp_path / preflight.KANANA_NANO_2_1B.revision
        ),
    )
    result = next(check for check in checks if check.component == "HWP parser")
    assert not result.passed
    assert "CPython 3.10" in result.detail


def _triton_check(env, tmp_path):
    checks = preflight.run_preflight(
        env,
        python_version=(3, 12),
        run_command=_command,
        import_module=_import,
        corpus_loader=lambda _path: (),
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
