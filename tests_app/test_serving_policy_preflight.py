"""ADR-011 in `scripts/deploy/preflight.py`.

Preflight used to read the corpus through `load_corpus_package` unless the
active-only policy was on, so it never looked at a serving policy: a package that
declared one, or that lacked a required one, passed preflight and failed at
ExecStart. It now calls the service's own `bootstrap.load_corpus` with the service's
own settings, always (ADR-011 §3.10).

The fixtures and the host stand-ins come from `test_deploy_preflight.py`.
"""

from __future__ import annotations

import re
from pathlib import Path

import pytest

from dask.composition_root.bootstrap import load_corpus
from tests_app.test_deploy_preflight import (  # noqa: F401  (fixtures are used by name)
    _command,
    _import,
    no_database_in_preflight_tests,
    preflight,
    runtime_paths,
    shared_python_runtime,
)
from tests_app.test_serving_policy_loading import (
    A,
    B,
    C,
    DECL,
    EXCL,
    FORK,
    HOLD,
    REFUSALS,
    declaration,
    jl,
    package,
    policy,
    sha,
)

STALE = "STALE_ACADEMIC_YEAR"


def run(runtime_paths, tmp_path: Path, manifest: Path, *, loader=load_corpus, **env):
    """Every preflight check, with the host stubbed; returns (the corpus check, all checks)."""
    environ = {**runtime_paths, "DASK_CORPUS_MANIFEST_PATH": str(manifest), **env}
    checks = preflight.run_preflight(
        environ,
        python_version=(3, 12),
        run_command=_command,
        import_module=_import,
        corpus_loader=loader,
        snapshot_resolver=lambda *_a, **_k: str(tmp_path / preflight.KANANA_NANO_2_1B.revision),
    )
    return next(check for check in checks if check.component == "corpus"), checks


def as_env(loader_settings: dict) -> dict[str, str]:
    """A `REFUSALS` case's loader settings as the DASK_* variables an operator would set."""
    env = {}
    if loader_settings.get("exclusions_required"):
        env["DASK_CORPUS_EXCLUSIONS_REQUIRED"] = "true"
    if loader_settings.get("serving_policy_sha256"):
        env["DASK_CORPUS_SERVING_POLICY_SHA256"] = loader_settings["serving_policy_sha256"]
    return env


# ------------------------------------------------------- the default stays as it was


def test_without_a_policy_the_output_is_the_one_preflight_always_had(runtime_paths, tmp_path) -> None:
    manifest = package(tmp_path)
    off, checks = run(runtime_paths, tmp_path, manifest)
    assert off.passed and off.detail == "manifest/raw integrity valid; documents=3"
    assert all(check.passed for check in checks)
    on, _ = run(runtime_paths, tmp_path, manifest, DASK_CORPUS_ACTIVE_ONLY="true")
    assert on.passed and on.detail == (
        "manifest/raw integrity valid; active selection applied; documents=3; active=2; superseded=1"
    )


def test_the_service_settings_reach_the_loader_exactly(runtime_paths, tmp_path) -> None:
    manifest = package(tmp_path)
    d_bytes = policy(tmp_path, (C, HOLD))
    seen: list[tuple[Path, dict]] = []

    def spy(path, **settings):
        seen.append((path, settings))
        return load_corpus(path, **settings)

    corpus, _ = run(
        runtime_paths, tmp_path, manifest, loader=spy,
        DASK_CORPUS_ACTIVE_ONLY="true",
        DASK_CORPUS_EXCLUSIONS_REQUIRED="true",
        DASK_CORPUS_SERVING_POLICY_SHA256=sha(d_bytes),
    )
    assert corpus.passed
    assert seen == [(manifest, {
        "active_only": True, "exclusions_required": True, "serving_policy_sha256": sha(d_bytes),
    })]
    seen.clear()
    run(runtime_paths, tmp_path, manifest, loader=spy, DASK_CORPUS_EXCLUSIONS_REQUIRED="true")
    assert seen[0][1] == {
        "active_only": False, "exclusions_required": True, "serving_policy_sha256": None,
    }


# ------------------------------------------------------------ the applied policy


@pytest.mark.parametrize(
    ("active_only", "excluded", "expected"),
    [
        (False, [(A, STALE), (C, HOLD)], "documents=3; excluded=2; active=3; superseded=0; served=1"),
        (True, [(A, STALE), (C, HOLD)], "documents=3; excluded=2; active=2; superseded=1; served=1"),
        (True, [(C, HOLD)], "documents=3; excluded=1; active=2; superseded=1; served=1"),
        (False, [(C, HOLD)], "documents=3; excluded=1; active=3; superseded=0; served=2"),
    ],
)
@pytest.mark.parametrize("pinned", [False, True])
def test_an_applied_policy_is_reported_in_the_adr_011_format(
    runtime_paths, tmp_path, active_only, excluded, expected, pinned
) -> None:
    manifest = package(tmp_path)
    d_bytes = policy(tmp_path, *excluded)
    f_bytes = (tmp_path / EXCL).read_bytes()
    env = {"DASK_CORPUS_EXCLUSIONS_REQUIRED": "true"}
    if pinned:
        env["DASK_CORPUS_SERVING_POLICY_SHA256"] = sha(d_bytes)
    if active_only:
        env["DASK_CORPUS_ACTIVE_ONLY"] = "true"

    corpus, checks = run(runtime_paths, tmp_path, manifest, **env)

    assert corpus.passed and all(check.passed for check in checks)
    assert corpus.detail == (
        f"serving_policy=enforced; declaration_sha256={sha(d_bytes)[:12]}; "
        f"exclusions_sha256={sha(f_bytes)[:12]}; entries={len(excluded)}; "
        f"pin={'matched' if pinned else 'unset'}; {expected}"
    )
    assert sha(d_bytes) not in corpus.detail and sha(f_bytes) not in corpus.detail  # prefixes only


# --------------------------------------------------- the gap this step closes


def test_a_declared_policy_is_refused_even_with_active_only_off(runtime_paths, tmp_path) -> None:
    manifest = package(tmp_path)
    policy(tmp_path, (C, HOLD))
    corpus, _ = run(runtime_paths, tmp_path, manifest)  # REQUIRED unset, active-only unset
    assert not corpus.passed
    assert "P1" in corpus.detail and "DECLARATION_NOT_ENFORCED" in corpus.detail


def test_a_required_policy_the_package_lacks_is_refused_with_active_only_off(runtime_paths, tmp_path) -> None:
    manifest = package(tmp_path)
    corpus, _ = run(runtime_paths, tmp_path, manifest, DASK_CORPUS_EXCLUSIONS_REQUIRED="true")
    assert not corpus.passed
    assert "P3" in corpus.detail and "DECLARATION_MISSING" in corpus.detail


@pytest.mark.parametrize("case", list(REFUSALS))
@pytest.mark.parametrize("active_only", [False, True])
def test_a_refused_policy_fails_the_corpus_check_with_verdict_and_code(
    runtime_paths, tmp_path, case, active_only
) -> None:
    manifest = package(tmp_path)
    setup, verdict = REFUSALS[case]
    env = as_env(setup(tmp_path))
    if active_only:
        env["DASK_CORPUS_ACTIVE_ONLY"] = "true"
    corpus, _ = run(runtime_paths, tmp_path, manifest, **env)
    assert not corpus.passed
    assert re.search(rf"\b{verdict}\b", corpus.detail), corpus.detail  # the verdict is readable
    assert re.search(r"\b[A-Z][A-Z_]{5,}\b", corpus.detail)  # and so is a cause code


def test_no_served_document_fails_the_corpus_check(runtime_paths, tmp_path) -> None:
    manifest = package(tmp_path, [(A, "2026-01-01", None), (B, "2026-03-01", A)])
    policy(tmp_path, (B, HOLD))
    corpus, _ = run(
        runtime_paths, tmp_path, manifest,
        DASK_CORPUS_EXCLUSIONS_REQUIRED="true", DASK_CORPUS_ACTIVE_ONLY="true",
    )
    assert not corpus.passed and "X8" in corpus.detail and "NO_SERVED_DOCUMENTS" in corpus.detail


def test_a_malformed_pin_fails_on_the_settings_rule(runtime_paths, tmp_path) -> None:
    manifest = package(tmp_path)
    policy(tmp_path, (C, HOLD))
    corpus, _ = run(
        runtime_paths, tmp_path, manifest,
        DASK_CORPUS_EXCLUSIONS_REQUIRED="true", DASK_CORPUS_SERVING_POLICY_SHA256="A" * 64,
    )
    assert not corpus.passed and "S0" in corpus.detail and "PIN_NOT_SHA256" in corpus.detail


def test_the_active_selection_is_still_refused_after_a_valid_policy(runtime_paths, tmp_path) -> None:
    manifest = package(tmp_path, FORK)
    policy(tmp_path, (C, HOLD))
    corpus, _ = run(
        runtime_paths, tmp_path, manifest,
        DASK_CORPUS_EXCLUSIONS_REQUIRED="true", DASK_CORPUS_ACTIVE_ONLY="true",
    )
    assert not corpus.passed and "active selection is refused" in corpus.detail


def test_the_m_series_is_still_judged_before_the_policy(runtime_paths, tmp_path) -> None:
    manifest = package(tmp_path)
    (tmp_path / "raw" / f"{C}.pdf").write_bytes(b"tampered")
    policy(tmp_path, (C, HOLD))
    (tmp_path / DECL).write_bytes(b"{ garbage")
    corpus, _ = run(runtime_paths, tmp_path, manifest, DASK_CORPUS_EXCLUSIONS_REQUIRED="true")
    assert not corpus.passed and "corpus package is invalid" in corpus.detail
    assert "P4" not in corpus.detail  # the policy was never reached


def test_a_policy_failure_does_not_hide_or_cause_other_failures(runtime_paths, tmp_path) -> None:
    manifest = package(tmp_path)
    policy(tmp_path, (C, HOLD))
    _, checks = run(runtime_paths, tmp_path, manifest)  # P1: not enforced
    failed = [check.component for check in checks if not check.passed]
    assert failed == ["corpus"]
