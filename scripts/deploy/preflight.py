#!/usr/bin/env python3
"""Fail-closed host runtime checks performed before D-ask starts.

This intentionally does not construct the application or load Kanana.  The
application factory owns the expensive model/index bootstrap; this preflight
only proves that its immutable inputs and native dependencies are available.
"""

from __future__ import annotations

import os
import pwd
import re
import stat
import subprocess
import sys
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from pathlib import Path
from types import ModuleType

from dask.composition_root.bootstrap import LoadedCorpus, load_corpus
from dask.composition_root.config import Settings, database_socket_directory, load_settings
from dask.composition_root.corpus_check import serving_policy_summary
from dask.composition_root.wiring import build_budget_guard, build_parser, require_budget_guard_for_serving
from dask.errors import SystemFailure
from dask.infrastructure.embedding.frozen_candidate import KANANA_NANO_2_1B
from dask.infrastructure.parsing.p0_compatible import (
    P0_PDFTOTEXT_VERSION,
    P0_PYHWP_VERSION,
)
from dask.knowledge.parsing import DocumentParserPort

_PDF_VERSION = re.compile(r"^pdftotext version (\S+)", re.MULTILINE)
_HWP_PROBE = (
    "import importlib.metadata as m, sys; "
    "from hwp5.hwp5proc import main; "
    "print(f'{sys.version_info.major}.{sys.version_info.minor}"
    "\\t{m.version(\"pyhwp\")}\\t{sys.prefix}')"
)
_SERVING_DEVICES = ("cuda", "mps")
_SHARED_PYTHON_ROOT = Path("/opt/dask/python")

# Said by every failed "monthly budget guard" check (M11-4 S11, ADR-023 §3.6/§3.7): the way to a green check is not
# a different environment file but the gates that decide its values. Nothing here confirms a value.
BUDGET_GATE_NOTICE = (
    "do not deploy this release to production before the G-1 probe has passed and the G-2 production-activation "
    "approval is recorded (deploy/README.md 'Monthly budget guard'; there is no way to switch the guard off)"
)


def _probe_budget_guard(settings: Settings):
    """The start-up's own guard construction, run without recording an epoch (`build_budget_guard(start=False)`)."""
    return build_budget_guard(settings, start=False)


@dataclass(frozen=True, slots=True)
class Check:
    component: str
    passed: bool
    detail: str


def _required(environ: Mapping[str, str], name: str) -> str:
    value = environ.get(name, "").strip()
    if not value:
        raise ValueError(f"{name} is required")
    return value


def _absolute_file(environ: Mapping[str, str], name: str, *, executable: bool = False) -> Path:
    path = Path(_required(environ, name))
    if not path.is_absolute():
        raise ValueError(f"{name} must be an absolute path")
    if not path.is_file():
        raise ValueError(f"{name} does not name a regular file")
    if executable and not os.access(path, os.X_OK):
        raise ValueError(f"{name} is not executable")
    return path


def _absolute_directory(environ: Mapping[str, str], name: str) -> Path:
    path = Path(_required(environ, name))
    if not path.is_absolute():
        raise ValueError(f"{name} must be an absolute path")
    if not path.is_dir():
        raise ValueError(f"{name} does not name a directory")
    return path


def _writable_directory(environ: Mapping[str, str], name: str) -> Path:
    path = _absolute_directory(environ, name)
    # Preflight runs as the service account inside the unit's sandbox, so this
    # also fails when the path is missing from ReadWritePaths (read-only mount).
    if not os.access(path, os.R_OK | os.W_OK | os.X_OK):
        raise ValueError(f"{name} is not writable by the service account")
    return path


_SHARED_WRITABLE_ROOTS = ("/tmp", "/var/tmp", "/dev/shm")


def _trusted_socket_owners() -> frozenset[int]:
    """Who may own the directory a database socket lives in: root, and the `postgres` account."""
    owners = {0}
    try:
        owners.add(pwd.getpwnam("postgres").pw_uid)
    except KeyError:
        pass
    return frozenset(owners)


def _socket_directory_problem(directory: str, trusted_owners: frozenset[int]) -> str | None:
    """Why a database socket directory cannot be trusted, or `None`.

    A client that connects to `<directory>/.s.PGSQL.<port>` trusts whoever created that file. So
    the directory (resolved through symlinks) must exist, must not be under a shared writable
    location, must be owned by root or the PostgreSQL account, must not be world-writable, and no
    ancestor may be world-writable without the sticky bit (anyone could then replace the directory).
    """
    real = os.path.realpath(directory)
    if any(real == root or real.startswith(root + "/") for root in map(os.path.realpath, _SHARED_WRITABLE_ROOTS)):
        return "resolves under a shared writable location (/tmp, /var/tmp, /dev/shm)"
    try:
        info = os.stat(real)
    except OSError:
        return "does not exist"
    if not stat.S_ISDIR(info.st_mode):
        return "is not a directory"
    if info.st_uid not in trusted_owners:
        return "is owned by an account other than root or postgres"
    if info.st_mode & stat.S_IWOTH:
        return "is world-writable"
    parent = os.path.dirname(real)
    while parent and parent != os.path.dirname(parent):
        mode = os.stat(parent).st_mode
        if mode & stat.S_IWOTH and not mode & stat.S_ISVTX:
            return "has a world-writable ancestor without the sticky bit"
        parent = os.path.dirname(parent)
    return None


def run_preflight(
    environ: Mapping[str, str] | None = None,
    *,
    python_version: tuple[int, int] | None = None,
    base_python_executable: str | Path | None = None,
    run_command: Callable[..., subprocess.CompletedProcess[bytes]] = subprocess.run,
    import_module: Callable[[str], ModuleType] | None = None,
    corpus_loader: Callable[..., LoadedCorpus] = load_corpus,
    parser_factory: Callable[[Settings], DocumentParserPort] = build_parser,
    snapshot_resolver: Callable[..., str] | None = None,
    socket_owners: Callable[[], frozenset[int]] = _trusted_socket_owners,
    budget_guard_probe: Callable[[Settings], object | None] | None = None,
) -> list[Check]:
    """Return every check result; dependency failures never become PASS."""
    env = os.environ if environ is None else environ
    version = python_version or (sys.version_info.major, sys.version_info.minor)
    importer = import_module
    if importer is None:
        from importlib import import_module as importer

    checks: list[Check] = []

    def record(component: str, operation: Callable[[], str]) -> bool:
        try:
            detail = operation()
        except Exception as exc:  # noqa: BLE001 - native/provider probes are a boundary
            checks.append(Check(component, False, str(exc) or type(exc).__name__))
            return False
        checks.append(Check(component, True, detail))
        return True

    def supported_python() -> str:
        if version != (3, 12):
            raise ValueError(f"Python 3.12 required, found {version[0]}.{version[1]}")
        configured_base = base_python_executable
        if configured_base is None:
            configured_base = getattr(sys, "_base_executable", sys.executable)
        base = Path(configured_base).resolve(strict=True)
        if not base.is_relative_to(_SHARED_PYTHON_ROOT):
            raise ValueError(
                f"base interpreter must resolve under {_SHARED_PYTHON_ROOT}, found {base}"
            )
        return f"Python 3.12; shared base={base}"

    record("python", supported_python)

    record("OPENAI_API_KEY", lambda: "SET" if _required(env, "OPENAI_API_KEY") else "SET")
    record("generation model", lambda: _required(env, "DASK_GENERATION_MODEL"))

    def public_access_contract() -> str:
        _required(env, "DASK_ENVIRONMENT")
        resolved = load_settings(env)
        if resolved.environment != "production":
            raise ValueError("DASK_ENVIRONMENT must resolve to production")
        # Settings validates the secret without exposing it, exact origins and
        # ADR-008's production-fixed rate/upload values.
        if resolved.admin_bearer_secret is None:
            raise ValueError("DASK_ADMIN_BEARER_SECRET is required in production")
        return (
            "admin secret VALID; exact CORS configured; "
            "global rate 60/60s; upload max 10485760 bytes"
        )

    record("public access contract", public_access_contract)

    def database_socket() -> str:
        # Only for a PostgreSQL store reached through a local socket: the URL rules are in
        # `Settings` (already checked above); this looks at the directory on the host.
        settings = load_settings(env)
        directory = database_socket_directory(settings.database_url or "")
        if directory is None:
            return "loopback TCP; no socket directory"
        problem = _socket_directory_problem(directory, socket_owners())
        if problem is not None:
            raise ValueError(f"database socket directory {directory} {problem}")
        return f"{directory} root/postgres-owned, not world-writable"

    try:
        store_settings = load_settings(env)
    except Exception:  # noqa: BLE001 - reported by "public access contract"
        store_settings = None
    # True when there is nothing to distrust (not a PostgreSQL store, or settings that did not load: the access
    # contract above reports those) or when the directory was verified. The budget check below connects to the
    # database only on True: a connection through a directory this host does not trust would offer the runtime
    # role's login to whoever put a socket there (M11-4 review F-G).
    socket_trusted = True
    if store_settings is not None and store_settings.conversation_store == "postgres":
        socket_trusted = record("conversation database socket", database_socket)

    def monthly_budget_guard() -> str:
        # The same three steps the service takes before it builds anything (ADR-023 P-1, M11-4 S9), in that order:
        # `load_settings` (every missing or malformed budget value, with the variable named), the production
        # invariant `require_budget_guard_for_serving` (a guard that is on, a ledger that is on), and
        # `build_budget_guard` — database marker, exact revision 0004, the least-privileged role, and in
        # production a registered, attested price for the model — run without recording an epoch. A check that
        # passes here is a start that is not refused for these reasons; it never says READY for a service
        # that would refuse (tests_app/test_deploy_preflight.py pairs each failure with the service's own refusal).
        try:
            resolved = load_settings(env)
            require_budget_guard_for_serving(resolved)
            if not socket_trusted:
                # Everything that needs no connection was checked above; the connection is not made. The check
                # fails (a check that did not run is never a pass) and names the check that decides it.
                raise ValueError(
                    "database check not run: the conversation database socket check failed, so no connection "
                    "was attempted"
                )
            handle = (budget_guard_probe or _probe_budget_guard)(resolved)
        except Exception as exc:  # noqa: BLE001 - a store failure carries its own redacted message
            # Settings and store failures word themselves without a URL, role or value; anything else is named by class only.
            if isinstance(exc, (ValueError, SystemFailure)) and str(exc):
                message = str(exc)
            else:
                message = f"{type(exc).__name__} while checking the budget guard"
            raise ValueError(f"{message}; {BUDGET_GATE_NOTICE}") from None
        if handle is not None:
            close = getattr(handle, "close", None)
            if callable(close):
                close()
        if resolved.budget_guard_mode == "OFF":
            # Reachable only outside production (`require_budget_guard_for_serving` refuses OFF there, ADR-023 P-1):
            # the service builds no guard either, and `budget_config()` has nothing to return while the guard is OFF.
            return "mode OFF (not production: the service builds no guard); no budget configuration to check; no epoch recorded"
        return (
            f"mode {resolved.budget_guard_mode}; monthly budget {resolved.budget_config().monthly_budget_krw} KRW; "
            "settings complete; schema revision, database role and model price declaration accepted by "
            "the service's own start-up checks; no epoch recorded"
        )

    record("monthly budget guard", monthly_budget_guard)


    def embedding_contract() -> str:
        value = _required(env, "DASK_EMBEDDING_DEVICE")
        # `mps` is the MacBook host (M12-0); `cpu` and anything else stay refused, so a
        # misconfigured host never starts on a device nobody chose for it.
        if value not in _SERVING_DEVICES:
            raise ValueError("DASK_EMBEDDING_DEVICE must be exactly cuda or mps")
        candidate = _required(env, "DASK_EMBEDDING_CANDIDATE_ID")
        if candidate != KANANA_NANO_2_1B.candidate_id:
            raise ValueError(
                "DASK_EMBEDDING_CANDIDATE_ID must select the frozen Kanana candidate"
            )
        offline = _required(env, "DASK_EMBEDDING_LOCAL_FILES_ONLY").lower()
        if offline not in {"true", "1"}:
            raise ValueError("DASK_EMBEDDING_LOCAL_FILES_ONLY must be true")
        if _required(env, "HF_HUB_OFFLINE") != "1":
            raise ValueError("HF_HUB_OFFLINE must be exactly 1")
        if _required(env, "TRANSFORMERS_OFFLINE") != "1":
            raise ValueError("TRANSFORMERS_OFFLINE must be exactly 1")
        return f"{value}; frozen Kanana; local files only"

    embedding_ok = record("embedding contract", embedding_contract)

    def retrieval_contract() -> str:
        value = _required(env, "DASK_RETRIEVAL_MODE")
        if value != "DENSE":
            raise ValueError("DASK_RETRIEVAL_MODE must be exactly DENSE")
        return value

    record("retrieval mode", retrieval_contract)

    def cuda() -> str:
        torch = importer("torch")
        if not bool(torch.cuda.is_available()):
            raise ValueError("torch reports CUDA unavailable")
        count = int(torch.cuda.device_count())
        if count < 1:
            raise ValueError("torch reports zero CUDA devices")
        name = str(torch.cuda.get_device_name(0))
        # Force creation on the selected device without loading the model.
        torch.empty(1, device="cuda")
        return f"available; devices={count}; selected={name}"

    def mps() -> str:
        torch = importer("torch")
        if not bool(torch.backends.mps.is_available()):
            raise ValueError("torch reports MPS unavailable")
        # Force creation on the selected device without loading the model.
        torch.empty(1, device="mps")
        return "available"

    def triton_cache() -> str:
        # ProtectHome=true makes Triton's default (~/.triton) unusable, so the
        # CUDA runtime needs an explicit writable cache outside the home tree.
        return f"{_writable_directory(env, 'TRITON_CACHE_DIR')} writable"

    if embedding_ok:
        if env.get("DASK_EMBEDDING_DEVICE", "").strip() == "mps":
            # No Triton on Apple silicon, so the Triton cache check does not apply.
            record("MPS", mps)
        else:
            record("CUDA", cuda)
            record("Triton cache", triton_cache)

    cache: Path | None = None
    try:
        cache = _absolute_directory(env, "DASK_EMBEDDING_CACHE_DIR")
    except Exception as exc:  # noqa: BLE001 - rendered as a normal failed check
        checks.append(Check("Kanana snapshot", False, str(exc)))
    else:
        def snapshot() -> str:
            hf_home = _absolute_directory(env, "HF_HOME")
            if hf_home.resolve() != cache.resolve():
                raise ValueError("HF_HOME and DASK_EMBEDDING_CACHE_DIR must identify one cache")
            resolver = snapshot_resolver
            if resolver is None:
                resolver = importer("huggingface_hub").snapshot_download
            resolved = Path(
                resolver(
                    KANANA_NANO_2_1B.model,
                    revision=KANANA_NANO_2_1B.revision,
                    cache_dir=str(cache),
                    local_files_only=True,
                )
            )
            if resolved.name != KANANA_NANO_2_1B.revision:
                raise ValueError("cached snapshot path does not identify the frozen revision")
            return f"{KANANA_NANO_2_1B.model}@{KANANA_NANO_2_1B.revision} cached"

        record("Kanana snapshot", snapshot)

    def pdf_parser() -> str:
        executable = _absolute_file(env, "DASK_PDFTOTEXT_PATH", executable=True)
        result = run_command(
            [str(executable), "-v"], capture_output=True, check=False, timeout=15
        )
        banner = (result.stdout + result.stderr).decode("utf-8", errors="replace")
        found = _PDF_VERSION.search(banner)
        if found is None:
            raise ValueError("cannot determine pdftotext version")
        if found.group(1) != P0_PDFTOTEXT_VERSION:
            raise ValueError(
                f"pdftotext {P0_PDFTOTEXT_VERSION} required, found {found.group(1)}"
            )
        return f"pdftotext {found.group(1)}"

    record("PDF parser", pdf_parser)

    def hwp_parser() -> str:
        # Single-runtime contract (ADR-006): pyhwp lives in the application's
        # own release venv. DASK_HWP_PYTHON_PATH is normally unset (the adapter
        # then uses sys.executable); if set it must still be that same
        # environment, so a leftover separate CPython 3.10 parser is rejected.
        # Read through Settings so preflight and the runtime share one meaning:
        # unset, empty and whitespace-only all mean "the application interpreter".
        configured = load_settings(env).hwp_python_path
        if configured:
            interpreter = _absolute_file(env, "DASK_HWP_PYTHON_PATH", executable=True)
        else:
            interpreter = Path(sys.executable)
        result = run_command(
            [str(interpreter), "-c", _HWP_PROBE],
            capture_output=True,
            check=False,
            timeout=15,
        )
        output = result.stdout.decode("utf-8", errors="replace").strip()
        if result.returncode != 0 or not output:
            raise ValueError("Python/pyhwp version/module/entrypoint probe failed")
        try:
            parser_python, found, parser_prefix = output.split("\t", maxsplit=2)
        except ValueError as exc:
            raise ValueError(
                "cannot determine HWP parser Python, pyhwp version and environment"
            ) from exc
        if Path(parser_prefix).resolve() != Path(sys.prefix).resolve():
            raise ValueError(
                "HWP parser must run in the application runtime environment "
                f"({sys.prefix}); DASK_HWP_PYTHON_PATH selects {parser_prefix}"
            )
        if parser_python != "3.12":
            raise ValueError(f"HWP parser requires CPython 3.12, found {parser_python}")
        if found != P0_PYHWP_VERSION:
            raise ValueError(f"pyhwp {P0_PYHWP_VERSION} required, found {found}")
        return (
            f"application runtime CPython {parser_python}; pyhwp {found}; "
            "hwp5proc importable"
        )

    record("HWP parser", hwp_parser)

    def hwpx_parser() -> str:
        # The production parser, built the way the service and corpus_check build it
        # (ADR-012 §3.3). HWPX needs no external tool: it is read with the standard
        # library, so there is nothing to probe but the wiring itself.
        supported = parser_factory(load_settings(env)).supported_source_types
        if "HWPX" not in supported:
            raise ValueError("the production parser does not support HWPX")
        return (
            "standard library (zipfile, xml.etree); no external tool; "
            f"production parser supports {'/'.join(sorted(supported))}"
        )

    record("HWPX parser", hwpx_parser)

    def txt_parser() -> str:
        # The same production parser (ADR-013 §3.3). TXT needs no external tool and
        # no timeout: it is a bounded in-memory decode, so there is only the wiring
        # to probe.
        supported = parser_factory(load_settings(env)).supported_source_types
        if "TXT" not in supported:
            raise ValueError("the production parser does not support TXT")
        return (
            "standard library (UTF-8 decode); no external tool; "
            f"production parser supports {'/'.join(sorted(supported))}"
        )

    record("TXT parser", txt_parser)

    def corpus() -> str:
        manifest = _absolute_file(env, "DASK_CORPUS_MANIFEST_PATH")
        settings = load_settings(env)
        # The service's own loader with the service's own settings, always. There is
        # no branch that reads the corpus without the serving policy (ADR-011 §3.10):
        # a package that declares a policy the settings do not enforce, or one that
        # lacks a required policy, must fail here and not at ExecStart. The same call
        # runs the M-series and raw checks, the policy resolution, the ADR-009
        # selection (a fork / cross-topic edge / date inversion is a failed check
        # naming the documents) and the served-set check, all before Kanana is loaded.
        loaded = corpus_loader(
            manifest,
            active_only=settings.corpus_active_only,
            exclusions_required=settings.corpus_exclusions_required,
            serving_policy_sha256=settings.corpus_serving_policy_sha256,
        )
        # What the service will index must be something its parser can read. The
        # runtime bootstrap is all-or-nothing, so one unreadable served document
        # would otherwise surface only when the service starts.
        readable = parser_factory(settings).supported_source_types
        unreadable = sorted(
            f"{document.document_id} ({document.source_type})"
            for document in loaded.served
            if document.source_type not in readable
        )
        if unreadable:
            raise ValueError(
                "served documents the production parser cannot read "
                f"(supports {'/'.join(sorted(readable))}): {', '.join(unreadable)}"
            )
        applied = serving_policy_summary(loaded)
        if applied is not None:
            return applied
        if settings.corpus_active_only:
            return (
                "manifest/raw integrity valid; active selection applied; "
                f"documents={len(loaded.documents)}; active={len(loaded.active)}; "
                f"superseded={len(loaded.inactive)}"
            )
        return f"manifest/raw integrity valid; documents={len(loaded.documents)}"

    record("corpus", corpus)
    return checks


def main() -> int:
    checks = run_preflight()
    for check in checks:
        status = "PASS" if check.passed else "FAIL"
        print(f"[{status}] {check.component}: {check.detail}")
    if all(check.passed for check in checks):
        print("READY")
        return 0
    print("NOT READY")
    return 1


if __name__ == "__main__":
    raise SystemExit(main())
