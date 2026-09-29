"""Phase 2 artifact integrity — the one checksum/serialization helper (M4-4).

Every Phase 2 artifact is checked through this module: the method-run result
(runner output), the comparison artifact, the Run Manifest RM11 extension and
the final pairing validator. Nothing here measures or decides anything.

Seals (none is self-referential; each digest covers bytes that exclude it):

    method run   computation_sha256 = sha256(canonical(computation))
                 payload_sha256     = sha256(canonical(artifact - {payload_sha256}))
    comparison   comparison_sha256  = sha256(canonical(artifact - {comparison_sha256}))

An artifact file must itself be exactly `canonical_bytes` of its content, so a
reformatted or hand-edited file is refused even when its digests were
recomputed. Standard library only and Python 3.10 compatible: the evaluation
runtime (`.venv-stage1`) imports it through `scripts.run_manifest`.
"""

from __future__ import annotations

import fnmatch
import hashlib
import json
import os
import tempfile
from pathlib import Path, PurePosixPath

ROOT = Path(__file__).resolve().parents[1]

RUN_SCHEMA = "phase2-method-run-v1"
RUN_KIND = "PHASE2_METHOD_RUN"
COMPARISON_SCHEMA = "phase2-comparison-v1"
COMPARISON_KIND = "PHASE2_METHOD_COMPARISON"
STAGE = "P2_METHOD_COMPARISON"
METHODS = ("DENSE", "HYBRID")
RUN_CLASSES = ("CANONICAL", "DIAGNOSTIC")
CANDIDATE_SHORT = "kanana-c0"

# Protocol §11.1: the only repository paths a canonical run may leave behind.
# Matched against *untracked* files only, component by component (`*` never
# crosses `/`), so no source file, directory or tracked change can hide here.
ALLOWED_OUTPUT_PATTERNS = ("evaluation/results/p2-*.json", "evaluation/manifests/run-p2-*.yaml")


class IntegrityError(ValueError):
    """An artifact's bytes, seal or identity is not what it claims."""


def require(condition, message):
    if not condition:
        raise IntegrityError(message)


def sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def canonical_bytes(value) -> bytes:
    """Protocol §11.3: sorted keys, UTF-8, 2-space indent, single trailing LF, no NaN."""
    return (json.dumps(value, ensure_ascii=False, sort_keys=True, indent=2, allow_nan=False)
            + "\n").encode("utf-8")


def digest(value) -> str:
    return sha256_bytes(canonical_bytes(value))


def is_allowed_output(path: str) -> bool:
    parts = PurePosixPath(path).parts
    for pattern in ALLOWED_OUTPUT_PATTERNS:
        expected = PurePosixPath(pattern).parts
        if len(parts) == len(expected) and all(fnmatch.fnmatchcase(p, e) for p, e in zip(parts, expected)):
            return True
    return False


def _unique(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise IntegrityError(f"duplicate JSON key: {key}")
        result[key] = value
    return result


def _no_constant(value):
    raise IntegrityError(f"non-finite JSON constant: {value}")


def parse(data: bytes, label: str) -> dict:
    try:
        value = json.loads(data.decode("utf-8"), object_pairs_hook=_unique, parse_constant=_no_constant)
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise IntegrityError(f"{label}: not valid UTF-8 JSON: {exc}") from exc
    require(isinstance(value, dict), f"{label}: not a JSON object")
    require(data == canonical_bytes(value), f"{label}: bytes are not the canonical serialization")
    return value


# ------------------------------------------------------------ method run


def seal_run(artifact: dict) -> dict:
    sealed = {k: v for k, v in artifact.items() if k not in ("computation_sha256", "payload_sha256")}
    sealed["computation_sha256"] = digest(sealed["computation"])
    sealed["payload_sha256"] = digest(sealed)
    return sealed


def verify_run(data: bytes, label: str = "method run") -> dict:
    """Parse one method-run result and verify its seals and identity."""
    artifact = parse(data, label)
    require(artifact.get("schema_version") == RUN_SCHEMA, f"{label}: schema_version is not {RUN_SCHEMA}")
    require(artifact.get("kind") == RUN_KIND and artifact.get("stage") == STAGE,
            f"{label}: not a {RUN_KIND} of stage {STAGE}")
    method = artifact.get("method")
    require(method in METHODS, f"{label}: unknown method {method!r}")
    require(artifact.get("run_class") in RUN_CLASSES, f"{label}: unknown run_class")
    computation = artifact.get("computation")
    require(isinstance(computation, dict), f"{label}: computation missing")
    require(artifact.get("computation_sha256") == digest(computation),
            f"{label}: computation_sha256 does not match the computation payload")
    body = {k: v for k, v in artifact.items() if k != "payload_sha256"}
    require(artifact.get("payload_sha256") == digest(body),
            f"{label}: payload_sha256 does not match the artifact")
    retrieval = computation.get("retrieval") or {}
    require(retrieval.get("method") == method, f"{label}: method differs from computation.retrieval.method")
    revision = (artifact.get("provenance") or {}).get("source_revision") or ""
    require(artifact.get("run_id") == f"p2-{method.lower()}-{CANDIDATE_SHORT}-{revision[:8]}",
            f"{label}: run_id does not name its method and source revision")
    return artifact


def run_identity(path_label: str, data: bytes, artifact: dict) -> dict:
    return {"path": path_label, "sha256": sha256_bytes(data), "run_id": artifact["run_id"],
            "method": artifact["method"], "computation_sha256": artifact["computation_sha256"],
            "payload_sha256": artifact["payload_sha256"]}


# ------------------------------------------------------------ comparison


def seal_comparison(result: dict) -> dict:
    sealed = {k: v for k, v in result.items() if k != "comparison_sha256"}
    sealed["comparison_sha256"] = digest(sealed)
    return sealed


def verify_comparison_seal(data: bytes, label: str = "comparison") -> dict:
    artifact = parse(data, label)
    require(artifact.get("schema_version") == COMPARISON_SCHEMA,
            f"{label}: schema_version is not {COMPARISON_SCHEMA}")
    require(artifact.get("kind") == COMPARISON_KIND, f"{label}: not a {COMPARISON_KIND}")
    body = {k: v for k, v in artifact.items() if k != "comparison_sha256"}
    require(artifact.get("comparison_sha256") == digest(body),
            f"{label}: comparison_sha256 does not match the artifact")
    return artifact


# ----------------------------------------------------------------- files


def path_label(path, root: Path = ROOT) -> str:
    """Repository-relative POSIX path inside `root`, else the absolute path."""
    resolved = Path(path).resolve()
    try:
        return resolved.relative_to(Path(root).resolve()).as_posix()
    except ValueError:
        return resolved.as_posix()


def resolve(label: str, root: Path = ROOT) -> Path:
    path = Path(label)
    return path if path.is_absolute() else Path(root) / path


def write_new(path: Path, data: bytes, prefix: str) -> str:
    """Publish atomically; never replace an existing file."""
    resolved = Path(path).resolve()
    if resolved.exists():
        raise FileExistsError(resolved)
    resolved.parent.mkdir(parents=True, exist_ok=True)
    temporary = None
    try:
        with tempfile.NamedTemporaryFile(dir=resolved.parent, prefix=prefix, delete=False) as out:
            temporary = Path(out.name)
            out.write(data)
            out.flush()
            os.fsync(out.fileno())
        os.link(temporary, resolved)
    finally:
        if temporary is not None:
            temporary.unlink(missing_ok=True)
    return sha256_bytes(data)
