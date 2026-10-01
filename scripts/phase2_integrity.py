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
recomputed. Python 3.10 compatible, and importable with the standard library
only: the evaluation runtime (`.venv-stage1`) imports it through
`scripts.run_manifest`. Reading a failed-series tombstone also parses the
preserved Run Manifests and so needs PyYAML (present in both runtimes); it is
imported there, and its absence fails the tombstone closed.
"""

from __future__ import annotations

import fnmatch
import hashlib
import json
import os
import re
import subprocess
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

# A series that failed canonical admission is quarantined by a tombstone under
# FAILED_RUNS_DIR/<rev8>/ (see "canonical admission" below).
FAILED_RUNS_DIR = "evaluation/failed-runs"
TOMBSTONE = "tombstone.json"
TOMBSTONE_SCHEMA = "phase2-failed-series-v1"
TOMBSTONE_KIND = "PHASE2_FAILED_SERIES"
TOMBSTONE_FIELDS = frozenset({"schema_version", "kind", "source_revision", "benchmark_series_id", "runs",
                              "failure", "canonical_status", "canonical_decision", "rerun_required",
                              "preserved_artifacts"})
FULL_SHA = re.compile(r"[0-9a-f]{40}")
SHA256 = re.compile(r"[0-9a-f]{64}")
# Where a canonical result is written; preserved artifacts still name these paths.
RESULTS_DIR = "evaluation/results"
MANIFEST_SCHEMA = "run-manifest-v0.2"
INVALID_TOMBSTONE = "invalid failed-series tombstone"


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


# ---------------------------------------------------- canonical admission
#
# Integrity (the seals above, `verify_run`, `verify_comparison_seal`) answers
# "are these bytes what they claim?" and holds for an artifact wherever it lies,
# including a quarantined failed series. Admission answers "may this pair be
# published as canonical now?" and is checked only where a canonical artifact is
# created or approved (comparison output, manifest emission, final pairing gate).
#
# Quarantine key: (source_revision, benchmark_series_id). A failed series cannot
# be re-approved from its own revision by rearranging its results or recomputing
# its comparison; it needs a full rerun from a new revision. Another series at
# the same revision is a different comparison and is not blocked.


def load_tombstone(directory: Path, root: Path = ROOT) -> dict:
    """Parse and check one failed-series tombstone; any defect is an error (fail closed)."""
    directory = Path(directory)
    path = directory / TOMBSTONE
    label = path_label(path, root)
    require(path.is_file(), f"{label}: failed-series directory has no {TOMBSTONE}")
    tombstone = parse(path.read_bytes(), label)
    require(set(tombstone) == TOMBSTONE_FIELDS, f"{label}: fields must be exactly {sorted(TOMBSTONE_FIELDS)}")
    require(tombstone["schema_version"] == TOMBSTONE_SCHEMA and tombstone["kind"] == TOMBSTONE_KIND,
            f"{label}: not a {TOMBSTONE_SCHEMA} {TOMBSTONE_KIND}")
    revision, series = tombstone["source_revision"], tombstone["benchmark_series_id"]
    require(isinstance(revision, str) and FULL_SHA.fullmatch(revision) is not None,
            f"{label}: source_revision is not a full lowercase Git SHA")
    require(directory.name == revision[:8], f"{label}: directory is not named after source_revision[:8]")
    require(isinstance(series, str) and series != "", f"{label}: benchmark_series_id is empty")
    require(tombstone["canonical_status"] == "REJECTED" and tombstone["canonical_decision"] is None
            and tombstone["rerun_required"] == "FULL",
            f"{label}: a failed series is REJECTED, has no canonical decision and requires a FULL rerun")
    failure = tombstone["failure"]
    require(isinstance(failure, dict) and set(failure) == {"stage", "gate", "reason"}
            and all(isinstance(v, str) and v for v in failure.values()),
            f"{label}: failure must be non-empty stage, gate and reason")
    preserved = tombstone["preserved_artifacts"]
    require(isinstance(preserved, dict) and preserved, f"{label}: preserved_artifacts is empty")
    for name, expected in preserved.items():
        require(isinstance(expected, str) and SHA256.fullmatch(expected) is not None,
                f"{label}: preserved artifact {name!r} has no SHA-256")
        require(PurePosixPath(name).name == name and not name.startswith(".") and name != TOMBSTONE,
                f"{label}: preserved artifact {name!r} is not a file of this directory")
        artifact = directory / name
        require(artifact.is_file() and sha256_bytes(artifact.read_bytes()) == expected,
                f"{label}: preserved artifact {name} is missing or its bytes changed")
    unlisted = sorted(p.name for p in directory.iterdir() if p.name not in preserved and p.name not in
                      (TOMBSTONE, "README.md"))
    require(not unlisted, f"{label}: files not recorded in preserved_artifacts: {unlisted}")
    runs = tombstone["runs"]
    require(isinstance(runs, dict) and set(runs) == set(METHODS), f"{label}: runs must name {list(METHODS)}")
    for method, run in runs.items():
        require(isinstance(run, dict) and set(run) == {"run_id", "result"}, f"{label}: {method} run is malformed")
        # Naming rule only; the identity itself is read from the artifacts below.
        require(run["run_id"] == f"p2-{method.lower()}-{CANDIDATE_SHORT}-{revision[:8]}",
                f"{label}: {method} run_id does not name its method and source revision")
        require(run["result"] in preserved, f"{label}: {method} result is not a preserved artifact")
    _bind_preserved_series(directory, tombstone, label)
    return tombstone


def _load_preserved_manifest(data: bytes, label: str) -> dict:
    """One YAML mapping with unique keys (RM1), without importing `run_manifest`."""
    try:
        import yaml
    except ImportError as exc:  # fail closed: an unreadable manifest cannot be bound
        raise IntegrityError(f"{label}: PyYAML is required to read a preserved Run Manifest") from exc

    class UniqueKeyLoader(yaml.SafeLoader):
        pass

    def unique_mapping(loader, node, deep=False):
        keys = [loader.construct_object(key, deep=deep) for key, _ in node.value]
        require(len(keys) == len(set(keys)), f"{label}: duplicate YAML key")
        return loader.construct_mapping(node, deep=deep)

    UniqueKeyLoader.add_constructor(yaml.resolver.BaseResolver.DEFAULT_MAPPING_TAG, unique_mapping)
    try:
        value = yaml.load(data.decode("utf-8"), Loader=UniqueKeyLoader)
    except (yaml.YAMLError, UnicodeDecodeError) as exc:
        raise IntegrityError(f"{label}: not a valid YAML Run Manifest: {exc}") from exc
    require(isinstance(value, dict), f"{label}: not a YAML mapping")
    return value


def _bind_preserved_series(directory: Path, tombstone: dict, label: str) -> None:
    """The tombstone's identity must be the identity the preserved artifacts carry.

    Without this a tombstone could quarantine a key no artifact has (e.g. another
    benchmark_series_id) and let the real failed series back in. The preserved
    set is exactly the five files of one series, each in its role, and every
    source revision, series id, run id, method, path and hash in them must equal
    the tombstone's. Method runs and the comparison are read through
    `verify_run` / `verify_comparison_seal`, so their seals must hold too.
    """
    revision, series, runs = tombstone["source_revision"], tombstone["benchmark_series_id"], tombstone["runs"]

    def bind(condition, detail):
        require(condition, f"{label}: {INVALID_TOMBSTONE}: artifact identity does not match tombstone: {detail}")

    names = {method: {"result": f"{runs[method]['run_id']}.json",
                      "manifest": f"run-{runs[method]['run_id']}.yaml"} for method in METHODS}
    comparison_name = f"p2-comparison-{revision[:8]}.json"
    expected = {comparison_name} | {name for method in METHODS for name in names[method].values()}
    bind(len(expected) == 5 and set(tombstone["preserved_artifacts"]) == expected,
         f"preserved_artifacts must be exactly {sorted(expected)}")
    for method in METHODS:
        bind(runs[method]["result"] == names[method]["result"],
             f"{method} result is {runs[method]['result']}, not {names[method]['result']}")

    def read(name):
        return (directory / name).read_bytes()

    def preserved(name, verify):
        try:
            return verify(read(name), f"preserved {name}")
        except IntegrityError as exc:
            raise IntegrityError(f"{label}: {INVALID_TOMBSTONE}: {exc}") from exc

    try:
        identities = {}
        for position, method in enumerate(METHODS, 1):
            name = names[method]["result"]
            artifact = preserved(name, verify_run)
            where = f"{method} result {name}"
            bind(artifact["method"] == method, f"{where} is a {artifact['method']} run")
            bind(artifact["run_class"] == "CANONICAL", f"{where} is not a canonical run")
            bind(artifact["run_id"] == runs[method]["run_id"], f"{where} run_id {artifact['run_id']}")
            provenance = artifact["provenance"]
            bind(provenance["source_revision"] == revision, f"{where} source_revision {provenance['source_revision']}")
            bind(provenance["source_snapshot"]["head"] == revision, f"{where} source snapshot HEAD")
            bind(artifact["computation"]["benchmark_series_id"] == series,
                 f"{where} benchmark_series_id {artifact['computation']['benchmark_series_id']}")
            execution = artifact["execution"]
            bind(execution["series_id"] == series, f"{where} execution series_id {execution['series_id']}")
            bind(execution["method_order"] == list(METHODS) and execution["position"] == position,
                 f"{where} execution order")
            predecessor = None if method == METHODS[0] else identities[METHODS[0]]
            bind(execution["predecessor"] == predecessor, f"{where} predecessor is not the preserved Dense run")
            identities[method] = run_identity(f"{RESULTS_DIR}/{name}", read(name), artifact)

        comparison = preserved(comparison_name, verify_comparison_seal)
        where = f"comparison {comparison_name}"
        bind(comparison["run_class"] == "CANONICAL", f"{where} is not canonical")
        bind(comparison["source_revision"] == revision, f"{where} source_revision {comparison['source_revision']}")
        bind(comparison["config_identity"]["benchmark_series_id"] == series,
             f"{where} benchmark_series_id {comparison['config_identity']['benchmark_series_id']}")
        bind(comparison["inputs"] == {method.lower(): identities[method] for method in METHODS},
             f"{where} inputs are not the preserved Dense and Hybrid runs")

        for method in METHODS:
            name = names[method]["manifest"]
            manifest = preserved(name, _load_preserved_manifest)
            where = f"{method} manifest {name}"
            bind(manifest["schema_version"] == MANIFEST_SCHEMA and manifest["stage"] == STAGE,
                 f"{where} is not a {MANIFEST_SCHEMA} {STAGE} manifest")
            bind(manifest["run_id"] == runs[method]["run_id"], f"{where} run_id {manifest['run_id']}")
            bind(manifest["benchmark_series_id"] == series, f"{where} benchmark_series_id {manifest['benchmark_series_id']}")
            bind(manifest["environment"]["source_revision"] == revision,
                 f"{where} source_revision {manifest['environment']['source_revision']}")
            bind(manifest["retrieval"]["method"] == method, f"{where} method {manifest['retrieval']['method']}")
            result = identities[method]
            bind(manifest["artifacts"] == {"result_path": result["path"], "result_sha256": result["sha256"]},
                 f"{where} does not point at the preserved {method} result")
    except (KeyError, TypeError, AttributeError) as exc:
        raise IntegrityError(f"{label}: {INVALID_TOMBSTONE}: a preserved artifact lacks identity field {exc}") from exc


def rejected_series(root: Path = ROOT) -> dict:
    """{(source_revision, benchmark_series_id): tombstone path} for every failed series.

    Only `FAILED_RUNS_DIR/*/tombstone.json` is read; every directory there must
    carry a valid tombstone, so a broken or missing one stops admission.
    """
    base = Path(root) / FAILED_RUNS_DIR
    if not base.exists():
        return {}
    require(base.is_dir(), f"{FAILED_RUNS_DIR} is not a directory")
    rejected = {}
    for entry in sorted(base.iterdir()):
        require(entry.is_dir(), f"{path_label(entry, root)}: only failed-series directories belong in "
                                f"{FAILED_RUNS_DIR}")
        tombstone = load_tombstone(entry, root)
        rejected[(tombstone["source_revision"], tombstone["benchmark_series_id"])] = \
            path_label(entry / TOMBSTONE, root)
    return rejected


def require_admissible(revision: str, series_id: str, root: Path = ROOT, rejected: dict | None = None):
    rejected = rejected_series(root) if rejected is None else rejected
    tombstone = rejected.get((revision, series_id))
    require(tombstone is None,
            f"source revision {revision} was previously rejected by a failed canonical series "
            f"({series_id}, {tombstone}); a full rerun from a new clean revision is required")


def git_head(root: Path = ROOT) -> str:
    completed = subprocess.run(["git", "-C", str(root), "rev-parse", "--verify", "HEAD"],
                               capture_output=True, text=True)
    head = completed.stdout.strip()
    require(completed.returncode == 0 and FULL_SHA.fullmatch(head) is not None,
            f"cannot read the Git HEAD of {root}; canonical admission is bound to it")
    return head


def require_head(revision: str, root: Path = ROOT, head: str | None = None):
    """A canonical artifact is created at the revision its inputs ran from."""
    head = git_head(root) if head is None else head
    require(head == revision, f"canonical admission is bound to the current revision: HEAD is {head}, "
                              f"the inputs ran at {revision}; a full rerun from a new clean revision is required")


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
