"""Run Manifest validator: Run Manifest Spec §11 RM1-RM12.

Each manifest is checked under the rules of the `schema_version` it declares
(Spec §4.0): `run-manifest-v0.1` exactly as before, `run-manifest-v0.2` adding
the Phase 2 `P2_METHOD_COMPARISON` stage and the HYBRID retrieval record
(§4.5.1), `run-manifest-v0.3` adding the `P2_FINAL_RETRIEVAL_COMPARISON` stage,
the `HYBRID_RERANK` method and the reranker record (§4.5.2). A v0.1 manifest
never gains v0.2 fields and a v0.2 manifest never gains v0.3 fields.

Manifest-scoped checks read one `evaluation/manifests/run-{run_id}.yaml` and the
sources/artifacts it references (RM1, RM2 filename/location, RM3-RM5, RM7-RM10,
RM11 integrity, RM12). Collection-scoped checks read a set of manifests (RM2
uniqueness, RM6 frozen controls per `benchmark_series_id`, RM11 sharing).

The spec and the Benchmark Plan own every rule enforced here; this module only
executes them. It never rewrites a manifest, a source or a result artifact.
"""
import argparse
from datetime import datetime
import hashlib
import json
import math
from pathlib import Path, PurePosixPath
import re
import subprocess

import yaml
from jsonschema import Draft202012Validator

from scripts import corpus_tools, golden_tools, p0_parser, phase2_final_integrity, phase2_integrity, stage2_metrics

ROOT = Path(__file__).resolve().parents[1]
MANIFEST_DIR = PurePosixPath("evaluation/manifests")
RESULT_DIR = PurePosixPath("evaluation/results")
KEBAB = corpus_tools.KEBAB
# Benchmark Plan §0 declares its own version on the `Status:` line.
PLAN_VERSION = re.compile(r"^Status:[ \t]*\S+[ \t]*\(([^()\s]+)\)[ \t]*$", re.MULTILINE)
RFC3339_UTC = re.compile(r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(\.\d+)?Z$")
# §4.4: a moving alias is not a model version.
MOVING_REVISIONS = {"latest", "main", "master", "head"}
DOCUMENT_REASONS = ["PARSER_UNSUPPORTED_SOURCE_TYPE", "PARSE_FAILED",
                    "EMPTY_PARSED_CONTENT", "INVALID_PARSED_OUTPUT"]
ITEM_REASONS = ["UNANSWERABLE", "NO_ELIGIBLE_EVIDENCE_GROUP"]
STAGE1_VERDICTS = {"PASS", "FAIL", "BLOCKED"}
V01, V02, V03 = "run-manifest-v0.1", "run-manifest-v0.2", "run-manifest-v0.3"
PHASE1_STAGES = ["STAGE_1", "STAGE_2", "STAGE_3"]
P2_STAGE = "P2_METHOD_COMPARISON"
P2_FINAL_STAGE = "P2_FINAL_RETRIEVAL_COMPARISON"
P2_STAGES = (P2_STAGE, P2_FINAL_STAGE)
# Stages whose run evaluates the Golden Dataset over the full corpus (§5.2-§5.5).
STAGED = ("STAGE_2", "STAGE_3", P2_STAGE, P2_FINAL_STAGE)
# §4.5.2: the vocabulary of a reranker record (structure only; the protocol owns the expected values).
RERANKER_DTYPES = ["float16", "bfloat16", "float32"]
RERANKER_DEVICES = ["cuda", "cpu"]
FULL_REVISION = r"^[0-9a-f]{40}$"
BM25_PARAMETER = re.compile(r"(?:^|-)(k1|b)=([^-+]+)")


def obj(**fields):
    return {"type": "object", "properties": fields, "required": list(fields),
            "additionalProperties": False}


def nullable(value):
    return {"anyOf": [value, {"type": "null"}]}


TEXT = {"type": "string", "minLength": 1, "pattern": r"\S"}
KEBAB_TEXT = {"type": "string", "pattern": KEBAB.pattern}
HASH = {"type": "string", "pattern": "^[0-9a-f]{64}$"}
POSITIVE = {"type": "integer", "minimum": 1}
COMPONENT = obj(control_id=TEXT, implementation=TEXT, version=TEXT, config={"type": "object"})
RETRIEVAL_V01 = obj(method={"const": "DENSE"},
                    k_values={"type": "array", "items": POSITIVE, "minItems": 1},
                    k_max=POSITIVE)
# §4.5.1: every key is present; DENSE records the hybrid-only ones as null.
RETRIEVAL_V02 = obj(
    method={"enum": ["DENSE", "HYBRID"]},
    k_values={"type": "array", "items": POSITIVE, "minItems": 1},
    k_max=POSITIVE,
    candidate_depth=nullable(POSITIVE),
    sparse=nullable(obj(scoring_id=TEXT, tokenizer_id=TEXT, implementation=TEXT, version=TEXT,
                        config={"type": "object"})),
    fusion=nullable(obj(fusion_id=TEXT, implementation=TEXT, version=TEXT,
                        config={"type": "object"})),
)
# §4.5.2: v0.2 fields + `reranker`, null unless method = HYBRID_RERANK.
RERANKER = obj(
    reranker_id=TEXT, provider=TEXT, model=TEXT,
    revision={"type": "string", "pattern": FULL_REVISION},
    implementation=TEXT, version=TEXT,
    config={"type": "object",
            "properties": {"dtype": {"enum": RERANKER_DTYPES}, "device": {"enum": RERANKER_DEVICES},
                           "max_pair_tokens": POSITIVE, "trust_remote_code": {"type": "boolean"},
                           "score_semantics": TEXT, "input_semantics": TEXT},
            "required": ["dtype", "device", "max_pair_tokens", "trust_remote_code", "score_semantics",
                         "input_semantics"]},
)
RETRIEVAL_V03 = obj(
    method={"enum": ["DENSE", "HYBRID", "HYBRID_RERANK"]},
    k_values={"type": "array", "items": POSITIVE, "minItems": 1},
    k_max=POSITIVE,
    candidate_depth=nullable(POSITIVE),
    sparse=RETRIEVAL_V02["properties"]["sparse"],
    fusion=RETRIEVAL_V02["properties"]["fusion"],
    reranker=nullable(RERANKER),
)


def _schema(version, stages, retrieval):
    return obj(
        schema_version={"const": version},
        run_id=KEBAB_TEXT,
        benchmark_series_id=KEBAB_TEXT,
        stage={"enum": stages},
        status={"enum": ["PLANNED", "RUNNING", "COMPLETED", "FAILED"]},
        inputs=obj(benchmark_plan_version=TEXT, benchmark_plan_path=TEXT, benchmark_plan_sha256=HASH,
                   corpus_version=nullable(TEXT), corpus_manifest_path=nullable(TEXT),
                   corpus_manifest_sha256=nullable(HASH), golden_dataset_version=nullable(TEXT),
                   golden_dataset_path=nullable(TEXT), golden_dataset_sha256=nullable(HASH)),
        controls=nullable(obj(parser=nullable(COMPONENT), chunking=nullable(COMPONENT),
                              search_store=nullable(COMPONENT))),
        candidate=obj(embedding=obj(candidate_id=TEXT, provider=TEXT, model=TEXT, version=TEXT,
                                    config={"type": "object"})),
        retrieval=nullable(retrieval),
        environment=obj(
            source_revision={"type": "string", "pattern": "^[0-9a-f]{40}$"},
            working_tree_dirty={"type": "boolean"},
            dirty_patch_path=nullable(TEXT), dirty_patch_sha256=nullable(HASH),
            hardware=obj(cpu=TEXT, accelerator=nullable(TEXT), memory_bytes=POSITIVE),
            runtime=obj(os=TEXT, language=TEXT, language_version=TEXT,
                        dependency_lock_path=TEXT, dependency_lock_sha256=HASH)),
        evaluation=nullable(obj(
            eligible_item_count={"type": "integer", "minimum": 0},
            eligible_item_ids={"type": "array", "items": TEXT},
            excluded_items={"type": "array", "items": obj(
                item_id=TEXT, reason_code={"enum": ITEM_REASONS},
                blocking_document_ids={"type": "array", "items": TEXT}, detail=nullable(TEXT))},
            document_eligibility={"type": "array", "items": obj(
                document_id=TEXT, eligible={"type": "boolean"},
                reason_code=nullable({"enum": DOCUMENT_REASONS}), detail=nullable(TEXT))})),
        artifacts=nullable(obj(result_path=TEXT, result_sha256=nullable(HASH))),
        metadata=obj(created_at={"type": "string", "pattern": RFC3339_UTC.pattern},
                     deviations={"type": "array", "items": obj(field=TEXT, reason=TEXT)}),
    )


SCHEMAS = {V01: _schema(V01, PHASE1_STAGES, RETRIEVAL_V01),
           V02: _schema(V02, PHASE1_STAGES + [P2_STAGE], RETRIEVAL_V02),
           V03: _schema(V03, PHASE1_STAGES + list(P2_STAGES), RETRIEVAL_V03)}
for _value in SCHEMAS.values():
    Draft202012Validator.check_schema(_value)
VALIDATORS = {version: Draft202012Validator(value) for version, value in SCHEMAS.items()}
# The v0.1 schema, kept under its original names.
SCHEMA, VALIDATOR = SCHEMAS[V01], VALIDATORS[V01]


def validator_for(manifest):
    """§4.0: a manifest is validated under the version it declares, never another."""
    version = manifest.get("schema_version") if isinstance(manifest, dict) else None
    return VALIDATORS.get(version) if isinstance(version, str) else None

# RM12: credential shapes and credential-bearing key names.
SECRET_PATTERNS = [re.compile(p) for p in (
    r"sk-[A-Za-z0-9_-]{20,}", r"\bhf_[A-Za-z0-9]{30,}", r"\bgh[pousr]_[A-Za-z0-9]{30,}",
    r"github_pat_[A-Za-z0-9_]{20,}", r"\bAKIA[0-9A-Z]{16}\b", r"\bxox[abprs]-[A-Za-z0-9-]{10,}",
    r"-----BEGIN [A-Z ]*PRIVATE KEY-----", r"\bBearer\s+[A-Za-z0-9._~+/=-]{16,}",
    r"\bAIza[0-9A-Za-z_-]{35}\b",
)]
# Credential names only. Tokenizer vocabulary (token, token_count, tokenizer, eos_token)
# is domain data, so a bare or arbitrary `*_token` key is not a credential key.
_SECRET_NAMES = ("password", "passwd", "secret", "credential", "credentials", "api_key", "apikey",
                 "api_token", "access_token", "auth_token", "refresh_token", "bearer_token",
                 "session_token", "client_secret", "secret_key", "private_key")
SECRET_KEY = re.compile(r"^(?:.*_)?(?:" + "|".join(_SECRET_NAMES) + r")$")
_TEXT_NAMES = "|".join(n.replace("_", "[_-]?") for n in sorted(_SECRET_NAMES, key=len, reverse=True))
# Text/log form: `name = value`, `"name": "value"`, `NAME: value`.
SECRET_TEXT = re.compile(r"(?i)(?<![A-Za-z0-9])(?:" + _TEXT_NAMES + r")[\"']?\s*[:=]\s*[\"']?"
                         r"([^\s\"',;}]{8,})")
NOT_A_VALUE = re.compile(r"(?i)^(?:true|false|null|none|[*x•.-]+|<?redacted>?)$")


class ManifestError(ValueError):
    pass


class UniqueKeyLoader(yaml.SafeLoader):
    """YAML mapping keys are unique (RM1); PyYAML would silently keep the last."""


def _unique_mapping(loader, node, deep=False):
    keys = set()
    for key_node, _ in node.value:
        key = loader.construct_object(key_node, deep=deep)
        if key in keys:
            raise ManifestError(f"duplicate YAML key: {key}")
        keys.add(key)
    return loader.construct_mapping(node, deep=deep)


UniqueKeyLoader.add_constructor(yaml.resolver.BaseResolver.DEFAULT_MAPPING_TAG, _unique_mapping)


def sha256(path):
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


def load(path):
    """RM1 parse step: one UTF-8 YAML document holding one mapping."""
    try:
        value = yaml.load(Path(path).read_text(encoding="utf-8"), Loader=UniqueKeyLoader)
    except (yaml.YAMLError, UnicodeDecodeError) as exc:
        raise ManifestError(f"invalid YAML: {exc}") from exc
    if not isinstance(value, dict):
        raise ManifestError("manifest must be a YAML mapping")
    return value


def _repo_relative(value):
    """Validate and return one normalized repository-relative path."""
    if not isinstance(value, str) or not value or "\\" in value:
        raise ManifestError(f"invalid repository path: {value!r}")
    pure = PurePosixPath(value)
    if pure.is_absolute() or ".." in pure.parts or pure.as_posix() != value:
        raise ManifestError(f"path must be normalized and repository-relative: {value}")
    return pure


def repo_path(root, value):
    """§4.6: repository-relative, no absolute path, no escape from the repository."""
    pure = _repo_relative(value)
    resolved = (root / pure).resolve()
    if not resolved.is_relative_to(root.resolve()):
        raise ManifestError(f"path escapes repository: {value}")
    return resolved


def _check_file(root, value, expected, label, errors, code):
    try:
        path = repo_path(root, value)
    except ManifestError as exc:
        errors.append(f"{code}: {label}: {exc}")
        return None
    if not path.is_file():
        errors.append(f"{code}: {label} does not exist: {value}")
        return None
    if expected is not None and sha256(path) != expected:
        errors.append(f"{code}: {label} SHA-256 mismatch: {value}")
    return path


def _leaf_errors(error):
    # A present value under nullable() failed its non-null branch; report that branch.
    if error.validator == "anyOf" and error.instance is not None:
        branch = [e for e in error.context if e.relative_schema_path[0] == 0]
        if branch:
            for inner in branch:
                yield from _leaf_errors(inner)
            return
    yield error


def _schema_errors(manifest):
    errors = []
    validator = validator_for(manifest)
    if validator is None:
        return [f"RM1: schema_version: unknown value {manifest.get('schema_version')!r}; "
                f"expected one of {sorted(VALIDATORS)}"]
    leaves = [leaf for error in validator.iter_errors(manifest) for leaf in _leaf_errors(error)]
    for error in sorted(leaves, key=lambda e: [str(p) for p in e.absolute_path]):
        path = [str(part) for part in error.absolute_path]
        # A component reduced to its label is the RM5 failure, not a generic shape error.
        rule = "RM5" if error.validator == "required" and path[:1] in (["controls"], ["candidate"]) else "RM1"
        errors.append(f"{rule}: {'/'.join(path) or '<root>'}: {error.message}")
    return errors


def _bundle(inputs, prefix, fields):
    values = [inputs.get(f"{prefix}_{field}") for field in fields]
    if all(v is None for v in values):
        return None
    if any(v is None for v in values):
        return False
    return values


def _created_at(value, errors):
    try:
        datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        errors.append(f"RM1: metadata/created_at is not a valid RFC 3339 UTC timestamp: {value}")


def _stage1_verdict(result_path):
    """Stage 1 candidate verdict lives in the result artifact (§5.1 / §10.1).

    A failure log (§10, FAILED) is not a verdict artifact; unparseable bytes carry no verdict.
    """
    try:
        value = json.loads(result_path.read_text(encoding="utf-8"))
    except (ValueError, OSError):
        return None
    if isinstance(value, dict) and value.get("stage") == "STAGE_1":
        verdict = value.get("status")
        return verdict if verdict in STAGE1_VERDICTS else None
    return None


def _moving(value):
    return isinstance(value, str) and value.strip().lower() in MOVING_REVISIONS


def _versioned_key(key):
    key = str(key).lower() if key is not None else ""
    return key in ("version", "revision") or key.endswith(("_version", "_revision"))


def _walk(value, key=None):
    if isinstance(value, dict):
        for k, v in value.items():
            yield from _walk(v, k)
    elif isinstance(value, list):
        for v in value:
            yield from _walk(v, key)
    else:
        yield key, value


def _credential_key(key):
    if key is None:
        return False
    snake = re.sub(r"(?<=[a-z0-9])([A-Z])", r"_\1", str(key)).lower().replace("-", "_")
    return bool(SECRET_KEY.match(snake))


def _secret_errors(label, value):
    """RM12 on structured data: credential keys holding a value, credential-shaped strings."""
    errors = []
    for key, leaf in _walk(value):
        if _credential_key(key) and isinstance(leaf, str) and leaf.strip() and not NOT_A_VALUE.match(leaf.strip()):
            errors.append(f"RM12: {label} stores a value under credential key '{key}'")
        if isinstance(leaf, str) and any(p.search(leaf) for p in SECRET_PATTERNS):
            errors.append(f"RM12: {label} contains a credential-shaped string")
    return errors


def _text_secret_errors(label, text):
    """RM12 on unstructured bytes (logs, patches, locks)."""
    errors = []
    if any(p.search(text) for p in SECRET_PATTERNS):
        errors.append(f"RM12: {label} contains a credential-shaped string")
    if any(not NOT_A_VALUE.match(m.group(1)) for m in SECRET_TEXT.finditer(text)):
        errors.append(f"RM12: {label} contains a credential assignment")
    return errors


def _artifact_secret_errors(label, path):
    """RM12 applies to every version-controlled artifact, whatever its format."""
    return _artifact_secret_errors_bytes(label, path.read_bytes(), path.suffix)


def _artifact_secret_errors_bytes(label, data, suffix=""):
    """RM12 scan over exact artifact bytes, including historical Git blobs."""
    text = data.decode("utf-8", errors="replace")
    structured = None
    try:
        structured = json.loads(text)
    except ValueError:
        if suffix in (".yaml", ".yml"):
            try:
                structured = yaml.safe_load(text)
            except yaml.YAMLError:
                structured = None
    if isinstance(structured, (dict, list)):
        return _secret_errors(label, structured)
    return _text_secret_errors(label, text)


def _read_git_blob(root, revision, relative_path):
    """Read one committed blob without changing the checkout or invoking a shell."""
    try:
        commit = subprocess.run(
            ["git", "-C", str(root), "cat-file", "-e", f"{revision}^{{commit}}"],
            capture_output=True, check=False, timeout=15,
        )
        if commit.returncode != 0:
            raise ManifestError(f"source revision unavailable: {revision}")
        blob = subprocess.run(
            ["git", "-C", str(root), "cat-file", "blob", f"{revision}:{relative_path}"],
            capture_output=True, check=False, timeout=15,
        )
    except (OSError, subprocess.SubprocessError) as exc:
        raise ManifestError("Git lookup failed") from exc
    if blob.returncode != 0:
        raise ManifestError(
            f"dependency lock does not exist at source revision: {relative_path}"
        )
    return blob.stdout


def _historical_dependency_lock(root, env, blob_reader):
    value = env["runtime"]["dependency_lock_path"]
    # Validate syntax without consulting the current checkout: the historical
    # blob may legitimately differ from, or no longer exist in, that tree.
    _repo_relative(value)
    return blob_reader(root, env["source_revision"], value)


def validate_manifest(path, *, root=ROOT, git_blob_reader=None):
    """Return RM-labelled errors for one manifest; empty means valid."""
    root, path = Path(root), Path(path)
    blob_reader = git_blob_reader or _read_git_blob
    try:
        manifest = load(path)
    except (ManifestError, OSError) as exc:
        return [f"RM1: {exc}"]
    errors = _schema_errors(manifest)
    if errors:
        return errors  # later invariants assume the §4 shape
    _created_at(manifest["metadata"]["created_at"], errors)
    stage, status = manifest["stage"], manifest["status"]
    inputs, controls = manifest["inputs"], manifest["controls"]
    env, evaluation = manifest["environment"], manifest["evaluation"]
    retrieval, artifacts = manifest["retrieval"], manifest["artifacts"]
    staged = stage in STAGED

    # §9.1 dirty-tree field conditions.
    patch = (env["dirty_patch_path"], env["dirty_patch_sha256"])
    if env["working_tree_dirty"] and None in patch:
        errors.append("RM1: working_tree_dirty=true requires dirty_patch_path and dirty_patch_sha256")
    if not env["working_tree_dirty"] and patch != (None, None):
        errors.append("RM1: working_tree_dirty=false requires null dirty patch fields")

    # RM2 filename and location.
    if path.name != f"run-{manifest['run_id']}.yaml":
        errors.append(f"RM2: filename {path.name} does not match run-{manifest['run_id']}.yaml")
    try:
        location = path.resolve().parent.relative_to(root.resolve())
    except ValueError:
        location = None
    if location is None or PurePosixPath(location.as_posix()) != MANIFEST_DIR:
        errors.append(f"RM2: manifest must live in {MANIFEST_DIR}/")

    # RM3 stage-specific required/nullable conditions (§5).
    result_path = None
    if artifacts is not None:
        try:
            result_path = repo_path(root, artifacts["result_path"])
        except ManifestError:
            result_path = None
    if status in ("COMPLETED", "FAILED"):
        if artifacts is None or artifacts["result_sha256"] is None:
            errors.append(f"RM3: status={status} requires artifacts.result_path and result_sha256")
    elif artifacts is not None and artifacts["result_sha256"] is not None:
        errors.append(f"RM3: status={status} must reserve result_path with result_sha256=null")
    if staged:
        roles = {"parser": "P0", "search_store": "S0"}
        if stage in ("STAGE_2",) + P2_STAGES:
            roles["chunking"] = "C0"
        if controls is None or any(controls[name] is None for name in ("parser", "chunking", "search_store")):
            errors.append(f"RM3: {stage} requires controls.parser, controls.chunking and controls.search_store")
        else:
            for name, label in roles.items():
                if controls[name]["control_id"] != label:
                    errors.append(f"RM3: {stage} requires controls.{name}.control_id = {label}")
        if retrieval is None:
            errors.append(f"RM3: {stage} requires retrieval")
        elif stage in PHASE1_STAGES and retrieval["method"] != "DENSE":
            # §4.0: STAGE_1..3 belong to the Phase 1 plan, which is dense-only.
            errors.append(f"RM3: {stage} is a Phase 1 stage and requires retrieval.method = DENSE")
        elif stage == P2_STAGE and retrieval["method"] not in ("DENSE", "HYBRID"):
            # §5.4: the M4-4 stage keeps its meaning; a reranker run belongs to the final stage.
            errors.append(f"RM3: {stage} compares DENSE and HYBRID only; {retrieval['method']} belongs to "
                          f"{P2_FINAL_STAGE}")
        if evaluation is None:
            errors.append(f"RM3: {stage} requires evaluation")
    else:
        if retrieval is not None and retrieval["method"] != "DENSE":
            errors.append(f"RM3: {stage} is a Phase 1 stage and requires retrieval.method = DENSE")
        # §5.1 table / RM3: candidate verdict and manifest status are separate axes,
        # checked in both directions. No readable result means no verdict.
        verdict = None
        if result_path is not None and result_path.is_file():
            verdict = _stage1_verdict(result_path)
        if verdict in ("PASS", "FAIL") and status != "COMPLETED":
            errors.append(f"RM3: Stage 1 candidate verdict {verdict} requires status=COMPLETED, not {status}")
        if verdict == "BLOCKED" and status not in ("PLANNED", "RUNNING"):
            errors.append(f"RM3: Stage 1 candidate verdict BLOCKED requires status PLANNED or RUNNING, not {status}")
        if status == "COMPLETED" and verdict not in ("PASS", "FAIL"):
            errors.append("RM3: Stage 1 status=COMPLETED requires candidate verdict PASS or FAIL")
        if status == "FAILED" and verdict is not None:
            errors.append("RM3: Stage 1 status=FAILED must not reference a candidate verdict")

    # RM4 input identity.
    plan = _check_file(root, inputs["benchmark_plan_path"], inputs["benchmark_plan_sha256"],
                       "benchmark plan", errors, "RM4")
    if plan is not None:
        declared = PLAN_VERSION.findall(plan.read_text(encoding="utf-8"))
        if declared != [inputs["benchmark_plan_version"]]:
            errors.append(f"RM4: benchmark_plan_version {inputs['benchmark_plan_version']!r} "
                          f"does not match the plan's declared version {declared}")
    corpus = _bundle(inputs, "corpus", ("version", "manifest_path", "manifest_sha256"))
    golden = _bundle(inputs, "golden_dataset", ("version", "path", "sha256"))
    corpus_records = golden_items = None
    for name, bundle in (("corpus", corpus), ("golden_dataset", golden)):
        if bundle is False:
            errors.append(f"RM4: {name} identity fields must be all null or all non-null")
        elif bundle is None and staged:
            errors.append(f"RM4: {stage} requires non-null {name} identity")
    if corpus:
        manifest_file = _check_file(root, corpus[1], corpus[2], "corpus manifest", errors, "RM4")
        if manifest_file is not None:
            try:
                declared = p0_parser.corpus_version(manifest_file.parent)
                corpus_records = corpus_tools.load_manifest(manifest_file.parent)
            except (p0_parser.ParserError, corpus_tools.CorpusError) as exc:
                errors.append(f"RM4: {exc}")
            else:
                if declared != corpus[0]:
                    errors.append(f"RM4: corpus_version {corpus[0]!r} does not match "
                                  f"corpus-scope.yaml {declared!r}")
    if golden:
        golden_file = _check_file(root, golden[1], golden[2], "golden dataset", errors, "RM4")
        if golden_file is not None:
            try:
                golden_items = golden_tools.load_items(golden_file)
            except ValueError as exc:
                errors.append(f"RM4: golden dataset: {exc}")

    # RM5 reproducible component configuration.
    components = [("candidate.embedding", manifest["candidate"]["embedding"])]
    if controls is not None:
        components += [(f"controls.{name}", value) for name, value in controls.items() if value is not None]
    for label, component in components:
        if not isinstance(component.get("config"), dict):
            errors.append(f"RM5: {label}.config must record the full configuration")
        # §4.3 package/product version or immutable VCS revision; §4.4 no moving alias.
        if _moving(component["version"]):
            errors.append(f"RM5: {label}.version must be immutable, not the moving alias "
                          f"{component['version']!r}")
        for key, leaf in _walk(component.get("config")):
            if _versioned_key(key) and _moving(leaf):
                errors.append(f"RM5: {label}.config {key} must be immutable, not the moving alias {leaf!r}")

    # RM7 retrieval parameters.
    if retrieval is not None:
        ks = retrieval["k_values"]
        if any(b <= a for a, b in zip(ks, ks[1:])):
            errors.append("RM7: k_values must be unique and strictly increasing")
        if retrieval["k_max"] < max(ks):
            errors.append("RM7: k_max must be >= max(k_values)")
        if tuple(ks) != stage2_metrics.K_VALUES and not any(
                d["field"] == "retrieval.k_values" for d in manifest["metadata"]["deviations"]):
            errors.append("RM7: k_values differ from the Benchmark Plan default; "
                          "metadata.deviations must record retrieval.k_values")
        if "candidate_depth" in retrieval:
            errors += _method_errors(retrieval)
        reranker = retrieval.get("reranker")
        if reranker is not None and reranker["config"]["device"] == "cuda" \
                and env["hardware"]["accelerator"] is None:
            # §4.5.2: the device kind lives in the reranker config, the physical device only in hardware.
            errors.append("RM7: retrieval.reranker.config.device=cuda requires environment.hardware.accelerator")

    # RM8 document eligibility completeness.
    eligible_documents = set()
    if evaluation is not None:
        rows = evaluation["document_eligibility"]
        seen = [row["document_id"] for row in rows]
        duplicates = sorted({d for d in seen if seen.count(d) > 1})
        if duplicates:
            errors.append(f"RM8: documents recorded more than once: {duplicates}")
        if corpus_records is not None:
            expected = {r.get("document_id") for r in corpus_records}
            if set(seen) != expected:
                errors.append(f"RM8: document_eligibility must cover the corpus exactly; "
                              f"missing={sorted(expected - set(seen))} unknown={sorted(set(seen) - expected)}")
        elif staged:
            errors.append("RM8: corpus manifest unavailable; cannot verify document eligibility")
        for row in rows:
            if row["eligible"] and (row["reason_code"] is not None or row["detail"] is not None):
                errors.append(f"RM8: eligible document {row['document_id']} must have null reason_code/detail")
            if not row["eligible"] and row["reason_code"] is None:
                errors.append(f"RM8: ineligible document {row['document_id']} requires reason_code")
        eligible_documents = {row["document_id"] for row in rows if row["eligible"]}

    # RM9 item partition and RM10 exclusion semantics.
    if evaluation is not None:
        eligible_ids = evaluation["eligible_item_ids"]
        excluded = {row["item_id"]: row for row in evaluation["excluded_items"]}
        placed = eligible_ids + [row["item_id"] for row in evaluation["excluded_items"]]
        if evaluation["eligible_item_count"] != len(eligible_ids):
            errors.append("RM9: eligible_item_count differs from len(eligible_item_ids)")
        duplicates = sorted({i for i in placed if placed.count(i) > 1})
        if duplicates:
            errors.append(f"RM9: items placed more than once: {duplicates}")
        if golden_items is not None:
            expected = [item.get("id") for item in golden_items]
            if set(placed) != set(expected):
                errors.append(f"RM9: items must partition the Golden Dataset; "
                              f"missing={sorted(set(expected) - set(placed))} "
                              f"unknown={sorted(set(placed) - set(expected))}")
            for item in golden_items:
                errors += _exclusion_errors(item, eligible_ids, excluded, eligible_documents)
        elif staged:
            errors.append("RM9: golden dataset unavailable; cannot verify item partition")

    # RM11 artifact integrity (manifest-scoped part). §4.6 path rules and the §10
    # result directory hold for every status, including a PLANNED/RUNNING reservation;
    # existence and hash are required once the run is COMPLETED/FAILED (§4.6, §10).
    terminal = status in ("COMPLETED", "FAILED")
    references = []
    if env["working_tree_dirty"] and None not in patch:
        references.append(("dirty patch", patch[0], patch[1]))
    if artifacts is not None:
        references.insert(0, ("result artifact", artifacts["result_path"], artifacts["result_sha256"]))
        if not PurePosixPath(artifacts["result_path"]).is_relative_to(RESULT_DIR):
            errors.append(f"RM11: result artifact must live under {RESULT_DIR}/: {artifacts['result_path']}")

    dependency_lock = None
    dependency_path = env["runtime"]["dependency_lock_path"]
    dependency_digest = env["runtime"]["dependency_lock_sha256"]
    if terminal:
        if env["working_tree_dirty"]:
            errors.append(
                "RM11: dependency lock: dirty historical reconstruction is unsupported"
            )
        else:
            try:
                dependency_lock = _historical_dependency_lock(root, env, blob_reader)
            except (ManifestError, OSError) as exc:
                errors.append(f"RM11: dependency lock: {exc}")
            else:
                if hashlib.sha256(dependency_lock).hexdigest() != dependency_digest:
                    errors.append(
                        f"RM11: dependency lock SHA-256 mismatch: {dependency_path}"
                    )
    else:
        try:
            dependency_file = repo_path(root, dependency_path)
        except ManifestError as exc:
            errors.append(f"RM11: dependency lock: {exc}")
        else:
            # Preserve the existing non-terminal RM12 behavior. There is no
            # historical integrity claim yet, but an existing reserved lock is
            # still scanned as a version-controlled artifact.
            if dependency_file.is_file():
                dependency_lock = dependency_file.read_bytes()

    for label, value, digest in references:
        if terminal:
            checked = _check_file(root, value, digest, label, errors, "RM11")
            if (label == "result artifact" and stage in P2_STAGES and checked is not None
                    and sha256(checked) == digest):
                errors += _p2_result_errors(manifest, checked)
        else:
            try:
                repo_path(root, value)
            except ManifestError as exc:
                errors.append(f"RM11: {label}: {exc}")

    # RM12 secret prohibition: the manifest and every referenced artifact that exists
    # (result or failure log, dependency lock, dirty patch), in any file format.
    errors += _secret_errors("manifest", manifest)
    if dependency_lock is not None:
        errors += _artifact_secret_errors_bytes(
            "dependency lock", dependency_lock, PurePosixPath(dependency_path).suffix
        )
    for label, value, _ in references:
        try:
            artifact = repo_path(root, value)
        except ManifestError:
            continue  # RM11 reports the path
        if artifact.is_file():
            errors += _artifact_secret_errors(label, artifact)
    return errors


HYBRID_FIELDS = ("candidate_depth", "sparse", "fusion")


def _p2_result_errors(manifest, result_path):
    """RM11 for P2 (Spec §10.2): the result's seals verify and the manifest mirrors it.

    A file-hash match alone would let a modified result be re-approved under a
    fresh manifest hash; the result's own seals and this mirror close that.
    """
    verify = phase2_final_integrity.verify_run if manifest["stage"] == P2_FINAL_STAGE \
        else phase2_integrity.verify_run
    try:
        artifact = verify(result_path.read_bytes(), "result artifact")
    except phase2_integrity.IntegrityError as exc:
        return [f"RM11: P2 result integrity: {exc}"]
    c, env, prov = artifact["computation"], artifact["environment"], artifact["provenance"]
    inputs = manifest["inputs"]
    expected = {
        "run_id": (manifest["run_id"], artifact["run_id"]),
        "run_class": ("CANONICAL", artifact["run_class"]),
        "benchmark_series_id": (manifest["benchmark_series_id"], c["benchmark_series_id"]),
        "protocol": ([inputs["benchmark_plan_path"], inputs["benchmark_plan_sha256"], inputs["benchmark_plan_version"]],
                     [c["protocol"]["path"], c["protocol"]["sha256"], c["protocol"]["version"]]),
        "corpus": ([inputs["corpus_manifest_path"], inputs["corpus_manifest_sha256"], inputs["corpus_version"]],
                   [c["inputs"]["corpus"]["path"], c["inputs"]["corpus"]["sha256"], c["inputs"]["corpus"]["version"]]),
        "golden": ([inputs["golden_dataset_path"], inputs["golden_dataset_sha256"], inputs["golden_dataset_version"]],
                   [c["inputs"]["golden"]["path"], c["inputs"]["golden"]["sha256"], c["inputs"]["golden"]["version"]]),
        "controls": (manifest["controls"], c["controls"]),
        "candidate": (manifest["candidate"]["embedding"], c["candidate"]),
        "retrieval": (manifest["retrieval"], c["retrieval"]),
        "evaluation": (manifest["evaluation"], {
            "eligible_item_count": c["evaluation"]["evaluable_item_count"],
            "eligible_item_ids": c["evaluation"]["evaluable_item_ids"],
            "excluded_items": c["evaluation"]["excluded_items"],
            "document_eligibility": c["evaluation"]["document_eligibility"]}),
        "source": ([manifest["environment"]["source_revision"], manifest["environment"]["working_tree_dirty"]],
                   [prov["source_revision"], prov["working_tree_dirty"]]),
        "hardware": (manifest["environment"]["hardware"],
                     {"cpu": env["cpu"], "accelerator": env["accelerator"], "memory_bytes": env["memory_total_bytes"]}),
        "runtime": ([manifest["environment"]["runtime"][k] for k in ("os", "language_version", "dependency_lock_path",
                                                                    "dependency_lock_sha256")],
                    [env["os"], env["python"], env["dependency_lock"]["path"], env["dependency_lock"]["sha256"]]),
    }
    return [f"RM11: P2 manifest {field} does not mirror its result artifact"
            for field, (recorded, actual) in expected.items() if recorded != actual]


def _finite_number(value):
    return (isinstance(value, (int, float)) and not isinstance(value, bool)
            and math.isfinite(value))


def _nonfinite(value):
    return [key for key, leaf in _walk(value) if isinstance(leaf, float) and not math.isfinite(leaf)]


def _reranker_errors(reranker, method):
    """RM7 / RM5 for the §4.5.2 reranker record: structure and immutability, never the expected values."""
    if reranker is None:
        return [f"RM7: method={method} requires retrieval.reranker"]
    errors = []
    for field in ("version", "revision"):
        if _moving(reranker[field]):
            errors.append(f"RM5: retrieval.reranker.{field} must be immutable, not the moving alias "
                          f"{reranker[field]!r}")
    if _nonfinite(reranker["config"]):
        errors.append("RM7: retrieval.reranker.config must hold finite numbers only")
    return errors


def _method_errors(retrieval):
    """RM7 for a v0.2/v0.3 retrieval record (§4.5.1, §4.5.2): no contradictory method record."""
    method = retrieval["method"]
    reranker = retrieval.get("reranker")
    present = [f for f in HYBRID_FIELDS if retrieval[f] is not None]
    if method == "DENSE":
        return [f"RM7: method=DENSE must not record hybrid-only field retrieval.{f}" for f in present] \
            + (["RM7: method=DENSE must not record retrieval.reranker"] if reranker is not None else [])
    missing = [f for f in HYBRID_FIELDS if f not in present]
    if missing:
        return [f"RM7: method={method} requires retrieval.{f}" for f in missing]
    errors = []
    if method == "HYBRID" and reranker is not None:
        errors.append("RM7: method=HYBRID must not record retrieval.reranker")
    if method == "HYBRID_RERANK":
        errors += _reranker_errors(reranker, method)
    if retrieval["candidate_depth"] < retrieval["k_max"]:
        errors.append(f"RM7: candidate_depth {retrieval['candidate_depth']} must be >= "
                      f"k_max {retrieval['k_max']}")
    sparse, fusion = retrieval["sparse"], retrieval["fusion"]
    for label, component in (("sparse", sparse), ("fusion", fusion)):
        if _moving(component["version"]):
            errors.append(f"RM5: retrieval.{label}.version must be immutable, not the moving alias "
                          f"{component['version']!r}")
    if not sparse["scoring_id"].endswith("+" + sparse["tokenizer_id"]):
        errors.append(f"RM7: sparse.scoring_id {sparse['scoring_id']!r} does not name "
                      f"tokenizer_id {sparse['tokenizer_id']!r}")
    if sparse["scoring_id"].startswith("bm25-"):
        declared = dict(BM25_PARAMETER.findall(sparse["scoring_id"].split("+", 1)[0]))
        for name in ("k1", "b"):
            value = sparse["config"].get(name)
            if not _finite_number(value):
                errors.append(f"RM7: BM25 sparse.config.{name} must be a finite number")
                continue
            try:
                agrees = name in declared and float(declared[name]) == float(value)
            except ValueError:
                agrees = False
            if not agrees:
                errors.append(f"RM7: sparse.config.{name}={value!r} contradicts "
                              f"scoring_id {sparse['scoring_id']!r}")
    if fusion["fusion_id"].startswith("rrf-"):
        k = fusion["config"].get("k")
        if not _finite_number(k) or k <= 0:
            errors.append("RM7: RRF fusion.config.k must be a finite positive number")
        elif fusion["fusion_id"] != f"rrf-k={k:g}":
            errors.append(f"RM7: fusion.config.k={k!r} contradicts fusion_id {fusion['fusion_id']!r}")
    return errors


def _exclusion_errors(item, eligible_ids, excluded, eligible_documents):
    """RM10: Benchmark Plan §4.3 Evaluable(item, run) and Run Manifest Spec §8.2."""
    item_id = item.get("id")
    groups = item.get("evidence_groups") or []
    answerable = bool(groups)
    group_docs = [{e.get("document_id") for e in g.get("items", [])} for g in groups]
    evaluable = answerable and any(docs <= eligible_documents for docs in group_docs)
    row = excluded.get(item_id)
    if evaluable:
        if item_id not in eligible_ids:
            return [f"RM10: {item_id} is evaluable under Plan §4.3 but not listed as eligible"]
        return []
    if item_id in eligible_ids:
        return [f"RM10: {item_id} is not evaluable under Plan §4.3 but listed as eligible"]
    if row is None:
        return []  # RM9 already reports the missing item
    if not answerable:
        if row["reason_code"] != "UNANSWERABLE" or row["blocking_document_ids"]:
            return [f"RM10: {item_id} is unanswerable; requires UNANSWERABLE with no blocking documents"]
        return []
    blocking = set().union(*group_docs) - eligible_documents
    recorded = set(row["blocking_document_ids"])
    if row["reason_code"] != "NO_ELIGIBLE_EVIDENCE_GROUP" or not recorded or not recorded <= blocking:
        return [f"RM10: {item_id} requires NO_ELIGIBLE_EVIDENCE_GROUP with blocking documents "
                f"drawn from its ineligible evidence documents {sorted(blocking)}"]
    return []


def _frozen(series, label, key, runs):
    values = {}
    for run_id, manifest in runs:
        values.setdefault(json.dumps(key(manifest), sort_keys=True, ensure_ascii=False), []).append(run_id)
    if len(values) > 1:
        groups = sorted(sorted(ids) for ids in values.values())
        return [f"RM6: series {series}: {label} differs across runs {groups}"]
    return []


def validate_collection(paths, *, root=ROOT):
    """Collection-scoped RM2 / RM6 / RM11 over manifests that already parse."""
    root, errors, manifests = Path(root), [], []
    for path in paths:
        try:
            manifest = load(path)
        except (ManifestError, OSError) as exc:
            errors.append(f"RM1: {path}: {exc}")
            continue
        validator = validator_for(manifest)
        if validator is not None and validator.is_valid(manifest):
            manifests.append((Path(path), manifest))
        else:
            errors.append(f"RM1: {path}: schema-invalid manifest excluded from collection checks")

    # RM2 run_id uniqueness / reuse.
    by_id = {}
    for path, manifest in manifests:
        by_id.setdefault(manifest["run_id"], []).append(str(path))
    for run_id, files in sorted(by_id.items()):
        if len(files) > 1:
            errors.append(f"RM2: run_id {run_id} is used by more than one manifest: {sorted(files)}")

    # RM11 / §10: one result artifact (one repository path) belongs to one run_id.
    # Equal digests under different paths are not sharing; the contract has no digest rule.
    by_path = {}
    for _, manifest in manifests:
        artifacts = manifest["artifacts"]
        if artifacts is not None:
            by_path.setdefault(artifacts["result_path"], []).append(manifest["run_id"])
    for key, run_ids in sorted(by_path.items()):
        if len(run_ids) > 1:
            errors.append(f"RM11: result artifact {key} is shared by runs {sorted(run_ids)}")

    # RM6 frozen controls per series: the Benchmark Plan §5.3 shared fields (Run Manifest
    # Spec §7.2). Hardware/runtime may differ inside a series (§5.3); that restricts only
    # latency/throughput comparison and is not a series-membership condition.
    series = {}
    for _, manifest in manifests:
        series.setdefault(manifest["benchmark_series_id"], []).append((manifest["run_id"], manifest))
    for series_id, runs in sorted(series.items()):
        inputs = lambda m, *f: [m["inputs"][x] for x in f]
        errors += _frozen(series_id, "benchmark plan identity", lambda m: inputs(
            m, "benchmark_plan_version", "benchmark_plan_path", "benchmark_plan_sha256"), runs)
        for label, fields in (("corpus identity", ("corpus_version", "corpus_manifest_path",
                                                   "corpus_manifest_sha256")),
                              ("golden dataset identity", ("golden_dataset_version", "golden_dataset_path",
                                                           "golden_dataset_sha256"))):
            used = [(r, m) for r, m in runs if m["inputs"][fields[0]] is not None]
            errors += _frozen(series_id, label, lambda m: inputs(m, *fields), used)
        staged = [(r, m) for r, m in runs if m["stage"] in STAGED
                  and m["controls"] is not None and m["retrieval"] is not None]
        for name, label in (("parser", "P0 parser configuration"),
                            ("search_store", "S0 search store configuration")):
            errors += _frozen(series_id, label, lambda m: m["controls"][name], staged)
        errors += _frozen(series_id, "K set", lambda m: m["retrieval"]["k_values"], staged)
        errors += _frozen(series_id, "K_max", lambda m: m["retrieval"]["k_max"], staged)
        stage2 = [(r, m) for r, m in staged if m["stage"] == "STAGE_2"]
        # Stage 2 shares C0; Stage 3 varies chunking by design (§5.3).
        errors += _frozen(series_id, "Stage 2 C0 chunking configuration",
                          lambda m: m["controls"]["chunking"], stage2)
        # §6 / RM6: a Phase 2 method comparison varies retrieval.method only.
        phase2 = [(r, m) for r, m in staged if m["stage"] == P2_STAGE]
        errors += _frozen(series_id, "P2 C0 chunking configuration",
                          lambda m: m["controls"]["chunking"], phase2)
        errors += _frozen(series_id, "P2 embedding candidate",
                          lambda m: m["candidate"]["embedding"], phase2)
        hybrid = [(r, m) for r, m in phase2 if m["retrieval"]["method"] == "HYBRID"]
        errors += _frozen(series_id, "P2 hybrid configuration",
                          lambda m: [m["retrieval"][f] for f in HYBRID_FIELDS], hybrid)
        # §6 / RM6, final stage: the three methods share C0, the embedding candidate and the hybrid
        # stages of the two hybrid pipelines; each method is recorded by exactly one run.
        final = [(r, m) for r, m in staged if m["stage"] == P2_FINAL_STAGE]
        errors += _frozen(series_id, "P2 final C0 chunking configuration",
                          lambda m: m["controls"]["chunking"], final)
        errors += _frozen(series_id, "P2 final embedding candidate",
                          lambda m: m["candidate"]["embedding"], final)
        errors += _frozen(series_id, "P2 final hybrid configuration",
                          lambda m: [m["retrieval"][f] for f in HYBRID_FIELDS],
                          [(r, m) for r, m in final if m["retrieval"]["method"] != "DENSE"])
        for method in ("DENSE", "HYBRID", "HYBRID_RERANK"):
            recorded = sorted(r for r, m in final if m["retrieval"]["method"] == method)
            if len(recorded) > 1:
                errors.append(f"RM6: series {series_id}: method {method} is recorded by more than one run {recorded}")
        stage1 = [(r, m) for r, m in runs if m["stage"] == "STAGE_1"]
        errors += _stage1_sample_errors(series_id, stage1, root)
    return errors


def _stage1_sample_errors(series_id, runs, root):
    """Benchmark Plan §6.1: one frozen sample byte identity per series."""
    samples = []
    for run_id, manifest in runs:
        artifacts = manifest["artifacts"]
        if manifest["status"] != "COMPLETED" or artifacts is None:
            continue
        try:
            path = repo_path(root, artifacts["result_path"])
            sample = json.loads(path.read_text(encoding="utf-8"))["sample"]
        except (ManifestError, OSError, ValueError, KeyError, TypeError) as exc:
            return [f"RM6: series {series_id}: cannot read Stage 1 sample identity of {run_id}: {exc}"]
        samples.append((run_id, sample))
    return _frozen(series_id, "Stage 1 frozen sample identity", lambda s: s, samples)


def discover(paths):
    found = []
    for path in map(Path, paths):
        found += sorted(path.glob("*.yaml")) if path.is_dir() else [path]
    return found


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("paths", nargs="+", help="manifest files or directories")
    parser.add_argument("--scope", choices=("all", "manifest", "collection"), default="all")
    args = parser.parse_args(argv)
    manifests = discover(args.paths)
    if not manifests:
        print("INVALID: no manifests found")
        return 1
    failed = False
    if args.scope in ("all", "manifest"):
        for path in manifests:
            errors = validate_manifest(path)
            failed |= bool(errors)
            print(f"{'VALID' if not errors else 'INVALID'}: {path}")
            for error in errors:
                print(f"  {error}")
    if args.scope in ("all", "collection"):
        errors = validate_collection(manifests)
        failed |= bool(errors)
        print(f"{'VALID' if not errors else 'INVALID'}: collection of {len(manifests)} manifests")
        for error in errors:
            print(f"  {error}")
    return 1 if failed else 0


if __name__ == "__main__":
    raise SystemExit(main())
