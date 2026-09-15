"""Stage 1 result contract implementation; owner: Run Manifest Spec §10.1.

No model loading or run execution. All measured observations must be supplied by
the caller; constructing a result never invents provenance or measurements.
"""
import argparse
import hashlib
import json
import os
import tempfile
from pathlib import Path

from jsonschema import Draft202012Validator

from scripts.stage1_candidates import CANDIDATES
from scripts.stage1_screening import identity_key, load_inputs, rank_passages
from scripts import stage1_sample as sample


def obj(**fields):
    return {"type": "object", "properties": fields, "required": list(fields),
            "additionalProperties": False}


def array(items):
    return {"type": "array", "items": items}


def nullable(value):
    return {"anyOf": [value, {"type": "null"}]}


TEXT = {"type": "string", "minLength": 1}
HASH = {"type": "string", "pattern": "^[0-9a-f]{64}$"}
SHA = {"type": "string", "pattern": "^[0-9a-f]{40}$"}
COUNT = {"type": "integer", "minimum": 0}
NUMBER = {"type": "number"}
BOOL = {"type": "boolean"}
REF = obj(path=TEXT, sha256=HASH)
LOCATOR = {"type": "array", "prefixItems": [TEXT, COUNT, COUNT, TEXT],
           "items": False, "minItems": 4, "maxItems": 4}
ROW = obj(golden_id=TEXT, positive_passage_identities=array(LOCATOR),
          negative_passage_identities=array(LOCATOR),
          ranked_passages=array(obj(identity=LOCATOR, score=NUMBER)),
          first_relevant_rank=nullable({"type": "integer", "minimum": 1}),
          positive_score=nullable(NUMBER), negative_score=nullable(NUMBER),
          pair_margin=nullable(NUMBER), pair_ordered=nullable(BOOL),
          reason={"enum": [None, "NO_ELIGIBLE_NEGATIVE", "NOT_COMPUTED"]})
AGGREGATE = obj(computed_count=COUNT, evaluable_count=COUNT, not_computed_count=COUNT,
                no_eligible_negative_count=COUNT, first_relevant_ranks=array(COUNT),
                pair_ordered_count=COUNT, pair_ordered_rate=nullable(NUMBER),
                pair_margins=array(NUMBER))
OBSERVATION = obj(name=TEXT, value=nullable(NUMBER), unit=TEXT, reason=nullable(TEXT))
SCHEMA = obj(
    schema_version={"const": "1"}, stage={"const": "STAGE_1"},
    candidate=obj(model_id=TEXT, revision=SHA, config_sha256=HASH),
    sample=obj(sample_id=TEXT, path=TEXT, sha256=HASH),
    source_golden=REF, source_corpus=REF,
    status={"enum": ["PASS", "FAIL", "BLOCKED"]},
    health=obj(status={"enum": ["PASS", "FAIL", "NOT_COMPLETED"]},
               repeated_input_exact=nullable(BOOL)),
    per_item=array(ROW), aggregate_proxy=AGGREGATE,
    error=nullable(obj(code=TEXT, detail=TEXT)),
    environment=obj(os=TEXT, architecture=TEXT, python=TEXT, dependency_lock=REF,
                    cpu=TEXT, accelerator=nullable(TEXT), available_memory_bytes=COUNT),
    provenance=obj(source_revision=SHA, working_tree_dirty=BOOL,
                   dirty_patch=nullable(REF), benchmark_plan=REF, observed_at=TEXT),
    operational_observations=array(OBSERVATION),
    external_observation=obj(reason=nullable(TEXT), records=array(obj(
        source=TEXT, task=TEXT, version=TEXT, config=TEXT, date=TEXT, observation=TEXT))),
)

# Units are explicit and shared; null measurements carry a reason, never zero.
OBSERVATIONS = {"successful_calls": "count", "retry_count": "count",
                "wall_time": "seconds", "throughput": "vectors/second",
                "peak_ram": "bytes", "peak_vram": "bytes"}


def canonical_bytes(value):
    return (json.dumps(value, ensure_ascii=False, sort_keys=True, indent=2,
                       allow_nan=False) + "\n").encode("utf-8")


def aggregate(rows):
    computed = [r for r in rows if r["reason"] != "NOT_COMPUTED"]
    evaluable = [r for r in computed if r["reason"] is None]
    ordered = sum(r["pair_ordered"] for r in evaluable)
    return dict(computed_count=len(computed), evaluable_count=len(evaluable),
                not_computed_count=len(rows) - len(computed),
                no_eligible_negative_count=len(computed) - len(evaluable),
                first_relevant_ranks=sorted(r["first_relevant_rank"] for r in evaluable),
                pair_ordered_count=ordered,
                pair_ordered_rate=ordered / len(evaluable) if evaluable else None,
                pair_margins=sorted(r["pair_margin"] for r in evaluable))


def expected_row(query, inputs, scores=None):
    positives = sorted((inputs.passages[i].identity for i in query.positive_indices), key=identity_key)
    negatives = sorted((inputs.passages[i].identity for i in query.negative_indices), key=identity_key)
    row = dict(golden_id=query.item_id, positive_passage_identities=[list(p) for p in positives],
               negative_passage_identities=[list(p) for p in negatives], ranked_passages=[],
               first_relevant_rank=None, positive_score=None, negative_score=None,
               pair_margin=None, pair_ordered=None, reason="NOT_COMPUTED")
    if scores is None:
        return row
    ranked = rank_passages(scores)
    by_id = dict(ranked)
    if set(by_id) != set(positives + negatives):
        raise ValueError("ranked pool does not match canonical positive/negative pool")
    row["ranked_passages"] = [dict(identity=list(p), score=s) for p, s in ranked]
    row["positive_score"] = max(by_id[p] for p in positives)
    row["reason"] = None if negatives else "NO_ELIGIBLE_NEGATIVE"
    if negatives:
        row["negative_score"] = max(by_id[p] for p in negatives)
        row["pair_margin"] = row["positive_score"] - row["negative_score"]
        row["pair_ordered"] = row["pair_margin"] > 0
        row["first_relevant_rank"] = next(i for i, (p, _) in enumerate(ranked, 1) if p in positives)
    return row


def input_references(inputs):
    return dict(
        sample=dict(sample_id=json.loads(sample.ARTIFACT.read_bytes())["sample_id"],
                    path=sample.ARTIFACT.relative_to(sample.ROOT).as_posix(), sha256=inputs.sample_sha256),
        source_golden=dict(path=sample.GOLDEN.relative_to(sample.ROOT).as_posix(), sha256=inputs.golden_sha256),
        source_corpus=dict(path=(sample.CORPUS / "manifest.jsonl").relative_to(sample.ROOT).as_posix(),
                           sha256=inputs.corpus_sha256))


def validate(result, *, inputs=None):
    """Validate structure, identities, total order, metrics, statuses and file hashes.

    Omit inputs for standalone validation against the published sample. Injected
    inputs must already be canonical-validated (as in screen_in_memory).
    """
    canonical_bytes(result)  # Reject NaN/Infinity even in ancillary observations.
    errors = list(Draft202012Validator(SCHEMA).iter_errors(result))
    if errors:
        raise ValueError(f"result schema: {errors[0].message}")
    inputs = load_inputs() if inputs is None else inputs
    if any(result[k] != v for k, v in input_references(inputs).items()):
        raise ValueError("sample/Golden/corpus identity mismatch")
    if result["candidate"] not in [dict(model_id=c.model, revision=c.revision, config_sha256=c.identity())
                                   for c in CANDIDATES.values()]:
        raise ValueError("candidate configuration identity mismatch")
    queries = sorted(inputs.queries, key=lambda q: q.item_id)
    if [r["golden_id"] for r in result["per_item"]] != [q.item_id for q in queries]:
        raise ValueError("per_item must contain every sample item once in ID order")
    for q, row in zip(queries, result["per_item"]):
        scores = None if row["reason"] == "NOT_COMPUTED" else [
            (tuple(r["identity"]), r["score"]) for r in row["ranked_passages"]]
        if row != expected_row(q, inputs, scores):
            raise ValueError("per-item identity/order/metric mismatch")
    if result["aggregate_proxy"] != aggregate(result["per_item"]):
        raise ValueError("aggregate mismatch")
    status = result["status"]
    if result["health"]["status"] != {"PASS": "PASS", "FAIL": "FAIL", "BLOCKED": "NOT_COMPLETED"}[status]:
        raise ValueError("health and candidate status disagree")
    if status == "PASS":
        if result["error"] is not None or result["aggregate_proxy"]["not_computed_count"]:
            raise ValueError("PASS requires complete diagnostics and no error")
        if result["health"]["repeated_input_exact"] is None:
            raise ValueError("PASS requires repeated-input observation")
    elif result["error"] is None:
        raise ValueError("FAIL/BLOCKED require error evidence")
    p = result["provenance"]
    if p["working_tree_dirty"] != (p["dirty_patch"] is not None):
        raise ValueError("dirty source requires patch identity")
    for ref in [result["environment"]["dependency_lock"], p["benchmark_plan"], p["dirty_patch"]]:
        if ref is None:
            continue
        path = Path(ref["path"])
        resolved = (sample.ROOT / path).resolve()
        if path.is_absolute() or not resolved.is_relative_to(sample.ROOT) or ".." in path.parts:
            raise ValueError("provenance reference escapes repository")
        if hashlib.sha256(resolved.read_bytes()).hexdigest() != ref["sha256"]:
            raise ValueError("provenance reference hash mismatch")
    observations = result["operational_observations"]
    if [o["name"] for o in observations] != sorted(OBSERVATIONS):
        raise ValueError("operational observations must contain required names once in order")
    for o in observations:
        if o["unit"] != OBSERVATIONS[o["name"]] or (o["value"] is None) != (o["reason"] is not None):
            raise ValueError("observation unit or missing-value reason mismatch")
        if o["value"] is not None and (o["value"] < 0 or
                (o["unit"] in ("count", "bytes") and type(o["value"]) is not int)):
            raise ValueError("invalid operational measurement")
    external = result["external_observation"]
    if (not external["records"]) != (external["reason"] is not None):
        raise ValueError("absent external evidence requires N/A reason")
    if external["records"] != sorted(external["records"], key=canonical_bytes):
        raise ValueError("external evidence must be in canonical order")
    return result


def build_result(inputs, candidate, computation, *, environment, provenance,
                 operational_observations, external_observation):
    candidate.validate()
    values = {d.item_id: d for d in computation.diagnostics}
    if len(values) != len(computation.diagnostics) or not set(values).issubset(q.item_id for q in inputs.queries):
        raise ValueError("duplicate or unknown computation item")
    rows = [expected_row(q, inputs, values[q.item_id].ranked_passages if q.item_id in values else None)
            for q in sorted(inputs.queries, key=lambda q: q.item_id)]
    result = dict(schema_version="1", stage="STAGE_1",
                  candidate=dict(model_id=candidate.model, revision=candidate.revision, config_sha256=candidate.identity()),
                  **input_references(inputs), status=computation.judgment,
                  health=dict(status={"PASS": "PASS", "FAIL": "FAIL", "BLOCKED": "NOT_COMPLETED"}.get(computation.judgment),
                              repeated_input_exact=computation.repeated_input_exact),
                  per_item=rows, aggregate_proxy=aggregate(rows),
                  error=None if computation.detail is None else dict(code=computation.judgment, detail=computation.detail),
                  environment=environment, provenance=provenance,
                  operational_observations=sorted(operational_observations, key=lambda o: o["name"]),
                  external_observation=dict(reason=external_observation["reason"],
                      records=sorted(external_observation["records"], key=canonical_bytes)))
    return validate(result, inputs=inputs)


def serialize(result, *, inputs=None):
    return canonical_bytes(validate(result, inputs=inputs))


def artifact_sha256(result, *, inputs=None):
    return hashlib.sha256(serialize(result, inputs=inputs)).hexdigest()


def result_destination(path):
    path = Path(path)
    resolved = (sample.ROOT / path).resolve()
    root = sample.ROOT / "evaluation/results"
    if path.is_absolute() or ".." in path.parts or not resolved.is_relative_to(root) or resolved == root:
        raise ValueError("result path must be inside evaluation/results/")
    if resolved.exists():
        raise FileExistsError(resolved)
    return resolved


def write_result(path, result, *, inputs=None):
    """Publish complete bytes atomically without replacing an existing artifact."""
    resolved = result_destination(path)
    data = serialize(result, inputs=inputs)
    resolved.parent.mkdir(parents=True, exist_ok=True)
    temporary = None
    try:
        with tempfile.NamedTemporaryFile(dir=resolved.parent, prefix='.stage1-', delete=False) as stream:
            temporary = Path(stream.name)
            stream.write(data)
            stream.flush()
            os.fsync(stream.fileno())
        # Same filesystem: link publishes complete bytes atomically and refuses
        # overwrite (unlike os.replace). The temporary name is always removed.
        os.link(temporary, resolved)
    finally:
        if temporary is not None:
            temporary.unlink(missing_ok=True)
    return hashlib.sha256(data).hexdigest()


def read_result(path, *, inputs=None):
    def unique(pairs):
        value = {}
        for key, item in pairs:
            if key in value:
                raise ValueError("duplicate JSON key")
            value[key] = item
        return value
    data = Path(path).read_bytes()
    value = json.loads(data, object_pairs_hook=unique)
    if serialize(value, inputs=inputs) != data:
        raise ValueError("non-canonical result bytes")
    return value


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("path", type=Path)
    args = parser.parse_args(argv)
    try:
        value = read_result(args.path)
        print(f"VALID: sha256={artifact_sha256(value)}")
        return 0
    except (ValueError, OSError) as exc:
        print(f"INVALID: {exc}")
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
