"""Final Phase 2 pairing validation — Dense manifest + Hybrid manifest + comparison (P1-04).

The gate a canonical M4-4 result passes before anyone cites it:

  1. each Run Manifest is valid (RM1-RM12, v0.2), which for P2 re-verifies the
     result file hash, its seals and that the manifest mirrors it (RM11)
  2. the two manifests form one valid series (RM6 collection checks)
  3. the comparison's seal verifies and it recomputes byte-for-byte from the
     result files it names (`phase2_comparison.verify_comparison`)
  4. all three name exactly the same benchmark pair: result files and hashes,
     run ids, methods, source revision, protocol, Golden, corpus, series,
     controls and the fixed hybrid configuration
  5. canonical admission: no side belongs to a series quarantined by a
     failed-run tombstone (`phase2_integrity.rejected_series`); a malformed
     tombstone stops the gate

Evaluation runtime (YAML + JSON Schema):
    .venv-stage1/bin/python -m scripts.phase2_validate DENSE_MANIFEST HYBRID_MANIFEST COMPARISON
"""
import argparse
from pathlib import Path
import sys

from scripts import phase2_comparison as comparison
from scripts import phase2_integrity as integrity
from scripts import run_manifest as rm


def validate_pair(dense_manifest, hybrid_manifest, comparison_path, *, root=integrity.ROOT,
                  expected_revision=None, git_blob_reader=None):
    """Return every reason the triple is not one canonical benchmark pair; empty means valid.

    Besides integrity (1-4), this is canonical admission: no side may belong to a
    series a failed-run tombstone rejected. The Git HEAD is not required, so a
    committed pair can be re-validated later; `expected_revision` binds the pair
    to one revision explicitly when validating at run time.
    """
    root = Path(root)
    try:
        rejected = integrity.rejected_series(root)
    except integrity.IntegrityError as exc:
        return [f"quarantine: {exc}"]
    errors = []

    def admission(label, revision, series_id):
        try:
            integrity.require_admissible(revision, series_id, root, rejected)
        except integrity.IntegrityError as exc:
            errors.append(f"quarantine: {label}: {exc}")
        if expected_revision is not None and revision != expected_revision:
            errors.append(f"admission: {label} source_revision {revision} is not the expected {expected_revision}")

    for label, path in (("dense manifest", dense_manifest), ("hybrid manifest", hybrid_manifest)):
        errors += [f"{label}: {e}" for e in rm.validate_manifest(
            path, root=root, git_blob_reader=git_blob_reader
        )]
        try:
            manifest = rm.load(path)
            admission(label, manifest["environment"]["source_revision"], manifest["benchmark_series_id"])
        except (rm.ManifestError, OSError, KeyError, TypeError):
            pass  # validate_manifest has reported why it cannot be read
    errors += [f"collection: {e}" for e in rm.validate_collection([dense_manifest, hybrid_manifest], root=root)]
    try:
        seal = integrity.verify_comparison_seal(Path(comparison_path).read_bytes(), str(comparison_path))
        admission("comparison", seal["source_revision"], seal["config_identity"]["benchmark_series_id"])
    except (integrity.IntegrityError, OSError, KeyError, TypeError):
        pass  # verify_comparison below reports it
    try:
        stored = comparison.verify_comparison(comparison_path, root)
    except (integrity.IntegrityError, OSError, KeyError, ValueError) as exc:
        return errors + [f"comparison: {exc}"]
    if errors:
        return errors

    manifests = {"dense": rm.load(dense_manifest), "hybrid": rm.load(hybrid_manifest)}
    identity = stored["config_identity"]
    revision = stored["source_revision"]

    def check(condition, message):
        if not condition:
            errors.append(f"pairing: {message}")

    check(stored["run_class"] == "CANONICAL", "the comparison is not canonical")
    expected_path = (root / "evaluation/results" / f"p2-comparison-{revision[:8]}.json").resolve()
    check(Path(comparison_path).resolve() == expected_path, f"the comparison must be {expected_path}")
    for side, method in (("dense", "DENSE"), ("hybrid", "HYBRID")):
        manifest, recorded = manifests[side], stored["inputs"][side]
        check(manifest["retrieval"]["method"] == method and recorded["method"] == method,
              f"{side} is not the {method} run")
        check(recorded["path"] == manifest["artifacts"]["result_path"],
              f"comparison {side} result {recorded['path']} is not the manifest's")
        check(recorded["sha256"] == manifest["artifacts"]["result_sha256"],
              f"comparison {side} result hash differs from the manifest's")
        check(recorded["run_id"] == manifest["run_id"], f"comparison {side} run_id differs from the manifest's")
        check(manifest["environment"]["source_revision"] == revision,
              f"{side} manifest source_revision differs from the comparison's")
        inputs = manifest["inputs"]
        check([inputs["benchmark_plan_path"], inputs["benchmark_plan_sha256"]]
              == [stored["protocol"]["path"], stored["protocol"]["sha256"]], f"{side} protocol differs")
        check([inputs["golden_dataset_path"], inputs["golden_dataset_sha256"]]
              == [identity["golden"]["path"], identity["golden"]["sha256"]], f"{side} Golden differs")
        check([inputs["corpus_manifest_path"], inputs["corpus_manifest_sha256"]]
              == [identity["corpus"]["path"], identity["corpus"]["sha256"]], f"{side} corpus differs")
        check(manifest["benchmark_series_id"] == identity["benchmark_series_id"], f"{side} series differs")
        check(integrity.digest(manifest["controls"]) == identity["controls_sha256"], f"{side} controls differ")
        check(integrity.digest(manifest["retrieval"]) == identity[f"{side}_retrieval_sha256"],
              f"{side} retrieval configuration differs from the compared run's")
    return errors


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("dense_manifest", type=Path)
    parser.add_argument("hybrid_manifest", type=Path)
    parser.add_argument("comparison", type=Path)
    parser.add_argument("--expected-source-revision", metavar="SHA",
                        help="require all three artifacts to come from this full Git revision")
    args = parser.parse_args(argv)
    errors = validate_pair(args.dense_manifest, args.hybrid_manifest, args.comparison,
                           expected_revision=args.expected_source_revision)
    print(f"{'VALID' if not errors else 'INVALID'}: Phase 2 canonical pair")
    for error in errors:
        print(f"  {error}")
    return 1 if errors else 0


if __name__ == "__main__":
    sys.exit(main())
