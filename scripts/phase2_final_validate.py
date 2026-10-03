"""Final Phase 2 triple validation — three Run Manifests + comparison (M4-7).

The gate a canonical M4-7 result passes before anyone cites it. It is the three-run
counterpart of `scripts.phase2_validate`, which keeps validating the M4-4 pair and
is unchanged:

  1. each Run Manifest is valid (RM1-RM12, v0.3), which re-verifies its result
     file hash, seals and frozen values and that the manifest mirrors it (RM11)
  2. the three manifests form one valid series (RM6 collection checks, one run
     per method)
  3. the comparison's seal verifies and it recomputes byte-for-byte from the
     three result files it names (`phase2_final_comparison.verify_comparison`)
  4. all four name exactly the same benchmark: result files and hashes, run ids,
     methods, source revision, protocol, Golden, corpus, series, controls and the
     hybrid stages HYBRID and HYBRID_RERANK share; the reranker exists only on
     HYBRID_RERANK and equals the protocol's frozen reranker
  5. canonical admission: the protocol is FROZEN and no side belongs to a series
     quarantined by a failed-series tombstone; a malformed tombstone stops the gate

Evaluation runtime (YAML + JSON Schema):
    .venv-stage1/bin/python -m scripts.phase2_final_validate DENSE HYBRID HYBRID_RERANK COMPARISON
"""
import argparse
from pathlib import Path
import sys

from scripts import phase2_final_comparison as comparison
from scripts import phase2_final_integrity as integrity
from scripts import run_manifest as rm

DENSE, HYBRID, HYBRID_RERANK = integrity.DENSE, integrity.HYBRID, integrity.HYBRID_RERANK
METHODS = integrity.METHODS
KEYS = comparison.KEYS


def validate_triple(dense_manifest, hybrid_manifest, rerank_manifest, comparison_path, *, root=integrity.ROOT,
                    expected_revision=None, git_blob_reader=None):
    """Return every reason the four artifacts are not one canonical benchmark; empty means valid.

    Besides integrity (1-4), this is canonical admission (5). The Git HEAD is not
    required, so a committed set can be re-validated later; `expected_revision`
    binds it to one revision explicitly when validating at run time.
    """
    root = Path(root)
    paths = {DENSE: dense_manifest, HYBRID: hybrid_manifest, HYBRID_RERANK: rerank_manifest}
    errors = []
    try:
        rejected = integrity.rejected_series(root)
    except integrity.IntegrityError as exc:
        return [f"quarantine: {exc}"]
    try:
        integrity.require_frozen_protocol(root)
    except (integrity.IntegrityError, OSError) as exc:
        errors.append(f"admission: {exc}")

    def admission(label, revision, series_id):
        try:
            integrity.require_admissible(revision, series_id, root, rejected)
        except integrity.IntegrityError as exc:
            errors.append(f"quarantine: {label}: {exc}")
        if expected_revision is not None and revision != expected_revision:
            errors.append(f"admission: {label} source_revision {revision} is not the expected {expected_revision}")

    for method, path in paths.items():
        label = f"{KEYS[method]} manifest"
        errors += [f"{label}: {e}" for e in rm.validate_manifest(
            path, root=root, git_blob_reader=git_blob_reader
        )]
        try:
            manifest = rm.load(path)
            admission(label, manifest["environment"]["source_revision"], manifest["benchmark_series_id"])
        except (rm.ManifestError, OSError, KeyError, TypeError):
            pass  # validate_manifest has reported why it cannot be read
    errors += [f"collection: {e}" for e in rm.validate_collection(list(paths.values()), root=root)]
    try:
        seal = comparison.verify_comparison_seal(Path(comparison_path).read_bytes(), str(comparison_path))
        admission("comparison", seal["source_revision"], seal["config_identity"]["benchmark_series_id"])
    except (integrity.IntegrityError, OSError, KeyError, TypeError):
        pass  # verify_comparison below reports it
    try:
        stored = comparison.verify_comparison(comparison_path, root)
    except (integrity.IntegrityError, OSError, KeyError, ValueError) as exc:
        return errors + [f"comparison: {exc}"]
    if errors:
        return errors

    manifests = {method: rm.load(path) for method, path in paths.items()}
    identity = stored["config_identity"]
    revision = stored["source_revision"]

    def check(condition, message):
        if not condition:
            errors.append(f"pairing: {message}")

    check(stored["run_class"] == "CANONICAL", "the comparison is not canonical")
    expected_path = (root / "evaluation/results" / integrity.comparison_name(revision)).resolve()
    check(Path(comparison_path).resolve() == expected_path, f"the comparison must be {expected_path}")
    check(len({manifests[m]["run_id"] for m in METHODS}) == 3, "the three manifests do not name three distinct runs")
    check(len({manifests[m]["artifacts"]["result_path"] for m in METHODS}) == 3,
          "the three manifests do not name three distinct result files")
    for method in METHODS:
        side, manifest, recorded = KEYS[method], manifests[method], stored["inputs"][KEYS[method]]
        check(manifest["stage"] == integrity.STAGE, f"{side} is not a {integrity.STAGE} manifest")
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
        check(integrity.digest(manifest["retrieval"]) == identity["retrieval_sha256"][side],
              f"{side} retrieval configuration differs from the compared run's")
        check(integrity.compact_sha256(manifest["candidate"]["embedding"]["config"])
              == identity["candidate_config_sha256"],
              f"{side} embedding candidate differs")
        retrieval = manifest["retrieval"]
        check(retrieval["reranker"] is None if method != HYBRID_RERANK else retrieval["reranker"] is not None,
              f"only HYBRID_RERANK records a reranker ({side})")
    for field in ("candidate_depth", "sparse", "fusion"):
        check(manifests[HYBRID]["retrieval"][field] == manifests[HYBRID_RERANK]["retrieval"][field],
              f"HYBRID and HYBRID_RERANK differ in retrieval.{field}")
    check(integrity.digest([manifests[HYBRID]["retrieval"][f] for f in ("candidate_depth", "sparse", "fusion")])
          == identity["hybrid_stages_sha256"], "the hybrid stages differ from the compared runs'")
    reranker = manifests[HYBRID_RERANK]["retrieval"]["reranker"]
    check(reranker is not None and integrity.digest(reranker) == identity["reranker_sha256"],
          "the manifest's reranker differs from the compared run's")
    return errors


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("dense_manifest", type=Path)
    parser.add_argument("hybrid_manifest", type=Path)
    parser.add_argument("hybrid_rerank_manifest", type=Path)
    parser.add_argument("comparison", type=Path)
    parser.add_argument("--expected-source-revision", metavar="SHA",
                        help="require all four artifacts to come from this full Git revision")
    args = parser.parse_args(argv)
    errors = validate_triple(args.dense_manifest, args.hybrid_manifest, args.hybrid_rerank_manifest,
                             args.comparison, expected_revision=args.expected_source_revision)
    print(f"{'VALID' if not errors else 'INVALID'}: Phase 2 final canonical triple")
    for error in errors:
        print(f"  {error}")
    return 1 if errors else 0


if __name__ == "__main__":
    sys.exit(main())
