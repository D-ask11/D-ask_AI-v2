"""Run Manifest v0.3 for a canonical Phase 2 final method run (M4-7).

Builds `evaluation/manifests/run-{run_id}.yaml` from a canonical
`PHASE2_FINAL_METHOD_RUN` result artifact, validates it with `scripts.run_manifest`
(RM1-RM12, v0.3) and keeps it only if it is valid. Every value is copied from
the result artifact; nothing is re-derived or typed in. The artifact is used only
after `scripts.phase2_final_integrity.verify_run` accepts its bytes, seals and
frozen values, so a modified result cannot be re-approved under a fresh hash.

The v0.2 emitter (`scripts.phase2_manifest`) is unchanged and keeps producing the
M4-4 pair. A diagnostic run gets no manifest. `--dry-run` builds the manifest of
any run and reports the schema and RM7 checks without writing.

Evaluation runtime (YAML + JSON Schema):
    .venv-stage1/bin/python -m scripts.phase2_final_manifest evaluation/results/p2-final-...json
"""
import argparse
from datetime import datetime, timezone
import hashlib
from pathlib import Path
import sys

import yaml

from scripts import phase2_final_integrity as integrity
from scripts import run_manifest as rm

ROOT = rm.ROOT


class ManifestBuildError(ValueError):
    pass


def build(result_path, *, root=ROOT, created_at=None):
    path = Path(result_path)
    data = path.read_bytes()
    artifact = integrity.verify_run(data, str(path))
    c, env, prov = artifact["computation"], artifact["environment"], artifact["provenance"]
    inputs = c["inputs"]
    relative = integrity.path_label(path, root)
    return {
        "schema_version": rm.V03,
        "run_id": artifact["run_id"],
        "benchmark_series_id": c["benchmark_series_id"],
        "stage": artifact["stage"],
        "status": "COMPLETED",
        "inputs": {
            "benchmark_plan_version": c["protocol"]["version"],
            "benchmark_plan_path": c["protocol"]["path"],
            "benchmark_plan_sha256": c["protocol"]["sha256"],
            "corpus_version": inputs["corpus"]["version"],
            "corpus_manifest_path": inputs["corpus"]["path"],
            "corpus_manifest_sha256": inputs["corpus"]["sha256"],
            "golden_dataset_version": inputs["golden"]["version"],
            "golden_dataset_path": inputs["golden"]["path"],
            "golden_dataset_sha256": inputs["golden"]["sha256"],
        },
        "controls": c["controls"],
        "candidate": {"embedding": c["candidate"]},
        "retrieval": c["retrieval"],
        "environment": {
            "source_revision": prov["source_revision"],
            "working_tree_dirty": prov["working_tree_dirty"],
            # Canonical runs are clean by protocol §4; a diagnostic run is never published.
            "dirty_patch_path": None,
            "dirty_patch_sha256": None,
            "hardware": {"cpu": env["cpu"], "accelerator": env["accelerator"],
                         "memory_bytes": env["memory_total_bytes"]},
            "runtime": {"os": env["os"], "language": "Python", "language_version": env["python"],
                        "dependency_lock_path": env["dependency_lock"]["path"],
                        "dependency_lock_sha256": env["dependency_lock"]["sha256"]},
        },
        "evaluation": {
            "eligible_item_count": c["evaluation"]["evaluable_item_count"],
            "eligible_item_ids": c["evaluation"]["evaluable_item_ids"],
            "excluded_items": c["evaluation"]["excluded_items"],
            "document_eligibility": c["evaluation"]["document_eligibility"],
        },
        "artifacts": {"result_path": relative, "result_sha256": hashlib.sha256(data).hexdigest()},
        "metadata": {"created_at": created_at or datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
                     "deviations": []},
    }, artifact


def shape_errors(manifest):
    """Schema + RM7 method checks only (the dry-run subset)."""
    errors = rm._schema_errors(manifest)
    if not errors and manifest["retrieval"] is not None:
        errors += rm._method_errors(manifest["retrieval"])
    return errors


def publish(result_path, *, root=ROOT):
    manifest, artifact = build(result_path, root=root)
    if artifact["run_class"] != "CANONICAL":
        raise ManifestBuildError("a diagnostic run gets no Run Manifest (protocol §4)")
    # Canonical admission: emitted at the run's own revision, under a FROZEN protocol, never for a
    # series a failed-run tombstone rejects.
    revision = artifact["provenance"]["source_revision"]
    integrity.require_admissible(revision, manifest["benchmark_series_id"], root)
    integrity.require_frozen_protocol(root)
    integrity.require_head(revision, root)
    target = Path(root) / "evaluation/manifests" / f"run-{manifest['run_id']}.yaml"
    if target.exists():
        raise FileExistsError(target)
    target.write_text(yaml.safe_dump(manifest, sort_keys=False, allow_unicode=True), encoding="utf-8")
    errors = rm.validate_manifest(target, root=root)
    if errors:
        target.unlink()
        raise ManifestBuildError("generated manifest is invalid: " + "; ".join(errors))
    return target


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("result")
    parser.add_argument("--dry-run", action="store_true")
    args = parser.parse_args(argv)
    try:
        if args.dry_run:
            manifest, _ = build(args.result)
            errors = shape_errors(manifest)
            print(f"{'VALID' if not errors else 'INVALID'} (schema + RM7 only): {manifest['run_id']}")
            for error in errors:
                print(f"  {error}")
            return 1 if errors else 0
        print(f"VALID: {publish(args.result)}")
        return 0
    except (ManifestBuildError, integrity.IntegrityError, FileExistsError, OSError, ValueError, KeyError) as exc:
        print(f"FAILED: {type(exc).__name__}: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
