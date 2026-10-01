# Failed canonical series — `3550cbfa`

This is a record of a **failed** M4-4 canonical attempt (`phase2-hybrid-series-001`, protocol v1). It is **not canonical**. The canonical decision is **NOT AVAILABLE**. These files must not be used as benchmark results, compared against, or promoted.

The machine-readable state is [`tombstone.json`](tombstone.json) (`phase2-failed-series-v1`): `canonical_status = REJECTED`, `canonical_decision = null`, `rerun_required = FULL`. `scripts/phase2_integrity.rejected_series` enforces it, and this README is not parsed. Quarantine applies to canonical admission only:
- The comparison CLI, the manifest emitter and `phase2_validate` all refuse `(3550cbfa…, phase2-hybrid-series-001)` in any arrangement of these files.
- The artifacts themselves still verify: `verify_run` and the comparison seal both pass.
- The tombstone records these files' hashes, so changing them fails the check.
- The tombstone is also bound to the identity inside these files. The loader reads all five files and requires the tombstone's `source_revision`, `benchmark_series_id`, run ids and roles to equal what they carry. This covers every result, manifest and comparison field, and the Hybrid predecessor and comparison inputs must be the preserved runs. Editing the tombstone's identity alone makes it invalid, and an invalid tombstone stops every admission point.

| Field | Value |
|---|---|
| Source revision | `3550cbfa293b616e5940665cf55c15b61127864c` (clean `main`) |
| Execution | Dense run PASS → Hybrid run (`--after` Dense) PASS → comparison PASS, `--verify` PASS under `.venv`/3.12 → both manifests VALID, collection VALID |
| Final pairing gate | **FAIL**: `phase2_validate` under `.venv-stage1`/3.10 reported `comparison does not recompute from its inputs: ['comparison_sha256', 'slices']` |
| Canonical decision | NOT AVAILABLE |
| Superseded by | a full canonical rerun (Dense first) at a new source revision that contains the fix. Pending. |

## Root cause

`scripts/phase2_comparison.py` `slice_summary` computed slice means with built-in `sum()` over floats.
- From Python 3.12, `sum()` over floats uses compensated summation.
- Python 3.10 adds left to right.

Protocol §14 generates the comparison under the application runtime (3.12) and runs the final gate under the evaluation runtime (3.10). One slice's `reciprocal_rank` mean was therefore `0.9166666666666666` in the stored comparison and `0.9166666666666667` in the recomputation.

This is a tooling determinism bug. No metric, rule, Golden, corpus or retrieval value was involved. The fix makes the slice means use `math.fsum`.

## Files

The files are byte-preserved, moved here with their original names from:
- `evaluation/results/`: the three `p2-*.json` files
- `evaluation/manifests/`: the two `run-p2-*.yaml` files

The manifests still reference the original `evaluation/results/` paths, so they will not resolve from here. They are evidence, not live manifests. They were moved out of `evaluation/manifests/` so the canonical manifest collection does not read them.

| File | SHA-256 |
|---|---|
| `p2-dense-kanana-c0-3550cbfa.json` | `896427725dc558cdde1d44bc7fbf0e082bb9bb3b61b6c28524176bde3d1f56b3` |
| `p2-hybrid-kanana-c0-3550cbfa.json` | `9345cc52d1cb135f892b1ebb76b9f97d73f26e5a1a32f58121d0d1f30db4bdd4` |
| `p2-comparison-3550cbfa.json` | `f02904560c0083722032da387b796169982d6eba78ec6150fc066923397a089e` |
| `run-p2-dense-kanana-c0-3550cbfa.yaml` | `7c6576eeb9e766a9434870c61e9e2d567b1a3d9b7e816443999df9b9d85c9100` |
| `run-p2-hybrid-kanana-c0-3550cbfa.yaml` | `46bb671dfc9cdb8ae5146f56a31c3c95166b91cdcd2b85f1e7e91bdc5bcf4d4d` |

Protocol §11.4 requires failed runs to be reported. This directory is that report. It must be committed (or otherwise made clean) before the next canonical run: the runner's source snapshot treats any untracked file outside `evaluation/results/p2-*.json` and `evaluation/manifests/run-p2-*.yaml` as a dirty tree and refuses to start.
