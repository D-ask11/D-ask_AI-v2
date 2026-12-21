# D-ask v2 — Codex Working Agreement

This repository is `D-ask v2`, a RAG system for public school documents. The decisions below are constraints. Do not treat them as invitations to redesign the system.

## 1. Precedence and protected material

When artifacts disagree, follow: (1) the user's current explicit request, (2) this root file for repository-wide scope and workflow, (3) the canonical owner for the subject, then (4) plans, examples, fixtures, code, and historical discussion.

Everything under `sources/` is read-only synchronized reference material. Never edit, rename, move, or delete it. Do not silently reconcile conflicting canonical documents. Report the exact conflict and stop the affected work until ownership is clarified. Link to canonical rules; do not create competing copies.

## 2. Fixed context and architecture

The roadmap is:

```text
Phase 1  Baseline RAG + Citation
Phase 2  Hybrid Search + Reranker
Phase 3  Local LLM Serving
Phase 4  GraphRAG
Phase 5  Agent / MCP / HITL
Phase 6  Memory / Personalization
```

Current implementation scope: **Phase 2 Advanced Retrieval** (sparse retrieval, fusion, reranking; contract in `docs/product/System-Architecture.md` §22.1). The Phase 1 pipeline is frozen and used as the comparison control:

```text
public school documents
→ parsing → chunking → dense retrieval → evidence sufficiency
→ answer generation → citation → retrieval/generation evaluation
```

Do not change the Phase 1 dense baseline (P0 / C0 / Kanana / S0 behaviour) to fit Phase 2 work. The priority is a measurable, reproducible comparison, not feature breadth.

The system is a **modular monolith**: one process, one deployment, internal function calls, and no backend-to-AI network boundary. Do not introduce REST/gRPC service separation, distributed deployment, local serving, GraphRAG, agents, MCP, HITL, memory, or personalization unless the user explicitly changes scope. Service separation is deferred to Phase 3.

## 3. Phase 1 corpus boundary

The RAG corpus contains public school documents such as notices, parent letters, admissions documents, curriculum documents, rules/guidance, and PDFs including annual academic-calendar PDFs.

Meals, timetables, and NEIS `SchoolSchedule` JSON are excluded. An annual academic-calendar PDF is RAG corpus material; NEIS schedule JSON is structured-lookup data. Do not broaden the corpus merely because data is available.

## 4. Canonical owners

Canonical evaluation documents live under `docs/evaluation/` in the actual D-ask v2 repository.

### `golden-dataset-spec.md`

Sole owner of golden ground-truth semantics: `GoldenItem`, `evidence_groups`, minimal sufficient sets, partial evidence, hard negatives, temporal conflicts, answerability, the sufficiency predicate, and V1–V9 validation.

Do not redefine these in corpus metadata, benchmark plans, validators, fixtures, or this file. Implement the canonical definitions exactly. If the owner text or a V1–V9 rule is unavailable, do not reconstruct it from memory; report the missing source and stop that affected change.

### `corpus-manifest-spec.md`

Sole owner of corpus membership and corpus-level metadata: manifest fields/enums, document identity, paths, topic/source metadata, publication date, target academic year, direct `supersedes` relationships, and M-series validation.

The corpus source enum is:

```text
PDF | HTML | HWP | HWPX | TXT
```

`TXT` is corpus-only: a UTF-8 plain-text snapshot of the body of an official post or an official static web page (ADR-013). The post or page may have attachments or file links, but the snapshot never contains their content; each attachment is its own PDF/HWP/HWPX record. A static page's original HTML is preserved outside corpus `raw/` and is never a manifest record. The user-upload API accepts a different, narrower set owned by `docs/product/api-specification.md` (PDF and HWP; no TXT, no HWPX). Corpus membership, parser support, and upload support are three separate questions. A TXT citation keeps the existing citation structure with `source_type: "TXT"` and `location: null`.

Update the canonical schema and M3 together. Never mislabel HWP as HWPX, or a text snapshot as HTML or PDF. The corpus manifest must not own run-dependent `parse_status` or `benchmark_eligible` fields.

### `retrieval-benchmark-plan.md`

Sole owner of the benchmark protocol: stage structure, the layer where `K` applies, metric definitions and aggregation, per-run GoldenItem evaluability and exclusion rules, candidate progression procedure, and the role of the `P0` / `C0` / `S0` baselines. It consumes the golden and corpus contracts and must not redefine them. It does not own the baseline values themselves, nor the choice of embedding model.

### `run-manifest-spec.md`

Sole owner of the execution record: Run Manifest location and structure, field types and enums, per-stage required fields, the recorded form of the actual `P0` / `C0` / `S0` and candidate configuration, recorded eligibility/exclusion outcomes, runtime and result-artifact references, and RM-series validation. Actual run configuration and measured values are recorded here, not in the benchmark plan, the corpus manifest, or this file.

Read the owner document for any of these definitions. Do not restate or re-derive them here.

## 5. Golden Dataset invariants

Preserve these invariants plus the exact canonical V1–V9 rules:

1. Answers are supported by cited evidence, not model knowledge or annotator inference.
2. One `evidence_group` is one alternative minimal sufficient set. Members within a group are jointly required; groups are alternatives.
3. Removing any member from a minimal sufficient group makes it insufficient; otherwise it was not minimal.
4. Helpful but insufficient material is partial evidence, not a sufficient group.
5. Hard negatives are plausible distractors, never mislabeled support.
6. Conflicting or superseded versions remain explicit; never guess away temporal conflict.
7. Answerability agrees with the availability of sufficient evidence under the canonical predicate.
8. Evidence references resolve to real corpus documents and valid source locations/spans.
9. Never weaken validation, drop items silently, or alter ground truth merely to obtain a passing benchmark.

The canonical spec controls wherever this summary is less specific. Keep V1–V9 identifiers and meanings stable unless deliberately revising their owner.

## 6. Corpus-manifest invariants

Apply every M-series rule from the canonical spec, including at minimum:

- each line is valid JSON and schema-conformant;
- `document_id` is stable and unique;
- `source_type` is `PDF`, `HTML`, `HWP`, `HWPX`, or `TXT` (M3);
- `source_attachment_name` is a non-empty string for a record with an attachment and `null` only for a `TXT` page-body snapshot (post or static page), never a generated file name;
- `local_path` is relative, remains inside the package, exists, and matches the declared artifact;
- each retained raw corpus document has exactly one manifest record, and each record resolves to one retained source;
- title, URL, dates, academic year, type, and relationships come from verified official evidence, not inference;
- non-null `supersedes` means a verified **direct** replacement and resolves to a manifest `document_id` as required by M5;
- no dangling references, duplicate identities, or excluded structured data are allowed.

Corpus membership is distinct from parser support and benchmark eligibility. An unsupported HWP parser may exclude an HWP document from one run, but cannot remove the verified document from the corpus. Record the exclusion and reason in the benchmark/run artifact.

## 7. Current work

Phase 1 pilot corpus and the Golden v1 candidate batch are present at the latest `origin/main` baseline. Verify the working tree and canonical artifact directly rather than relying on a historical branch name.

Corpus: the pilot package lives at `evaluation/corpus/pilot-v0.1/` (`corpus-scope.yaml`, `manifest.jsonl`, `raw/`). `raw/` is git-ignored, so the retained sources are local; confirm them on disk before relying on membership. Corpus membership, the source enum, and the academic-calendar supersession chain are owned by `corpus-manifest-spec.md`.

Golden: the `question_type` taxonomy and canonical JSON Schema are resolved. The reviewed 15-item candidate batch is published at `evaluation/datasets/golden-v1.jsonl`; schema and semantic validation pass and `canonical_valid=true`. The candidate artifact remains provenance, not ground truth.

Keep this section short. Do not record commit SHAs, dates, PR numbers, or counts here; they belong in the owner documents and their artifacts.

## 8. Uncertainty policy

Use an evidence-first, fail-closed policy:

- label verified fact, inference, and unknown distinctly;
- never guess metadata, identifiers, evidence spans, answers, or replacement edges;
- use `null` only when allowed and genuinely unverified;
- absence from the local corpus does not prove a version never existed;
- “looks latest” does not establish direct supersession;
- preserve official raw bytes and provenance;
- if a source is inaccessible, retain and report the uncertainty;
- if reality does not fit the schema, make the smallest evidence-backed change in the canonical owner instead of falsifying data;
- update documentation, validation, fixtures, and tests together for schema changes.

## 9. Branch and workflow

Work on the branch that owns the change, not on `main` directly. Before changing the actual repository:

1. Verify repository root, current branch, and working-tree state.
2. Preserve unrelated user changes; never reset or clean them away.
3. Read the canonical owner before changing a contract or validator.
4. Make the smallest coherent change on the owning branch.
5. Keep raw sources byte-preserved; do not convert, normalize, rename, or replace them without an explicit provenance-preserving decision.
6. Change canonical spec, schema/validator, fixtures, and affected data atomically.
7. Run corpus validation and relevant tests before claiming completion.
8. Report assumptions, uncertainties, exclusions, and validation results.

Do not commit, push, merge, rebase, switch branches, download corpus material, or modify remote state unless explicitly authorized by the user or current task. Never claim branch contents without verification.

## 10. Required next-work order

Unless the user reprioritizes, M1 proceeds in this order:

1. Stage 1 sample artifact — produce the first benchmark sample artifact against the published Golden.
2. Provisional `P0` / `C0` / `S0` — fix the baseline parser, chunking, and search-store values, recorded in the Run Manifest.
3. Embedding candidate selection — choose the candidate set to compare under the benchmark protocol.
4. Comparable-run readiness — confirm runs are reproducible and comparable under the Run Manifest contract before drawing any conclusion.

Each step depends on the previous one. Do not start a later step by assuming an earlier artifact exists; verify it. Run the validators rather than treating manual inspection as validation.

Prefer an explicit validation failure over silent coercion. A passing benchmark does not establish correctness if corpus membership, provenance, temporal relationships, or golden semantics were weakened to obtain it.
