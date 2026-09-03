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

Only Phase 1 is currently in scope:

```text
public school documents
→ parsing → chunking → dense retrieval → evidence sufficiency
→ answer generation → citation → retrieval/generation evaluation
```

The priority is a measurable, reproducible baseline, not feature breadth.

Phase 1 is a **modular monolith**: one process, one deployment, internal function calls, and no backend-to-AI network boundary. Do not introduce REST/gRPC service separation, distributed deployment, hybrid retrieval, reranking, local serving, GraphRAG, agents, MCP, HITL, memory, or personalization unless the user explicitly changes scope. Service separation is deferred to Phase 3.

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

The pilot observation requires this source enum:

```text
PDF | HTML | HWP | HWPX
```

Update the canonical schema and M3 together. Never mislabel HWP as HWPX. The corpus manifest must not own run-dependent `parse_status` or `benchmark_eligible` fields.

### `retrieval-benchmark-plan.md`

This planned document, once created, owns run configuration, parser/index/retriever choices, per-run eligibility/exclusions, metrics, reporting, and reproducibility. It consumes the golden and corpus contracts and must not redefine them.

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
- `source_type` is `PDF`, `HTML`, `HWP`, or `HWPX` after the approved M3 update;
- `local_path` is relative, remains inside the package, exists, and matches the declared artifact;
- each retained raw corpus document has exactly one manifest record, and each record resolves to one retained source;
- title, URL, dates, academic year, type, and relationships come from verified official evidence, not inference;
- non-null `supersedes` means a verified **direct** replacement and resolves to a manifest `document_id` as required by M5;
- no dangling references, duplicate identities, or excluded structured data are allowed.

Corpus membership is distinct from parser support and benchmark eligibility. An unsupported HWP parser may exclude an HWP document from one run, but cannot remove the verified document from the corpus. Record the exclusion and reason in the benchmark/run artifact.

## 7. Pilot corpus status

The Phase 1 pilot work is on `data/pilot-corpus`:

```text
evaluation/corpus/pilot-v0.1/
├── corpus-scope.yaml
├── manifest.jsonl
└── raw/
```

Confirmed state:

- topics: `academic-calendar`, `admission-guide`, `curriculum-plan`, `afterschool-fee`;
- seven official documents are registered: six PDFs and one HWP;
- seven raw source documents are retained, excluding the `.gitkeep` placeholder;
- every manifest `local_path` resolves to its retained raw source;
- the manifest contract and M3 include honest `HWP` support alongside `PDF`, `HTML`, and `HWPX`;
- the membership invariant is seven raw source documents and seven manifest records.

Academic-calendar history includes the 2026-02-23 original and revisions dated 2026-03-12, 2026-04-09, and 2026-06-18. The verified direct chain recorded in the manifest is February → March → April → June. Preserve all four raw documents and do not collapse or bypass the direct relationships.

Re-check official sources before filling any missing date, year, title, relationship, identifier, or filename.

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

Pilot corpus work belongs on `data/pilot-corpus`. Before changing the actual repository:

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

Unless the user reprioritizes:

1. Inspect both canonical specs, pilot files, validators, git state, and the `data/pilot-corpus` branch.
2. Validate seven-raw/seven-record membership, paths, schema, provenance, the February → March → April → June direct supersession chain, and all M-series rules.
3. Add or run corpus validation and relevant tests; do not treat manual inspection as complete validation.
4. After the corpus contract is validated, create/continue the retrieval benchmark plan with run-specific parsing eligibility, exclusions, metrics, citation/generation evaluation, and reproducibility metadata.
5. Build golden items and fixtures strictly under canonical semantics; run V1–V9 and corpus/run validation.

Prefer an explicit validation failure over silent coercion. A passing benchmark does not establish correctness if corpus membership, provenance, temporal relationships, or golden semantics were weakened to obtain it.
