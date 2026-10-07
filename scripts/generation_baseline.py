"""M5 Generation baseline — artifact contract, deterministic metrics and the manual-review overlay.

This module is the pure half of the M5 Generation Evaluation baseline. It never calls a
provider, loads a model or reads the working tree; the execution half is
`scripts/generation_baseline_runner.py`. What lives here is shared by both and tested without
either:

  - the result artifact shape (`m5-generation-baseline-v1`), its seal and its verifier
  - the **deterministic structural** observations of one execution: Golden sufficiency, citation
    structure, the answerability / response-type relation, Golden role of each cited document
  - the aggregate over those records
  - the **manual-review overlay** (`m5-generation-review-v1`): a separate, human-authored file
    that turns the `PENDING` semantic fields into pass / fail without ever editing the run

Ownership. Nothing here defines a metric the repository already owns:

  - `sufficient()` (Golden §5) and `Sufficiency@K` (Benchmark Plan §3.2) are called through
    `scripts.golden_tools.sufficient` / `scripts.stage2_metrics.sufficiency_at_k`, unchanged.
    The Plan's §3.2.1 rule (unanswerable items are excluded from the denominator, not scored as
    false) is applied as stated; this module adds no new meaning to either name.
  - Golden semantics (`answerable`, `evidence_groups`, hard negatives, `required_facts`,
    `forbidden_claims`) are read as stored. `answerable` is derived exactly as Golden §6.1 does.
  - The runtime EvidenceDecision, `ResponseType` and Citation contracts belong to `dask.ai`; this
    module records them and re-checks the §25 citation invariant, it does not redefine it.

What is **not** here, on purpose: any semantic score. No repository document defines a judge
contract (Golden §2.3 defers it; `docs/m2-service-baseline.md` records no generation metric
owner), so `required_facts`, `forbidden_claims`, answer correctness and citation *support* are
stored as raw material plus `PENDING` review fields. String matching would not establish them —
"4월 9일 개정본: 7월 24일" and a natural-language sentence are the same fact in different words —
and no LLM judge is added here. `failure_category` is likewise never inferred: the run records
deterministic `signals` (facts), and only a reviewer, with a stated basis, can name a category.

Offline CLI (no provider, no cost):

    python -m scripts.generation_baseline verify RUN.json
    python -m scripts.generation_baseline review-template RUN.json --output REVIEW.json
    python -m scripts.generation_baseline review-summary RUN.json REVIEW.json [--output SUMMARY.json]
"""

from __future__ import annotations

import argparse
import dataclasses
import json
import sys
from collections import Counter
from pathlib import Path

from scripts import golden_tools
from scripts import phase2_integrity as integrity  # generic canonical-bytes / seal / atomic-write helpers
from scripts import retrieval_latency as latency  # nearest-rank `summarize`; torch is imported lazily there
from scripts import stage2_metrics as metrics

ROOT = Path(__file__).resolve().parents[1]

SCHEMA_VERSION = "m5-generation-baseline-v1"
KIND = "M5_GENERATION_BASELINE"
STAGE = "M5_GENERATION_BASELINE"
REVIEW_SCHEMA = "m5-generation-review-v1"
REVIEW_KIND = "M5_GENERATION_MANUAL_REVIEW"
SUMMARY_SCHEMA = "m5-generation-review-summary-v1"
SUMMARY_KIND = "M5_GENERATION_REVIEW_SUMMARY"

RESULT_DIR = "evaluation/results"
RESULT_PREFIX = "m5-generation-baseline-"
REVIEW_PREFIX = "m5-generation-review-"
OUTPUT_PATTERNS = (f"{RESULT_DIR}/{RESULT_PREFIX}*.json", f"{RESULT_DIR}/{REVIEW_PREFIX}*.json")

RUN_CLASSES = ("CANONICAL", "DIAGNOSTIC")
COMPLETED, SYSTEM_FAILURE = "COMPLETED", "SYSTEM_FAILURE"
GROUNDED, INSUFFICIENT = "GROUNDED_ANSWER", "INSUFFICIENT_EVIDENCE"
K_VALUES = metrics.K_VALUES

PENDING, NOT_APPLICABLE = "PENDING", "NOT_APPLICABLE"
FACT_VERDICTS = (PENDING, "SATISFIED", "NOT_SATISFIED")
CLAIM_VERDICTS = (PENDING, "ABSENT", "PRESENT")
JUDGEMENT_VERDICTS = (PENDING, "PASS", "FAIL")
# Reviewer vocabulary from the task. Spelled exactly so a review file and a later analysis agree.
FAILURE_CATEGORIES = ("RETRIEVAL", "PARSING/CHUNKING", "GENERATION", "CITATION",
                      "SUFFICIENCY_POLICY", "TEMPORAL", "UNKNOWN")
FAILURE_BASES = ("MANUAL_REVIEW", "DETERMINISTIC_EVIDENCE")

SIGNALS = ("NO_RESPONSE_SYSTEM_FAILURE", "RETRIEVAL_NOT_SUFFICIENT", "CITATION_STRUCTURALLY_INVALID",
           "HARD_NEGATIVE_CITED")

# Declared in every artifact so a reader never has to infer what was and was not measured.
EVALUATION_CONTRACT = {
    "automatic_structural": {
        "retrieval_sufficiency": "scripts.stage2_metrics.sufficiency_at_k over the retrieved document "
                                 "ranking (Benchmark Plan §3.2, Golden §5); unanswerable items are "
                                 "excluded from the denominator (Plan §3.2.1), never scored false",
        "citation_structural_validity": "GROUNDED_ANSWER: >= 1 citation and every cited evidence_id "
                                        "belongs to this execution's retrieved evidence; "
                                        "INSUFFICIENT_EVIDENCE: no citation (dask.ai §25 / §30)",
        "response_and_decision_record": "EvidenceDecision, response type, answerability and their relation "
                                        "are recorded, not judged",
        "golden_role_observation": "Golden role (sufficient / partial / hard negative) of each retrieved "
                                   "and each cited document, derived from Golden fields",
        "latency": "retrieval, pipeline and provider-call time in ns; nearest-rank summary",
    },
    "manual_review_required": {
        "required_facts": "does the generated answer state each required fact (meaning, not wording)",
        "forbidden_claims": "does the generated answer assert any forbidden claim (meaning, not wording)",
        "answer_correctness": "generated answer against reference_answer",
        "citation_support": "does the cited evidence actually support what the answer says",
        "failure_category": "named only by a reviewer, with a stated basis; never inferred by the runner",
    },
    "semantic_judge": {
        "status": "NONE",
        "detail": "No semantic judge contract exists in the repository (Golden §2.3 defers it). No "
                  "LLM-as-a-judge and no string matching is used; semantic fields start PENDING.",
    },
    "known_pipeline_properties": [
        "The production EvidenceSufficiencyPolicy is RetrievalPresencePolicy: any non-empty retrieval is "
        "SUFFICIENT, so an unanswerable Golden item normally reaches the provider.",
        "GROUNDED_ANSWER requires >= 1 citation and generation abstention has no representation "
        "(docs/m2-service-baseline.md): a provider reply that abstains with no evidence_ids is a "
        "SystemFailure(LLM), recorded here as SYSTEM_FAILURE with the raw completion, never as "
        "INSUFFICIENT_EVIDENCE.",
    ],
}

canonical_bytes = integrity.canonical_bytes
sha256_bytes = integrity.sha256_bytes
digest = integrity.digest
IntegrityError = integrity.IntegrityError
require = integrity.require


# ------------------------------------------------------------------ golden views


def is_answerable(item) -> bool:
    """Golden §6.1, derived: never a stored field."""
    return bool(item["evidence_groups"])


def document_roles(item) -> dict[str, str]:
    """document_id -> SUFFICIENT | PARTIAL | HARD_NEGATIVE (disjoint by Golden V8)."""
    roles = {}
    for group in item["evidence_groups"]:
        for evidence in group["items"]:
            roles[evidence["document_id"]] = "SUFFICIENT"
    for evidence in item.get("partial_evidence_items", []):
        roles[evidence["document_id"]] = "PARTIAL"
    for negative in item.get("hard_negatives", []):
        roles[negative["document_id"]] = "HARD_NEGATIVE"
    return roles


def golden_record(item) -> dict:
    """The Golden fields this evaluation reads, copied as stored (Golden is never altered)."""
    return {
        "answerable": is_answerable(item),
        "reference_answer": item["reference_answer"],
        "required_facts": list(item["required_facts"]),
        "forbidden_claims": list(item["forbidden_claims"]),
        "evidence_groups": [[e["document_id"] for e in group["items"]] for group in item["evidence_groups"]],
        "partial_document_ids": [e["document_id"] for e in item.get("partial_evidence_items", [])],
        "hard_negative_document_ids": [n["document_id"] for n in item.get("hard_negatives", [])],
    }


# ----------------------------------------------------------- evidence serialization


def location_row(location) -> dict:
    row = dataclasses.asdict(location)
    row["type"] = type(location).__name__
    return row


def evidence_row(rank: int, evidence) -> dict:
    """One RetrievedEvidence, with every identity and source location the runtime carried."""
    return {
        "rank": rank,
        "evidence_id": evidence.evidence_id,
        "document_id": evidence.document_id,
        "chunk_id": evidence.chunk_id,
        "content": evidence.content,
        "source": {"source_type": evidence.source.source_type, "title": evidence.source.title,
                   "source_name": evidence.source.source_name, "source_uri": evidence.source.source_uri},
        "source_location": location_row(evidence.source_location),
        "retrieval_score": evidence.retrieval_score,
    }


def ranked_document_ids(evidence_rows) -> list[str]:
    """First occurrence per document, in rank order (Plan §3.1.1: a document appears once)."""
    seen, ranked = set(), []
    for row in sorted(evidence_rows, key=lambda r: r["rank"]):
        if row["document_id"] not in seen:
            seen.add(row["document_id"])
            ranked.append(row["document_id"])
    return ranked


# ------------------------------------------------------- deterministic observations


def retrieval_sufficiency(item, ranked, *, primary_k: int, exclusion_reason: str | None) -> dict:
    """Golden §5 / Plan §3.2 through the existing tools. No new definition.

    `exclusion_reason` is the run's `Evaluable(item, run)` outcome (Plan §4.3): `None` means the
    item is evaluable. A non-evaluable item is reported as not applicable, never as `False`.
    """
    if exclusion_reason is not None or not is_answerable(item):
        return {"applicable": False, "reason": exclusion_reason or "UNANSWERABLE", "primary_k": primary_k,
                "primary": None, "at_k": None, "groups": None}
    ks = sorted({k for k in K_VALUES if k <= primary_k} | {primary_k})
    retrieved_top = metrics.top_k(ranked, primary_k)
    groups = []
    for index, group in enumerate(item["evidence_groups"]):
        document_ids = [e["document_id"] for e in group["items"]]
        # The same §5 predicate over a one-group view: which alternatives the retrieval completed.
        satisfied = bool(golden_tools.sufficient({"evidence_groups": [group]}, retrieved_top))
        groups.append({"group_index": index, "document_ids": document_ids, "satisfied": satisfied,
                       "missing_document_ids": [d for d in document_ids if d not in retrieved_top]})
    return {"applicable": True, "reason": None, "primary_k": primary_k,
            "primary": bool(metrics.sufficiency_at_k(item, ranked, primary_k)),
            "at_k": {str(k): bool(metrics.sufficiency_at_k(item, ranked, k)) for k in ks},
            "groups": groups}


def citation_grounding(item, response, evidence_rows) -> dict:
    """Structural only. Whether the cited text *supports* the answer is a manual field."""
    rule = ("GROUNDED_ANSWER: >=1 citation and every cited evidence_id is in this execution's "
            "retrieved evidence; INSUFFICIENT_EVIDENCE: no citation")
    if response is None:
        return {"applicable": False, "rule": rule, "structurally_valid": None, "cited_evidence_ids": [],
                "unknown_evidence_ids": [], "cited": []}
    by_id = {row["evidence_id"]: row for row in evidence_rows}
    cited_ids = list(response["citations"])
    unknown = [c for c in cited_ids if c not in by_id]
    if response["response_type"] == GROUNDED:
        valid = bool(cited_ids) and not unknown and len(set(cited_ids)) == len(cited_ids)
    else:
        valid = not cited_ids
    roles = document_roles(item)
    return {"applicable": True, "rule": rule, "structurally_valid": valid, "cited_evidence_ids": cited_ids,
            "unknown_evidence_ids": unknown,
            "cited": [{"evidence_id": c, "document_id": by_id[c]["document_id"], "chunk_id": by_id[c]["chunk_id"],
                       "golden_role": roles.get(by_id[c]["document_id"], "NONE")}
                      for c in cited_ids if c in by_id]}


def abstention_record(item, decision, response) -> dict:
    """Answerability, decision and response type side by side. Recorded, not judged."""
    answerable = is_answerable(item)
    response_type = None if response is None else response["response_type"]
    relation = None if response_type is None else f"{'ANSWERABLE' if answerable else 'UNANSWERABLE'}+{response_type}"
    return {"golden_answerable": answerable,
            "evidence_decision_status": None if decision is None else decision["status"],
            "evidence_decision_reason": None if decision is None else decision["reason"],
            "response_type": response_type, "relation": relation}


def role_observation(item, evidence_rows, citations) -> dict:
    roles = document_roles(item)
    retrieved = [{"rank": r["rank"], "document_id": r["document_id"],
                  "golden_role": roles.get(r["document_id"], "NONE")} for r in sorted(evidence_rows, key=lambda r: r["rank"])]
    return {"retrieved": retrieved, "cited_roles": sorted({c["golden_role"] for c in citations["cited"]})}


def signals(record) -> list[str]:
    """Facts derivable from the record. They are inputs to a reviewer, not failure categories."""
    found = []
    if record["status"] == SYSTEM_FAILURE:
        found.append("NO_RESPONSE_SYSTEM_FAILURE")
    sufficiency = record["deterministic"]["retrieval_sufficiency"]
    if sufficiency["applicable"] and sufficiency["primary"] is False:
        found.append("RETRIEVAL_NOT_SUFFICIENT")
    grounding = record["deterministic"]["citation_grounding"]
    if grounding["structurally_valid"] is False:
        found.append("CITATION_STRUCTURALLY_INVALID")
    if "HARD_NEGATIVE" in {c["golden_role"] for c in grounding["cited"]}:
        found.append("HARD_NEGATIVE_CITED")
    return found


# ---------------------------------------------------------------------- review blocks


def _entry(label, text, verdict):
    return {label: text, "verdict": verdict, "note": None}


def blank_review(item, *, status: str, has_citations: bool) -> dict:
    """The semantic fields of one item, before a human has looked. Nothing here is a judgement."""
    applicable = status == COMPLETED
    start = PENDING if applicable else NOT_APPLICABLE
    return {
        "reviewer": None,
        "reviewed_at": None,
        "required_facts": [_entry("fact", f, start) for f in item["required_facts"]],
        "forbidden_claims": [_entry("claim", c, start) for c in item["forbidden_claims"]],
        "answer_correctness": {"verdict": start, "note": None},
        "citation_support": {"verdict": PENDING if applicable and has_citations else NOT_APPLICABLE, "note": None},
        "failure_category": None,
    }


def _dimension(verdicts, bad) -> str:
    verdicts = [v for v in verdicts if v != NOT_APPLICABLE]
    if not verdicts:
        return NOT_APPLICABLE
    if bad in verdicts:
        return "FAIL"
    if PENDING in verdicts:
        return PENDING
    return "PASS"


def review_dimensions(review) -> dict[str, str]:
    """PENDING | PASS | FAIL | NOT_APPLICABLE per dimension, from the verdicts alone."""
    return {
        "required_facts": _dimension([e["verdict"] for e in review["required_facts"]], "NOT_SATISFIED"),
        "forbidden_claims": _dimension([e["verdict"] for e in review["forbidden_claims"]], "PRESENT"),
        "answer_correctness": _dimension([review["answer_correctness"]["verdict"]], "FAIL"),
        "citation_support": _dimension([review["citation_support"]["verdict"]], "FAIL"),
    }


def review_state(review) -> str:
    """FAIL dominates (it is already known); otherwise PENDING until every applicable dimension is set."""
    states = [s for s in review_dimensions(review).values() if s != NOT_APPLICABLE]
    if not states:
        return NOT_APPLICABLE
    if "FAIL" in states:
        return "FAIL"
    return PENDING if PENDING in states else "PASS"


# ------------------------------------------------------------------------ item record


def build_item_record(item, observation, *, primary_k: int, exclusion_reason: str | None) -> dict:
    """One Golden item's raw execution plus its deterministic observations.

    `observation` is plain data from the runner: `retrieval` (with serialized `evidence`),
    `decision`, `response`, `provider_io`, `failure`, `latency_ns`.
    """
    retrieval = observation["retrieval"]
    evidence_rows = retrieval["evidence"]
    ranked = ranked_document_ids(evidence_rows)
    response = observation["response"]
    status = SYSTEM_FAILURE if observation["failure"] is not None else COMPLETED
    grounding = citation_grounding(item, response, evidence_rows)
    record = {
        "golden_id": item["id"],
        "question_type": item["question_type"],
        "query": item["query"],
        "query_temporal_resolution": item["query_temporal_resolution"],
        "golden": golden_record(item),
        "status": status,
        "retrieval": {**retrieval, "ranked_document_ids": ranked},
        "evidence_decision": observation["decision"],
        "response": response,
        "provider_io": observation["provider_io"],
        "failure": observation["failure"],
        "latency_ns": observation["latency_ns"],
        "deterministic": {
            "retrieval_sufficiency": retrieval_sufficiency(item, ranked, primary_k=primary_k,
                                                           exclusion_reason=exclusion_reason),
            "citation_grounding": grounding,
            "abstention": abstention_record(item, observation["decision"], response),
            "golden_role_observation": role_observation(item, evidence_rows, grounding),
        },
    }
    record["deterministic"]["signals"] = signals(record)
    record["semantic_review"] = blank_review(
        item, status=status, has_citations=bool(response and response["citations"]))
    return record


# ----------------------------------------------------------------------------- aggregate


def _rate(numerator: int, denominator: int):
    return None if denominator == 0 else numerator / denominator


def _summary(samples):
    samples = [s for s in samples if s is not None]
    return latency.summarize(samples) if samples else None


def semantic_tally(reviews) -> dict:
    states = Counter(review_state(r) for r in reviews)
    dimensions = {name: Counter() for name in ("required_facts", "forbidden_claims", "answer_correctness",
                                               "citation_support")}
    for review in reviews:
        for name, state in review_dimensions(review).items():
            dimensions[name][state] += 1
    order = (PENDING, "PASS", "FAIL", NOT_APPLICABLE)
    return {"items": {s: states.get(s, 0) for s in order},
            "by_dimension": {n: {s: c.get(s, 0) for s in order} for n, c in dimensions.items()},
            "judge": "NONE_MANUAL_REVIEW_ONLY"}


def aggregate(records, *, primary_k: int) -> dict:
    """Counts, rates and latency over the item records. Quality verdicts appear only as review states."""
    completed = [r for r in records if r["status"] == COMPLETED]
    sufficiency = [r["deterministic"]["retrieval_sufficiency"] for r in records]
    applicable = [s for s in sufficiency if s["applicable"]]
    satisfied = sum(1 for s in applicable if s["primary"])
    at_k = {}
    for k in sorted({k for k in K_VALUES if k <= primary_k} | {primary_k}):
        hits = sum(1 for s in applicable if s["at_k"][str(k)])
        at_k[str(k)] = {"count": hits, "denominator": len(applicable), "rate": _rate(hits, len(applicable))}
    types = Counter(r["response"]["response_type"] for r in completed)
    relations = Counter(r["deterministic"]["abstention"]["relation"] for r in completed)
    grounding = [r["deterministic"]["citation_grounding"] for r in completed]
    valid = sum(1 for g in grounding if g["structurally_valid"])
    signal_counts = Counter(s for r in records for s in r["deterministic"]["signals"])
    return {
        "total_items": len(records),
        "completed_items": len(completed),
        "system_failure_items": len(records) - len(completed),
        "retrieval_sufficiency": {
            "primary_k": primary_k, "count": satisfied, "denominator": len(applicable),
            "rate": _rate(satisfied, len(applicable)),
            "not_applicable_items": [r["golden_id"] for r, s in zip(records, sufficiency) if not s["applicable"]],
            "at_k": at_k,
            "definition": "Benchmark Plan §3.2 via scripts.stage2_metrics.sufficiency_at_k; Plan §3.2.1 denominator",
        },
        "response_types": {"grounded_response_count": types.get(GROUNDED, 0),
                           "insufficient_evidence_response_count": types.get(INSUFFICIENT, 0),
                           "no_response_system_failure_count": len(records) - len(completed)},
        "abstention_relation": dict(sorted(relations.items())),
        "citation_structural_validity": {"valid": valid, "applicable": len(grounding),
                                         "rate": _rate(valid, len(grounding)),
                                         "scope": "structure only; support is a manual field"},
        "signals": {s: signal_counts.get(s, 0) for s in SIGNALS},
        "latency": {
            "retrieval_ns": _summary(r["latency_ns"]["retrieval"] for r in records),
            "pipeline_ns": _summary(r["latency_ns"]["pipeline"] for r in records),
            "provider_call_ns": _summary(r["latency_ns"]["provider_call"] for r in records),
            "note": "summaries are in ms, raw samples are per-item ns; n is small and is not a latency benchmark",
        },
        "semantic_review": semantic_tally([r["semantic_review"] for r in records]),
    }


# ------------------------------------------------------------------------ seal / verify


def seal(artifact: dict) -> dict:
    sealed = {k: v for k, v in artifact.items() if k != "payload_sha256"}
    sealed["payload_sha256"] = digest(sealed)
    return sealed


def verify_artifact(data: bytes, label: str = "generation baseline") -> dict:
    """Canonical bytes, seal, identity, and an aggregate recomputed from the items."""
    artifact = integrity.parse(data, label)
    require(artifact.get("schema_version") == SCHEMA_VERSION and artifact.get("kind") == KIND,
            f"{label}: not a {SCHEMA_VERSION} artifact")
    require(artifact.get("payload_sha256") == digest({k: v for k, v in artifact.items() if k != "payload_sha256"}),
            f"{label}: payload_sha256 does not match the content")
    run = artifact["run"]
    require(run["run_class"] in RUN_CLASSES, f"{label}: unknown run_class {run['run_class']!r}")
    items = artifact["items"]
    require([i["golden_id"] for i in items] == run["item_ids"], f"{label}: items differ from run.item_ids")
    require(artifact["provider"]["is_production_adapter"] or run["run_class"] == "DIAGNOSTIC",
            f"{label}: a non-production provider cannot make a CANONICAL run")
    for record in items:
        require(record["status"] in (COMPLETED, SYSTEM_FAILURE), f"{label}: {record['golden_id']} has no status")
        require((record["failure"] is None) == (record["status"] == COMPLETED),
                f"{label}: {record['golden_id']} status and failure disagree")
        require(record["deterministic"]["signals"] == signals(record),
                f"{label}: {record['golden_id']} signals are not derived from its record")
        require(record["semantic_review"]["failure_category"] is None,
                f"{label}: a run artifact never carries a failure category; it is set in a review")
    require(artifact["aggregate"] == aggregate(items, primary_k=artifact["pipeline"]["retrieval"]["top_k"]),
            f"{label}: aggregate is not the aggregate of its items")
    require(artifact["evaluation_contract"] == EVALUATION_CONTRACT, f"{label}: evaluation_contract differs")
    return artifact


def assert_no_secret(data: bytes, secrets) -> None:
    """Fail closed if any credential value appears anywhere in the bytes about to be published."""
    text = data.decode("utf-8")
    for value in secrets:
        require(not value or len(value) < 8 or value not in text,
                "refusing to write: the artifact contains the value of a credential environment variable")


def redact(text: str, secrets) -> str:
    for value in secrets:
        if value and len(value) >= 8:
            text = text.replace(value, "[REDACTED]")
    return text


def secret_values(environ) -> list[str]:
    """Values of environment variables that look like credentials. Names only ever leave this function."""
    marks = ("KEY", "SECRET", "TOKEN", "PASSWORD", "CREDENTIAL")
    return [v for k, v in environ.items() if any(m in k.upper() for m in marks) and v]


# ------------------------------------------------------------------------- review overlay


def review_template(run: dict) -> dict:
    """A review file with every verdict as the run left it. A human fills it in."""
    return {
        "schema_version": REVIEW_SCHEMA, "kind": REVIEW_KIND, "run_payload_sha256": run["payload_sha256"],
        "run_id": run["run"]["run_id"],
        "items": {r["golden_id"]: json.loads(json.dumps(r["semantic_review"])) for r in run["items"]},
    }


def validate_review(run: dict, review: dict) -> None:
    """The overlay may set verdicts and a failure category. It may not change what is being reviewed."""
    require(review.get("schema_version") == REVIEW_SCHEMA and review.get("kind") == REVIEW_KIND,
            f"not a {REVIEW_SCHEMA} file")
    require(review.get("run_payload_sha256") == run["payload_sha256"],
            "the review was written for a different run artifact (payload_sha256 differs)")
    records = {r["golden_id"]: r for r in run["items"]}
    require(set(review.get("items", {})) == set(records), "the review must cover exactly the run's items")
    for golden_id, block in review["items"].items():
        base = records[golden_id]["semantic_review"]
        where = f"review {golden_id}"
        for field, label, vocabulary in (("required_facts", "fact", FACT_VERDICTS),
                                         ("forbidden_claims", "claim", CLAIM_VERDICTS)):
            require(len(block[field]) == len(base[field]) and all(
                got[label] == want[label] for got, want in zip(block[field], base[field], strict=True)),
                f"{where}: {field} must list the Golden entries unchanged, in order")
            for got, want in zip(block[field], base[field], strict=True):
                allowed = (NOT_APPLICABLE,) if want["verdict"] == NOT_APPLICABLE else vocabulary
                require(got["verdict"] in allowed, f"{where}: {field} verdict {got['verdict']!r} not in {allowed}")
        for field in ("answer_correctness", "citation_support"):
            allowed = (NOT_APPLICABLE,) if base[field]["verdict"] == NOT_APPLICABLE else JUDGEMENT_VERDICTS
            require(block[field]["verdict"] in allowed, f"{where}: {field} verdict not in {allowed}")
        decided = any(e["verdict"] not in (PENDING, NOT_APPLICABLE)
                      for e in [*block["required_facts"], *block["forbidden_claims"],
                                block["answer_correctness"], block["citation_support"]])
        if decided:
            require(isinstance(block.get("reviewer"), str) and block["reviewer"].strip()
                    and isinstance(block.get("reviewed_at"), str) and block["reviewed_at"].strip(),
                    f"{where}: a decided review needs reviewer and reviewed_at")
        category = block.get("failure_category")
        if category is not None:
            require(category.get("category") in FAILURE_CATEGORIES,
                    f"{where}: failure_category.category must be one of {FAILURE_CATEGORIES}")
            require(category.get("basis") in FAILURE_BASES,
                    f"{where}: failure_category.basis must be one of {FAILURE_BASES}")
            require(isinstance(category.get("note"), str) and category["note"].strip(),
                    f"{where}: failure_category needs a note stating why")
            if category["basis"] == "DETERMINISTIC_EVIDENCE":
                evidence = category.get("evidence")
                require(isinstance(evidence, list) and evidence
                        and set(evidence) <= set(records[golden_id]["deterministic"]["signals"]),
                        f"{where}: DETERMINISTIC_EVIDENCE must cite signals present in the run record")


def review_summary(run: dict, review: dict) -> dict:
    """Aggregate semantic state after the overlay. The run artifact itself is left as it was."""
    validate_review(run, review)
    blocks = [review["items"][r["golden_id"]] for r in run["items"]]
    categories = Counter(b["failure_category"]["category"] for b in blocks if b.get("failure_category"))
    return {
        "schema_version": SUMMARY_SCHEMA, "kind": SUMMARY_KIND, "run_payload_sha256": run["payload_sha256"],
        "run_id": run["run"]["run_id"],
        "review_payload_sha256": digest(review),
        "semantic_review": semantic_tally(blocks),
        "item_states": {r["golden_id"]: review_state(review["items"][r["golden_id"]]) for r in run["items"]},
        "failure_categories": {c: categories.get(c, 0) for c in FAILURE_CATEGORIES},
        "items_without_category": [r["golden_id"] for r, b in zip(run["items"], blocks) if not b.get("failure_category")],
    }


# ------------------------------------------------------------------------------- CLI


def _read_run(path: str) -> dict:
    return verify_artifact(Path(path).read_bytes(), path)


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n", 1)[0])
    sub = parser.add_subparsers(dest="command", required=True)
    sub.add_parser("verify").add_argument("run")
    template = sub.add_parser("review-template")
    template.add_argument("run")
    template.add_argument("--output", required=True)
    summary = sub.add_parser("review-summary")
    summary.add_argument("run")
    summary.add_argument("review")
    summary.add_argument("--output")
    args = parser.parse_args(argv)
    try:
        run = _read_run(args.run)
        if args.command == "verify":
            print(f"VALID: {run['run']['run_id']} ({run['run']['run_class']}, {len(run['items'])} items)")
        elif args.command == "review-template":
            sha = integrity.write_new(Path(args.output), canonical_bytes(review_template(run)), ".m5-review-")
            print(f"wrote {args.output} sha256={sha}")
        else:
            result = review_summary(run, json.loads(Path(args.review).read_text(encoding="utf-8")))
            if args.output:
                sha = integrity.write_new(Path(args.output), canonical_bytes(result), ".m5-review-")
                print(f"wrote {args.output} sha256={sha}")
            else:
                sys.stdout.buffer.write(canonical_bytes(result))
        return 0
    except (IntegrityError, ValueError, KeyError, TypeError, OSError) as exc:
        print(f"FAILED: {type(exc).__name__}: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
