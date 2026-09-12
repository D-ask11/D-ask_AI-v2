from __future__ import annotations

import argparse
import hashlib
import math
import json
import re
import sys
import unicodedata
from pathlib import Path
from functools import lru_cache

try:
    from scripts.corpus_tools import CorpusError, load_manifest, validate as validate_corpus
except ModuleNotFoundError:
    from corpus_tools import CorpusError, load_manifest, validate as validate_corpus


FIELDS = {
    "id", "query", "question_type", "query_temporal_resolution", "diagnostic_tags",
    "evidence_groups", "partial_evidence_items", "hard_negatives", "reference_answer",
    "required_facts", "forbidden_claims",
}
REQUIRED = {"id", "query", "question_type", "query_temporal_resolution", "evidence_groups",
            "reference_answer", "required_facts", "forbidden_claims"}
EVIDENCE_FIELDS = {"document_id", "page", "quote", "semantic_note", "evidence_form"}
NEGATIVE_FIELDS = {"document_id", "temporal_conflict", "scope_mismatch_note"}
DERIVED_TAGS = {"ANSWERABLE", "UNANSWERABLE", "HAS_PARTIAL_EVIDENCE",
                "HAS_HARD_NEGATIVE", "TEMPORAL_CONFUSION", "PARTIAL_EVIDENCE"}
QUESTION_TYPES = {
    "ACADEMIC_SCHEDULE",
    "ADMISSION",
    "CURRICULUM",
    "AFTERSCHOOL_PROGRAM",
    "STUDENT_LIFE",
}


SCHEMA_PATH = Path(__file__).resolve().parents[1] / "evaluation/schemas/golden-dataset-v1.schema.json"
CANONICAL_DATASET_PATH = (
    Path(__file__).resolve().parents[1] / "evaluation/datasets/golden-v1.jsonl"
)


@lru_cache(maxsize=1)
def schema_validator():
    try:
        from jsonschema import Draft202012Validator
    except ImportError as exc:
        raise ValueError("JSON Schema dependency missing; install requirements-evaluation.txt") from exc
    schema = json.loads(SCHEMA_PATH.read_text(encoding="utf-8"))
    Draft202012Validator.check_schema(schema)
    return Draft202012Validator(schema)


def validate_structure(item):
    """Return structural errors without coercing the input or invoking semantics."""
    return [{"path": list(e.absolute_path), "schema_path": list(e.absolute_schema_path),
             "keyword": e.validator, "message": e.message}
            for e in schema_validator().iter_errors(item)]


def nonempty(value):
    return isinstance(value, str) and bool(value.strip())


def positive_page(value):
    # JSON Schema integer includes integral JSON numbers such as 2.0.
    return (type(value) is int and value >= 1) or (
        type(value) is float and math.isfinite(value) and value >= 1 and value.is_integer())


def unique_object(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError(f"duplicate JSON key: {key}")
        result[key] = value
    return result


def reject_constant(value):
    raise ValueError(f"non-JSON constant: {value}")


def load_items(path):
    items = []
    for line_no, line in enumerate(path.read_text(encoding="utf-8").splitlines(), 1):
        try:
            item = json.loads(line, object_pairs_hook=unique_object,
                              parse_constant=reject_constant)
        except ValueError as exc:
            raise ValueError(f"line {line_no}: {exc}") from exc
        if not isinstance(item, dict):
            raise ValueError(f"line {line_no}: expected object")
        items.append(item)
    if not items:
        raise ValueError("empty candidate file")
    return items


def sufficient(item, retrieved_document_ids):
    """Canonical §5 predicate for an item that passed structural inspection."""
    groups = item.get("evidence_groups") if isinstance(item, dict) else None
    if not isinstance(groups, list) or any(
        not isinstance(group, dict)
        or not isinstance(group.get("items"), list)
        or not group["items"]
        or any(
            not isinstance(evidence, dict) or not nonempty(evidence.get("document_id"))
            for evidence in group["items"]
        )
        for group in groups
    ):
        raise ValueError(
            "sufficient() requires structurally valid, non-empty evidence_groups"
        )
    retrieved = set(retrieved_document_ids)
    return any({e["document_id"] for e in group["items"]} <= retrieved for group in groups)


def normalize(text):
    # Source-text check only: no OCR correction, fuzzy matching or label rewriting.
    return " ".join(unicodedata.normalize("NFC", text).split())


def inspect_item(item, documents, source_texts=None):
    errors, reviews, temporal, locators = [], [], [], []
    blocked = ["canonical publication is a separate task"]

    def error(rule, message):
        errors.append({"rule": rule, "message": message})

    # Defensive guards for legacy direct callers; the schema owns representation.
    for field in sorted(REQUIRED - item.keys()):
        error("STRUCTURE", f"missing {field}")
    for field in sorted(item.keys() - FIELDS):
        # answerable is derived by V3, so a stored legacy value is a V3 error;
        # other unknown fields are representation errors.
        error("V3" if field == "answerable" else "STRUCTURE", f"non-canonical field: {field}")
    for field in ("id", "query", "reference_answer"):
        if not nonempty(item.get(field)):
            error("STRUCTURE", f"{field} must be non-empty text for inspection")
    question_type = item.get("question_type")
    if "question_type" in item and (
        not isinstance(question_type, str) or question_type not in QUESTION_TYPES
    ):
        error("§2.1", f"question_type must be one of {sorted(QUESTION_TYPES)}")
    if type(item.get("query_temporal_resolution")) is not bool:
        error("STRUCTURE", "query_temporal_resolution must be boolean for inspection")
    for field in ("required_facts", "forbidden_claims", "diagnostic_tags"):
        values = item.get(field, [])
        if not isinstance(values, list) or not all(nonempty(v) for v in values):
            error("STRUCTURE", f"{field} must be a list of non-empty text")
    tags = item.get("diagnostic_tags", [])
    if isinstance(tags, list):
        if any(isinstance(t, str) and t in DERIVED_TAGS for t in tags):
            error("§2.4", "diagnostic_tags duplicates a derived state")
        if tags:
            reviews.append("§2.4: manually verify all diagnostic tags are non-derivable")

    def evidence_list(values, location, sufficient_role):
        if not isinstance(values, list):
            error("STRUCTURE", f"{location}: expected list")
            return set()
        ids = []
        for index, evidence in enumerate(values):
            where = f"{location}[{index}]"
            if not isinstance(evidence, dict):
                error("STRUCTURE", f"{where}: expected evidence object")
                continue
            if evidence.keys() - EVIDENCE_FIELDS:
                error("STRUCTURE", f"{where}: unknown evidence fields")
            doc = evidence.get("document_id")
            if not nonempty(doc):
                error("§4.1", f"{where}: missing document_id")
            else:
                ids.append(doc)
                if doc not in documents:
                    error("§4.1", f"{where}: unresolved document_id {doc}")
            form = evidence.get("evidence_form")
            if not isinstance(form, str) or form not in {"PROSE", "TABLE", "LIST"}:
                error("§4.3", f"{where}: invalid evidence_form")
            for field in ("quote", "semantic_note"):
                if field in evidence and not nonempty(evidence[field]):
                    error("§4", f"{where}: supplied {field} must be non-empty text")
            if sufficient_role and isinstance(form, str) and form in {"PROSE", "LIST"} and not nonempty(evidence.get("quote")):
                error("§4.4", f"{where}: {form} requires quote")
            if sufficient_role and form == "TABLE" and not nonempty(evidence.get("semantic_note")):
                error("§4.4", f"{where}: TABLE requires semantic_note")
            if "page" in evidence and not positive_page(evidence["page"]):
                error("LOCATOR", f"{where}: expected positive 1-based physical page index")
            quote = evidence.get("quote")
            diagnostic = {"location": where, "document_id": doc,
                          "V7": "N/A" if form == "TABLE" and not nonempty(quote) else "NOT_APPLICABLE",
                          "source_check": "REVIEW_REQUIRED"}
            text = (source_texts or {}).get(doc) if isinstance(doc, str) else None
            if text is not None:
                pages = text.split("\f")
                while pages and not pages[-1].strip():
                    pages.pop()
                page = evidence.get("page")
                if positive_page(page):
                    if page > len(pages):
                        error("LOCATOR", f"{where}: page exceeds supplied extraction page count")
                        text = None
                    else:
                        text = pages[int(page) - 1]
                if text is not None and nonempty(quote):
                    diagnostic["source_check"] = (
                        "TEXT_MATCH" if normalize(quote) in normalize(text) else "WARNING_NO_TEXT_MATCH")
            locators.append(diagnostic)
        if len(ids) != len(set(ids)):
            error("V9", f"{location}: repeated document within role container")
        return set(ids)

    raw_groups = item.get("evidence_groups")
    groups = []
    if not isinstance(raw_groups, list):
        error("STRUCTURE", "evidence_groups must be a list")
    else:
        for index, group in enumerate(raw_groups):
            if not isinstance(group, dict) or set(group) != {"items"}:
                error("STRUCTURE", f"group {index}: expected only items; mode is not canonical")
                continue
            if not group["items"]:
                error("V3", f"group {index}: empty group would make sufficiency vacuously true")
            groups.append(evidence_list(group["items"], f"group[{index}]", True))
    for i, left in enumerate(groups):
        for right in groups[i + 1:]:
            if left == right:
                error("V2", "duplicate document sets across groups")
            elif left < right or right < left:
                error("V1", "strict subset group makes larger group non-minimal")
    support = set().union(*groups) if groups else set()
    partial = evidence_list(item.get("partial_evidence_items", []), "partial", False)
    negatives = item.get("hard_negatives", [])
    negative_ids = []
    if not isinstance(negatives, list):
        error("STRUCTURE", "hard_negatives must be a list")
        negatives = []
    for index, negative in enumerate(negatives):
        if not isinstance(negative, dict):
            error("STRUCTURE", f"negative {index}: expected object")
            continue
        if negative.keys() - NEGATIVE_FIELDS:
            error("STRUCTURE", f"negative {index}: unknown fields")
        doc = negative.get("document_id")
        if not nonempty(doc):
            error("§4.1", f"negative {index}: missing document_id")
            continue
        negative_ids.append(doc)
        if doc not in documents:
            error("§4.1", f"negative {index}: unresolved document_id {doc}")
        if "scope_mismatch_note" in negative and not nonempty(negative["scope_mismatch_note"]):
            error("V6", f"negative {index}: supplied mismatch note must be non-empty text")
        conflict = negative.get("temporal_conflict")
        if type(conflict) is not bool:
            error("V6", f"negative {index}: temporal_conflict must be boolean")
        elif not conflict and not nonempty(negative.get("scope_mismatch_note")):
            error("V6-B", f"negative {index}: non-temporal negative requires mismatch note")
        elif conflict:
            anchors = {k: documents.get(doc, {}).get(k) for k in
                       ("title", "target_academic_year", "published_at", "supersedes")
                       if documents.get(doc, {}).get(k) is not None}
            # A generic title alone is not a reliable temporal anchor. A title
            # with a year is only a candidate anchor, never proof of conflict.
            title = anchors.get("title")
            if not isinstance(title, str) or not re.search(r"(?:19|20)\d{2}", title):
                anchors.pop("title", None)
            temporal.append({"document_id": doc, "anchors": anchors,
                             "V6-A": "WARNING" if anchors else "N/A",
                             "reason": "available metadata does not automatically prove query-scope conflict"})
        reviews.append(f"V6: source-based justification review required for {doc}")
    hard = set(negative_ids)
    if len(hard) != len(negative_ids):
        error("V9", "repeated document in hard_negatives")
    for rule, overlap in (("V4", support & hard), ("V5", support & partial),
                          ("V8", (support & hard) | (support & partial) | (partial & hard))):
        if overlap:
            error(rule, f"roles overlap: {sorted(overlap)}")
    reviews.append("V1/V3: actual minimal sufficiency, answer support and corpus-wide absence require source review")
    reviews.append("V7/§4: table row/column relation and locator correctness require original-source review")
    return {"id": item.get("id"), "errors": errors, "blocked": blocked,
            "derived_answerable": bool(raw_groups) if isinstance(raw_groups, list) else None,
            "temporal_checks": temporal, "locator_checks": locators, "review_required": reviews}


def inspect_dataset(items, documents, source_texts=None, canonical=False):
    results = []
    for item in items:
        schema_errors = validate_structure(item)
        if schema_errors:
            # Malformed containers must never enter semantic set/locator operations.
            result = {"id": item.get("id") if isinstance(item, dict) else None,
                      "errors": [], "blocked": ["structural validation failed"],
                      "derived_answerable": None, "temporal_checks": [],
                      "locator_checks": [], "review_required": [],
                      "semantic_validation": "NOT_RUN"}
        else:
            result = inspect_item(item, documents, source_texts)
            if canonical:
                result["blocked"] = [
                    reason for reason in result["blocked"]
                    if reason != "canonical publication is a separate task"
                ]
            result["semantic_validation"] = "FAIL" if result["errors"] else "PASS"
        result["schema_errors"] = schema_errors
        results.append(result)
    seen = set()
    for item, result in zip(items, results):
        identity = item.get("id") if isinstance(item, dict) else None
        if nonempty(identity):
            if identity in seen:
                result["errors"].append({"rule": "IDENTITY", "message": "duplicate item id"})
                result["semantic_validation"] = "FAIL"
            seen.add(identity)
    semantic_count = sum(len(result["errors"]) for result in results)
    schema_count = sum(len(result["schema_errors"]) for result in results)
    count = semantic_count + schema_count
    canonical_valid = canonical and count == 0
    return {"status": ("ERROR" if count else
                       "CANONICAL_VALID" if canonical_valid else
                       "PENDING_CANONICAL_PUBLICATION"),
            "canonical_valid": canonical_valid, "item_count": len(items), "error_count": count,
            "schema_error_count": schema_count, "semantic_error_count": semantic_count,
            "schema_validation": "FAIL" if schema_count else "PASS",
            "semantic_validation": ("FAIL" if semantic_count else
                                    "INCOMPLETE" if schema_count else "PASS"),
            "items": results}


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--dataset", required=True, type=Path)
    parser.add_argument("--corpus", required=True, type=Path)
    parser.add_argument("--source-text-dir", type=Path,
                        help="Optional reviewer-provided <document_id>.txt extractions; not canonical anchors")
    args = parser.parse_args(argv)
    try:
        corpus_errors = validate_corpus(args.corpus)
        if corpus_errors:
            raise ValueError("corpus validation failed: " + "; ".join(corpus_errors))
        documents = {r["document_id"]: r for r in load_manifest(args.corpus)}
        source_texts = {}
        if args.source_text_dir:
            for doc in documents:
                path = args.source_text_dir / f"{doc}.txt"
                if path.is_file():
                    source_texts[doc] = path.read_text(encoding="utf-8")
        canonical = args.dataset.resolve() == CANONICAL_DATASET_PATH.resolve()
        report = inspect_dataset(load_items(args.dataset), documents, source_texts,
                                 canonical=canonical)
        report["dataset_sha256"] = hashlib.sha256(args.dataset.read_bytes()).hexdigest()
        report["corpus_manifest_sha256"] = hashlib.sha256((args.corpus / "manifest.jsonl").read_bytes()).hexdigest()
        print(json.dumps(report, ensure_ascii=False, indent=2))
        return 1 if report["error_count"] else 0 if report["canonical_valid"] else 2
    except (ValueError, OSError, CorpusError) as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
