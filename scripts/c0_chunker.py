"""Candidate-independent C0 over verified frozen P0 bytes; no parser execution."""
from __future__ import annotations

import argparse
import hashlib
import json
from pathlib import Path

from scripts import corpus_tools, p0_parser as p0

ROOT = p0.ROOT
P0_REVISION = "ce299728d9d0888964a1b280744cd7c451ccdca2"
P0_CONFIG_SHA = "2a749ebc44f8f05b2707dde33579c353d1070d925ba8d35ee187dc2b16243b30"
REPORT_PATH = "evaluation/parsed/pilot-v0.1/parse-report.json"
CORPUS_PATH = "evaluation/corpus/pilot-v0.1/manifest.jsonl"
FROZEN_FILES = {
    REPORT_PATH: "0735036120e61c10c3e252530a9100158e9cc9423c31f15edae2f2c89c70a320",
    "requirements-p0.lock": "82a0219d38bbeb3aaa046ecc1a36c483d4c7b342cc33adc28d50826fc93f46f4",
    CORPUS_PATH: "43a8d21ae997287a1125c9964c621d4135233c63a0ed5e0f73d10aea1a734cf4",
}
OUTPUT = ROOT / "evaluation/chunked/pilot-v0.1/c0"
CONFIG = {
    "method": "fixed-size character chunking", "chunk_size": 800, "overlap": 0,
    "character_semantics": "Python str Unicode code points", "normalization": "none",
    "PDF_boundary": "physical page", "HWP_boundary": "BodyText section",
    "empty_boundary": "no chunks", "final_short_chunk": "retain",
    "ordering": "document_id Unicode ascending, boundary identity numeric ascending, ordinal ascending",
    "ordinal": "zero-based within boundary",
    "chunk_id": "c0- + SHA-256 of canonical JSON [document_id, boundary_type, boundary_identity, ordinal]",
    "serialization": "UTF-8 JSON, sort_keys=true, ensure_ascii=false, indent=2, allow_nan=false, trailing LF",
}
canonical_bytes = p0.canonical_bytes


class ChunkError(ValueError):
    """Input or chunk identity failed verification."""


def sha(payload: bytes) -> str:
    return hashlib.sha256(payload).hexdigest()


def chunk_id(document_id, boundary_type, boundary_identity, ordinal):
    return "c0-" + sha(canonical_bytes([document_id, boundary_type, boundary_identity, ordinal]))


def chunk_document(document: dict, text: str) -> list[dict]:
    """Slice each P0 span independently, preserving every code point inside it."""
    source_type = document["source_type"]
    if source_type not in {"PDF", "HWP"}:
        raise ChunkError("unsupported source type")
    kind = "page" if source_type == "PDF" else "section"
    spans = sorted(document[kind + "_boundaries"], key=lambda b: b[kind])
    seen, chunks, previous_end = set(), [], 0
    for boundary in spans:
        identity = boundary[kind]
        if type(identity) is not int or identity < (1 if kind == "page" else 0):
            raise ChunkError("invalid boundary identity")
        if identity in seen:
            raise ChunkError("duplicate boundary identity")
        seen.add(identity)
        start, end = boundary["char_start"], boundary["char_end"]
        if type(start) is not int or type(end) is not int or not previous_end <= start <= end <= len(text):
            raise ChunkError("invalid or overlapping boundary span")
        previous_end = end
        if kind == "section" and boundary["stream"] != f"BodyText/Section{identity}":
            raise ChunkError("section stream identity mismatch")
        for ordinal, offset in enumerate(range(start, end, CONFIG["chunk_size"])):
            raw = text[offset:min(offset + CONFIG["chunk_size"], end)]
            provenance = {kind: identity}
            if kind == "section":
                provenance["stream"] = boundary["stream"]
            chunks.append(dict(
                document_id=document["document_id"], source_type=source_type,
                chunk_id=chunk_id(document["document_id"], kind, identity, ordinal),
                chunk_ordinal=ordinal, raw_text=raw, character_length=len(raw),
                boundary_type=kind, boundary_identity=identity, provenance=provenance,
                char_start=offset, char_end=offset + len(raw),
            ))
    return chunks


def build_chunks(documents: list[dict], texts: dict[str, str]) -> list[dict]:
    ids = [d["document_id"] for d in documents]
    if len(set(ids)) != len(ids):
        raise ChunkError("duplicate document identity")
    chunks = []
    for document in sorted(documents, key=lambda d: d["document_id"]):
        chunks.extend(chunk_document(document, texts[document["document_id"]]))
    ids = [c["chunk_id"] for c in chunks]
    if len(set(ids)) != len(ids):
        raise ChunkError("duplicate chunk_id")
    return chunks


def validate_chunks(chunks, documents, texts):
    ids = [c["chunk_id"] for c in chunks]
    if len(ids) != len(set(ids)):
        raise ChunkError("duplicate chunk_id")
    # Exact reconstruction verifies all fields, order, coverage, offsets and bytes.
    if canonical_bytes(chunks) != canonical_bytes(build_chunks(documents, texts)):
        raise ChunkError("chunks disagree with C0 slicing or P0 provenance")


def load_inputs(root=ROOT):
    for path, expected in FROZEN_FILES.items():
        if sha((root / path).read_bytes()) != expected:
            raise ChunkError(f"frozen input hash mismatch: {path}")
    report = p0.validate(json.loads((root / REPORT_PATH).read_bytes()))
    if report["control"]["config_sha256"] != P0_CONFIG_SHA:
        raise ChunkError("P0 config hash mismatch")
    if report["source_corpus"]["sha256"] != FROZEN_FILES[CORPUS_PATH]:
        raise ChunkError("P0 corpus identity mismatch")
    corpus = root / Path(CORPUS_PATH).parent
    errors = corpus_tools.validate(corpus)
    if errors:
        raise ChunkError("; ".join(errors))
    records = {r["document_id"]: r for r in corpus_tools.load_manifest(corpus)}
    documents = report["documents"]
    if len(documents) != 7 or set(records) != {d["document_id"] for d in documents}:
        raise ChunkError("expected all seven corpus documents")
    texts = {}
    for document in documents:
        if document["parse_status"] != "SUCCESS" or document["repeat_identical"] is not True:
            raise ChunkError("requires deterministic P0 SUCCESS for every document")
        record = records[document["document_id"]]
        if document["source_type"] != record["source_type"] or document["source"] != {
                k: record[k] for k in ("local_path", "sha256", "size_bytes")}:
            raise ChunkError("document provenance mismatch")
        info = document["text"]
        path = (root / info["path"]).resolve()
        if not path.is_relative_to(root.resolve()):
            raise ChunkError("text path escapes repository")
        payload = path.read_bytes()  # decode bytes: never universal-newline translation
        text = payload.decode("utf-8")
        if (sha(payload), len(payload), len(text)) != (info["sha256"], info["bytes"], info["characters"]):
            raise ChunkError("P0 text integrity mismatch")
        texts[document["document_id"]] = text
    return report, texts


def generate():
    report, texts = load_inputs()
    chunks = build_chunks(report["documents"], texts)
    validate_chunks(chunks, report["documents"], texts)
    payload = canonical_bytes(chunks)
    documents = []
    for doc in sorted(report["documents"], key=lambda d: d["document_id"]):
        selected = [c for c in chunks if c["document_id"] == doc["document_id"]]
        documents.append(dict(document_id=doc["document_id"], source_type=doc["source_type"],
            boundary_count=len(doc["page_boundaries"] or doc["section_boundaries"]),
            chunk_count=len(selected), max_chunk_char_length=max((c["character_length"] for c in selected), default=0)))
    evidence = dict(schema_version="1", control=dict(control_id="C0",
        implementation="scripts.c0_chunker:build_chunks", version="1", config=CONFIG,
        config_sha256=sha(canonical_bytes(CONFIG))),
        p0_source_revision=P0_REVISION, p0_control=report["control"],
        inputs=[dict(path=p, sha256=h) for p, h in sorted(FROZEN_FILES.items())],
        payload=dict(path="chunks/common.json", sha256=sha(payload), size_bytes=len(payload)),
        documents=documents, summary=dict(document_count=len(documents),
            boundary_count=sum(d["boundary_count"] for d in documents), chunk_count=len(chunks),
            max_chunk_char_length=max((c["character_length"] for c in chunks), default=0)))
    return payload, canonical_bytes(evidence)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out-dir", type=Path, default=OUTPUT)
    parser.add_argument("--verify-dir", type=Path,
                        help="verify existing common payload and report against frozen inputs")
    args = parser.parse_args()
    try:
        if args.verify_dir is not None:
            payload, report = generate()
            if ((args.verify_dir / "chunks/common.json").read_bytes() != payload
                    or (args.verify_dir / "chunk-report.json").read_bytes() != report):
                raise ChunkError("common artifact bytes disagree with frozen inputs")
            print(f"PASS: verified common C0 SHA-256={sha(payload)}")
            return 0
        if args.out_dir.exists():
            raise ChunkError("output directory already exists; use a fresh directory")
        payload, report = generate()
        p0.write_bytes(args.out_dir / "chunks/common.json", payload)
        p0.write_bytes(args.out_dir / "chunk-report.json", report)
    except (OSError, ValueError, p0.ParserError) as exc:
        parser.exit(1, f"ERROR: {exc}\n")
    print(f"PASS: common C0 SHA-256={sha(payload)}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
