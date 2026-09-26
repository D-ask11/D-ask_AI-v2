"""Stage 3 chunking variants; Benchmark Plan §6.3.

Stage 2 froze chunking to C0 so that embedding was the only variable. Stage 3
adds chunking as a second variable, so this module produces the alternative
configurations *without* touching the frozen C0 implementation.

Three variants, each changing exactly one parameter against the control:

    C0   chunk_size 800   overlap 0     frozen control (Stage 2 baseline)
    C1   chunk_size 400   overlap 0     granularity only
    C2   chunk_size 800   overlap 100   overlap only

Everything else C0 owns is inherited verbatim from `c0_chunker.CONFIG`:
character semantics, normalization, the PDF page / HWP BodyText section
boundaries, empty-boundary and final-short-chunk handling, ordering and
serialization. This module never restates those decisions, it copies them, so a
C0 change cannot silently diverge from a Stage 3 variant.

Two properties are load-bearing and are enforced rather than asserted in prose:

1. **Boundary validation is not reimplemented.** Every document is first passed
   through the frozen `c0_chunker.chunk_document`, which owns the P0 provenance
   checks (boundary identity type/minimum, duplicates, span ordering, HWP
   stream identity, unsupported source types). Only the offset arithmetic is
   this module's own.
2. **The C0 variant is the frozen C0, byte for byte.** `chunk_document` compares
   its own output against that reference whenever the variant is C0, so every
   Stage 3 run re-proves that the generic slicer reduces to the control at
   overlap 0. A C1/C2 result whose harness could not reproduce C0 is worthless.

Chunk identity stays *identity*-derived, never content-derived, exactly as C0
argues: two byte-identical chunks in different documents keep distinct IDs,
which is what preserves the `academic-calendar` exact document-score ties
instead of collapsing them. C0 reuses the frozen identity tuple unchanged. C1
and C2 additionally hash their `config_sha256`, because C2 shares C0's chunk
size and would otherwise mint the same ID for a short boundary's only chunk.

Nothing here is written to the repository. Benchmark Plan §5.1 keeps the actual
chunking values with the run manifest, and `evaluation/chunked/` is a protected
path of the frozen C0 revision (`c0_tokenizer_preflight.validate_revision`), so
C1/C2 payloads are re-derived deterministically per run and only their SHA-256
reaches the result artifact.

Run: python -m scripts.stage3_chunker --variant C1
"""
import argparse
from dataclasses import dataclass
import json
from types import MappingProxyType

from scripts import c0_chunker as c0

ChunkError = c0.ChunkError
canonical_bytes = c0.canonical_bytes
sha = c0.sha


@dataclass(frozen=True)
class Variant:
    """One Stage 3 chunking configuration; Run Manifest Spec §4.3 control_id."""

    control_id: str
    chunk_size: int
    overlap: int

    @property
    def stride(self) -> int:
        return self.chunk_size - self.overlap

    def validate(self):
        # Fail closed on accidental edits/overrides of the declared variants.
        if VARIANTS.get(self.control_id) != self:
            raise ChunkError("configuration differs from the declared Stage 3 variant")
        if type(self.chunk_size) is not int or self.chunk_size < 1:
            raise ChunkError("chunk_size must be a positive integer")
        if type(self.overlap) is not int or not 0 <= self.overlap < self.chunk_size:
            raise ChunkError("overlap must be a non-negative integer below chunk_size")

    def config(self):
        """C0's configuration with this variant's two parameters substituted.

        For C0 the result is byte-identical to `c0_chunker.CONFIG`, so its
        `config_sha256` equals the frozen control's.
        """
        config = dict(c0.CONFIG)
        config["chunk_size"] = self.chunk_size
        config["overlap"] = self.overlap
        if self.control_id != "C0":
            config["stride"] = self.stride
            config["overlap_semantics"] = (
                "advance by stride inside one boundary; the chunk that first reaches the "
                "boundary end is the last one, so no chunk is contained in its predecessor")
            config["chunk_id"] = (
                self.control_id.lower() + "- + SHA-256 of canonical JSON "
                "[config_sha256, document_id, boundary_type, boundary_identity, ordinal]")
        return config

    def config_sha256(self):
        return sha(canonical_bytes(self.config()))


VARIANTS = MappingProxyType({v.control_id: v for v in (
    Variant("C0", 800, 0),
    Variant("C1", 400, 0),
    Variant("C2", 800, 100),
)})

# Derived every run and compared; never substituted for the derivation itself.
# Pure boundary arithmetic over the frozen P0 report, so a drift here means an
# input changed, not that a variant was "retuned".
FROZEN_CHUNK_COUNTS = MappingProxyType(dict(C0=159, C1=302, C2=171))


def chunk_id(variant, config_sha, document_id, boundary_type, boundary_identity, ordinal):
    """Identity-derived chunk ID; C0 keeps the frozen tuple untouched."""
    if variant.control_id == "C0":
        return c0.chunk_id(document_id, boundary_type, boundary_identity, ordinal)
    return variant.control_id.lower() + "-" + sha(canonical_bytes(
        [config_sha, document_id, boundary_type, boundary_identity, ordinal]))


def offsets(start, end, variant):
    """Slice starts inside one boundary; §C1/C2 overlap semantics.

    Emits `start` for a non-empty span and then advances by `stride` until a
    chunk reaches `end`. At overlap 0 this is exactly `range(start, end, size)`.
    """
    if end <= start:
        return []
    values, offset = [], start
    while offset < end:
        values.append(offset)
        if offset + variant.chunk_size >= end:
            break
        offset += variant.stride
    return values


def chunk_document(variant, config_sha, document, text):
    """Slice one document; boundary validation is the frozen C0's, not ours."""
    variant.validate()
    # Owns every P0 provenance check: source type, identity type/minimum,
    # duplicates, span ordering, HWP stream identity. Raises c0.ChunkError.
    reference = c0.chunk_document(document, text)

    kind = "page" if document["source_type"] == "PDF" else "section"
    chunks = []
    for boundary in sorted(document[kind + "_boundaries"], key=lambda b: b[kind]):
        identity = boundary[kind]
        start, end = boundary["char_start"], boundary["char_end"]
        provenance = {kind: identity}
        if kind == "section":
            provenance["stream"] = boundary["stream"]
        for ordinal, offset in enumerate(offsets(start, end, variant)):
            raw = text[offset:min(offset + variant.chunk_size, end)]
            chunks.append(dict(
                document_id=document["document_id"], source_type=document["source_type"],
                chunk_id=chunk_id(variant, config_sha, document["document_id"], kind,
                                  identity, ordinal),
                chunk_ordinal=ordinal, raw_text=raw, character_length=len(raw),
                boundary_type=kind, boundary_identity=identity, provenance=provenance,
                char_start=offset, char_end=offset + len(raw),
            ))
    if variant.control_id == "C0" and canonical_bytes(chunks) != canonical_bytes(reference):
        raise ChunkError("C0 variant does not reproduce the frozen C0 slicing")
    return chunks


def build_chunks(variant, documents, texts):
    """Canonical C0 ordering: document_id, then boundary identity, then ordinal."""
    ids = [d["document_id"] for d in documents]
    if len(set(ids)) != len(ids):
        raise ChunkError("duplicate document identity")
    config_sha = variant.config_sha256()
    chunks = []
    for document in sorted(documents, key=lambda d: d["document_id"]):
        chunks.extend(chunk_document(variant, config_sha, document,
                                     texts[document["document_id"]]))
    ids = [c["chunk_id"] for c in chunks]
    if len(set(ids)) != len(ids):
        raise ChunkError("duplicate chunk_id")
    return chunks


def summarize(variant, documents, chunks):
    """The C0 chunk-report projection, for a variant that is never written out."""
    rows = []
    for document in sorted(documents, key=lambda d: d["document_id"]):
        selected = [c for c in chunks if c["document_id"] == document["document_id"]]
        rows.append(dict(
            document_id=document["document_id"], source_type=document["source_type"],
            boundary_count=len(document["page_boundaries"] or document["section_boundaries"]),
            chunk_count=len(selected),
            max_chunk_char_length=max((c["character_length"] for c in selected), default=0)))
    return rows, dict(document_count=len(rows),
                      boundary_count=sum(r["boundary_count"] for r in rows),
                      chunk_count=len(chunks),
                      max_chunk_char_length=max(
                          (c["character_length"] for c in chunks), default=0))


def derive(variant, documents, texts):
    """Chunks plus the control record Run Manifest Spec §4.3/RM5 requires."""
    variant.validate()
    chunks = build_chunks(variant, documents, texts)
    if len(chunks) != FROZEN_CHUNK_COUNTS[variant.control_id]:
        raise ChunkError(
            f"derived chunk_count={len(chunks)} differs from the frozen "
            f"{variant.control_id} baseline {FROZEN_CHUNK_COUNTS[variant.control_id]!r}")
    payload = canonical_bytes(chunks)
    rows, summary = summarize(variant, documents, chunks)
    control = dict(control_id=variant.control_id,
                   implementation="scripts.stage3_chunker:build_chunks", version="1",
                   config=variant.config(), config_sha256=variant.config_sha256(),
                   payload=dict(sha256=sha(payload), size_bytes=len(payload)),
                   documents=rows, summary=summary)
    return chunks, control


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--variant", choices=sorted(VARIANTS), required=True)
    args = parser.parse_args(argv)
    try:
        report, texts = c0.load_inputs()
        _, control = derive(VARIANTS[args.variant], report["documents"], texts)
    except (OSError, ValueError) as exc:
        parser.exit(1, f"ERROR: {type(exc).__name__}: {exc}\n")
    print(json.dumps(control, ensure_ascii=False, indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
