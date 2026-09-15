"""C0 boundary, byte identity and real frozen-input integration checks."""
import copy
import tempfile
import subprocess
import sys
import unittest
from pathlib import Path
from unittest.mock import patch

from scripts import c0_chunker as c0

# P0 text output is a gitignored derivative of the source documents, so it is
# absent on a fresh checkout. Producing it needs the frozen Poppler/pyhwp pair
# (see requirements-p0.lock); tests that consume it skip when it is missing.
P0_TEXT = c0.ROOT / "evaluation/parsed/pilot-v0.1/text"
requires_p0_text = unittest.skipUnless(
    P0_TEXT.is_dir() and any(P0_TEXT.glob("*.txt")),
    "P0 text output unavailable; run scripts.p0_parser first")


def fixture(parts, kind="page", document_id="example"):
    separator = "\f" if kind == "page" else "\n"
    boundaries, offset = [], 0
    for i, part in enumerate(parts):
        boundary = {kind: i + (kind == "page"), "char_start": offset,
                    "char_end": offset + len(part)}
        if kind == "section":
            boundary["stream"] = f"BodyText/Section{i}"
        boundaries.append(boundary)
        offset += len(part) + len(separator)
    return {"document_id": document_id, "source_type": "PDF" if kind == "page" else "HWP",
            kind + "_boundaries": boundaries}, separator.join(parts)


class C0Tests(unittest.TestCase):
    def test_sizes_and_exact_coverage(self):
        for size, expected in [(0, []), (799, [799]), (800, [800]),
                               (801, [800, 1]), (2409, [800, 800, 800, 9])]:
            with self.subTest(size=size):
                doc, text = fixture(["가" * size])
                chunks = c0.chunk_document(doc, text)
                self.assertEqual([c["character_length"] for c in chunks], expected)
                self.assertEqual("".join(c["raw_text"] for c in chunks), text)
                self.assertEqual([c["char_start"] for c in chunks], list(range(0, size, 800)))
                self.assertTrue(all(0 < c["character_length"] <= 800 for c in chunks))

    def test_unicode_and_whitespace_preserved(self):
        text = " " * 799 + "😀e\u0301\r\n\t  "
        doc, _ = fixture([text])
        chunks = c0.chunk_document(doc, text)
        self.assertEqual(chunks[0]["raw_text"], text[:800])
        self.assertEqual(chunks[1]["raw_text"], text[800:])
        self.assertEqual("".join(c["raw_text"] for c in chunks), text)

    def test_pdf_and_hwp_boundaries(self):
        for kind in ["page", "section"]:
            with self.subTest(kind=kind):
                parts = ["A" * 801, "", "B" * 1700]
                doc, text = fixture(parts, kind)
                chunks = c0.chunk_document(doc, text)
                self.assertEqual(len(chunks), 5)
                for boundary, part in zip(doc[kind + "_boundaries"], parts):
                    selected = [c for c in chunks if c["boundary_identity"] == boundary[kind]]
                    self.assertEqual("".join(c["raw_text"] for c in selected), part)
                    self.assertEqual([c["chunk_ordinal"] for c in selected], list(range(len(selected))))
                    for chunk in selected:
                        self.assertEqual(chunk["document_id"], "example")
                        self.assertEqual(chunk["raw_text"], text[chunk["char_start"]:chunk["char_end"]])
                        self.assertGreaterEqual(chunk["char_start"], boundary["char_start"])
                        self.assertLessEqual(chunk["char_end"], boundary["char_end"])
                        self.assertEqual(chunk["provenance"][kind], boundary[kind])
                        if kind == "section":
                            self.assertNotIn("page", chunk["provenance"])
                            self.assertEqual(chunk["provenance"]["stream"], boundary["stream"])

    def test_ordering_and_serialization(self):
        a, ta = fixture(["A" * 900, "B"], document_id="a")
        b, tb = fixture(["C", "D"], "section", "b")
        texts = {"a": ta, "b": tb}
        expected = c0.build_chunks([a, b], texts)
        a["page_boundaries"].reverse()
        b["section_boundaries"].reverse()
        actual = c0.build_chunks([b, a], texts)
        self.assertEqual(c0.canonical_bytes(actual), c0.canonical_bytes(expected))
        self.assertEqual([c["chunk_id"] for c in actual], [c["chunk_id"] for c in expected])

    def test_identity_scope_and_candidate_independence(self):
        doc, text = fixture(["A"])
        baseline = c0.chunk_document(doc, text)
        for candidate in ["BAAI/bge-m3", "Qwen/Qwen3-Embedding-0.6B",
                          "kakaocorp/kanana-nano-2.1b-embedding"]:
            # Candidate metadata is not consumed by C0 or its identity function.
            self.assertEqual(c0.chunk_document(dict(doc, candidate=candidate), text), baseline)
        self.assertEqual(len({c0.chunk_id(*identity) for identity in [
            ("a", "page", 1, 0), ("b", "page", 1, 0), ("a", "section", 1, 0),
            ("a", "page", 2, 0), ("a", "page", 1, 1)]}), 5)

    def test_duplicate_rejection(self):
        doc, text = fixture(["A", "B"])
        with self.assertRaisesRegex(c0.ChunkError, "duplicate document"):
            c0.build_chunks([doc, doc], {"example": text})
        with patch.object(c0, "chunk_id", return_value="collision"):
            with self.assertRaisesRegex(c0.ChunkError, "duplicate chunk_id"):
                c0.build_chunks([doc], {"example": text})
        chunks = c0.build_chunks([doc], {"example": text})
        with self.assertRaisesRegex(c0.ChunkError, "duplicate chunk_id"):
            c0.validate_chunks(chunks + chunks, [doc], {"example": text})
        doc["page_boundaries"].append(doc["page_boundaries"][0])
        with self.assertRaisesRegex(c0.ChunkError, "duplicate boundary"):
            c0.chunk_document(doc, text)

    def test_invalid_spans_and_provenance(self):
        for field, value in [("char_start", -1), ("char_end", 100), ("section", -1),
                             ("stream", "BodyText/Section99")]:
            doc, text = fixture(["A"], "section")
            doc["section_boundaries"][0][field] = value
            with self.assertRaises(c0.ChunkError):
                c0.chunk_document(doc, text)

    def test_tampered_chunk_rejection(self):
        doc, text = fixture(["A" * 900])
        chunks = c0.build_chunks([doc], {"example": text})
        for field, value in [("raw_text", ""), ("character_length", 801),
                             ("document_id", "wrong"), ("char_start", 1),
                             ("provenance", {"page": 2})]:
            changed = copy.deepcopy(chunks)
            changed[0][field] = value
            with self.assertRaises(c0.ChunkError):
                c0.validate_chunks(changed, [doc], {"example": text})

    def test_frozen_hash_rejection(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            path = root / c0.REPORT_PATH
            path.parent.mkdir(parents=True)
            path.write_bytes(b"{}")
            with self.assertRaisesRegex(c0.ChunkError, "hash mismatch"):
                c0.load_inputs(root)

    @requires_p0_text
    def test_real_seven_document_integration(self):
        report, texts = c0.load_inputs()
        self.assertEqual(len(report["documents"]), 7)
        chunks = c0.build_chunks(report["documents"], texts)
        c0.validate_chunks(chunks, report["documents"], texts)
        self.assertEqual({c["document_id"] for c in chunks}, set(texts))
        for document in report["documents"]:
            kind = "page" if document["source_type"] == "PDF" else "section"
            for boundary in document[kind + "_boundaries"]:
                selected = [c for c in chunks if c["document_id"] == document["document_id"]
                            and c["boundary_identity"] == boundary[kind]]
                self.assertEqual("".join(c["raw_text"] for c in selected),
                                 texts[document["document_id"]][boundary["char_start"]:boundary["char_end"]])
        self.assertEqual(c0.generate(), c0.generate())

    @requires_p0_text
    def test_separate_invocations_and_artifact_verification(self):
        with tempfile.TemporaryDirectory() as directory:
            paths = [Path(directory) / name for name in ("first", "second")]
            command = [sys.executable, "-m", "scripts.c0_chunker"]
            for path in paths:
                subprocess.run(command + ["--out-dir", str(path)], check=True, capture_output=True)
            for name in ("chunks/common.json", "chunk-report.json"):
                self.assertEqual((paths[0] / name).read_bytes(), (paths[1] / name).read_bytes())
            subprocess.run(command + ["--verify-dir", str(paths[0])], check=True, capture_output=True)
            result = subprocess.run(command + ["--out-dir", str(paths[0])], capture_output=True)
            self.assertNotEqual(result.returncode, 0)
            (paths[0] / "chunks/common.json").write_bytes(b"[]\n")
            result = subprocess.run(command + ["--verify-dir", str(paths[0])], capture_output=True)
            self.assertNotEqual(result.returncode, 0)
