"""Stage 3 variant slicing: determinism, boundaries, overlap, identity, counts.

No model, no GPU and no embedding call. The real-input cases that need the
gitignored P0 text skip without it; the chunk-count case does not, because it
is pure boundary arithmetic over the committed parse report.
"""
import json
from types import MappingProxyType
import unittest
from unittest.mock import patch

from scripts import c0_chunker as c0
from scripts import stage3_chunker as cx

P0_TEXT = c0.ROOT / "evaluation/parsed/pilot-v0.1/text"
requires_p0_text = unittest.skipUnless(
    P0_TEXT.is_dir() and any(P0_TEXT.glob("*.txt")),
    "P0 text output unavailable; run scripts.p0_parser first")

C0, C1, C2 = (cx.VARIANTS[name] for name in ("C0", "C1", "C2"))


def fixture(parts, kind="page", document_id="example"):
    """One document whose boundaries are `parts`, joined by the P0 separator."""
    separator = "\f" if kind == "page" else "\n"
    boundaries, offset = [], 0
    for i, part in enumerate(parts):
        boundary = {kind: i + (kind == "page"), "char_start": offset,
                    "char_end": offset + len(part)}
        if kind == "section":
            boundary["stream"] = f"BodyText/Section{i}"
        boundaries.append(boundary)
        offset += len(part) + len(separator)
    return ({"document_id": document_id, "source_type": "PDF" if kind == "page" else "HWP",
             kind + "_boundaries": boundaries}, separator.join(parts))


def chunks_of(variant, document, text):
    return cx.chunk_document(variant, variant.config_sha256(), document, text)


def parse_report():
    return json.loads((c0.ROOT / c0.REPORT_PATH).read_bytes())


class VariantDeclarationTests(unittest.TestCase):
    def test_exactly_one_parameter_changes_against_the_control(self):
        self.assertEqual((C0.chunk_size, C0.overlap), (800, 0))
        self.assertEqual((C1.chunk_size, C1.overlap), (400, 0))
        self.assertEqual((C2.chunk_size, C2.overlap), (800, 100))
        # C1 moves size only, C2 moves overlap only.
        self.assertEqual(C1.overlap, C0.overlap)
        self.assertEqual(C2.chunk_size, C0.chunk_size)

    def test_c0_config_is_byte_identical_to_the_frozen_control(self):
        self.assertEqual(C0.config(), dict(c0.CONFIG))
        self.assertEqual(C0.config_sha256(), c0.sha(c0.canonical_bytes(c0.CONFIG)))

    def test_the_c0_variant_hash_matches_the_published_chunk_report(self):
        # The committed C0 report is the control's recorded identity; a variant
        # table that drifted from it would silently change what "C0" means.
        report = json.loads((c0.OUTPUT / "chunk-report.json").read_bytes())
        self.assertEqual(C0.config_sha256(), report["control"]["config_sha256"])
        self.assertEqual(report["control"]["config"]["chunk_size"], C0.chunk_size)
        self.assertEqual(report["control"]["config"]["overlap"], C0.overlap)
        for variant in (C1, C2):
            with self.subTest(variant=variant.control_id):
                self.assertNotEqual(variant.config_sha256(), report["control"]["config_sha256"])

    def test_variants_inherit_every_other_c0_semantic(self):
        shared = set(c0.CONFIG) - {"chunk_size", "overlap", "chunk_id"}
        for variant in (C1, C2):
            with self.subTest(variant=variant.control_id):
                config = variant.config()
                for key in shared:
                    self.assertEqual(config[key], c0.CONFIG[key])

    def test_config_hashes_separate_the_variants(self):
        hashes = {v.control_id: v.config_sha256() for v in cx.VARIANTS.values()}
        self.assertEqual(len(set(hashes.values())), 3)

    def test_a_tampered_variant_is_refused(self):
        forged = cx.Variant("C1", 512, 0)
        with self.assertRaises(cx.ChunkError):
            forged.validate()
        document, text = fixture(["a" * 900])
        with self.assertRaises(cx.ChunkError):
            chunks_of(forged, document, text)

    def test_overlap_must_stay_below_the_chunk_size(self):
        # The declared table itself is guarded: an edit that made overlap reach
        # or pass the chunk size would produce chunks contained in their
        # predecessors, so validate() refuses it even when the id matches.
        for size, overlap in ((800, 800), (800, 900), (800, -1), (0, 0)):
            with self.subTest(size=size, overlap=overlap):
                forged = cx.Variant("C2", size, overlap)
                table = MappingProxyType(dict(cx.VARIANTS, C2=forged))
                with patch.object(cx, "VARIANTS", table):
                    with self.assertRaises(cx.ChunkError):
                        forged.validate()


class OffsetTests(unittest.TestCase):
    def test_overlap_zero_is_exactly_the_c0_range(self):
        for length in (0, 1, 399, 400, 401, 800, 1800, 2409):
            with self.subTest(length=length):
                self.assertEqual(cx.offsets(0, length, C0), list(range(0, length, 800)))
                self.assertEqual(cx.offsets(0, length, C1), list(range(0, length, 400)))

    def test_overlap_advances_by_stride(self):
        self.assertEqual(C2.stride, 700)
        self.assertEqual(cx.offsets(0, 7000, C2), list(range(0, 6301, 700)))

    def test_no_chunk_is_contained_in_its_predecessor(self):
        # A naive range(start, end, stride) would emit 700 here, a slice wholly
        # inside [0, 800).
        self.assertEqual(cx.offsets(0, 800, C2), [0])
        self.assertEqual(cx.offsets(0, 801, C2), [0, 700])

    def test_an_empty_span_yields_nothing(self):
        for variant in (C0, C1, C2):
            with self.subTest(variant=variant.control_id):
                self.assertEqual(cx.offsets(5, 5, variant), [])

    def test_offsets_are_relative_to_the_boundary_start(self):
        self.assertEqual(cx.offsets(1000, 2400, C1), [1000, 1400, 1800, 2200])


class SlicingTests(unittest.TestCase):
    def test_c1_sizes_and_exact_coverage(self):
        for length, expected in ((0, []), (399, [399]), (400, [400]),
                                 (401, [400, 1]), (1205, [400, 400, 400, 5])):
            with self.subTest(length=length):
                document, text = fixture(["가" * length])
                chunks = chunks_of(C1, document, text)
                self.assertEqual([c["character_length"] for c in chunks], expected)
                self.assertEqual("".join(c["raw_text"] for c in chunks), text)

    def test_c2_adjacent_chunks_overlap_by_exactly_the_configured_amount(self):
        document, text = fixture(["가" * 3000])
        chunks = chunks_of(C2, document, text)
        self.assertEqual([c["character_length"] for c in chunks], [800, 800, 800, 800, 200])
        for previous, current in zip(chunks, chunks[1:]):
            self.assertEqual(previous["char_end"] - current["char_start"], C2.overlap)
            self.assertEqual(previous["raw_text"][-C2.overlap:],
                             current["raw_text"][:C2.overlap])

    def test_the_union_of_chunks_covers_the_whole_boundary(self):
        for variant in (C0, C1, C2):
            for length in (1, 799, 800, 801, 2000, 3000):
                with self.subTest(variant=variant.control_id, length=length):
                    document, text = fixture(["가" * length])
                    chunks = chunks_of(variant, document, text)
                    covered = set()
                    for chunk in chunks:
                        covered |= set(range(chunk["char_start"], chunk["char_end"]))
                    self.assertEqual(covered, set(range(length)))

    def test_slicing_never_crosses_a_boundary(self):
        for variant in (C0, C1, C2):
            with self.subTest(variant=variant.control_id):
                document, text = fixture(["가" * 500, "나" * 500, "다" * 900])
                chunks = chunks_of(variant, document, text)
                for chunk in chunks:
                    self.assertEqual(set(chunk["raw_text"]), {"가나다"[chunk["boundary_identity"] - 1]})
                    self.assertEqual(chunk["raw_text"],
                                     text[chunk["char_start"]:chunk["char_end"]])

    def test_overlap_never_reaches_back_into_the_previous_boundary(self):
        document, text = fixture(["가" * 900, "나" * 900])
        chunks = chunks_of(C2, document, text)
        starts = {c["boundary_identity"]: min(
            x["char_start"] for x in chunks if x["boundary_identity"] == c["boundary_identity"])
            for c in chunks}
        self.assertEqual(starts[1], 0)
        self.assertEqual(starts[2], 901)  # 900 characters plus the page separator.

    def test_a_boundary_shorter_than_the_chunk_size_yields_one_chunk(self):
        for variant in (C0, C1, C2):
            with self.subTest(variant=variant.control_id):
                document, text = fixture(["가" * 100])
                self.assertEqual(len(chunks_of(variant, document, text)), 1)

    def test_an_empty_boundary_produces_no_chunks(self):
        for variant in (C0, C1, C2):
            with self.subTest(variant=variant.control_id):
                document, text = fixture(["", "가" * 10])
                chunks = chunks_of(variant, document, text)
                self.assertEqual([c["boundary_identity"] for c in chunks], [2])

    def test_a_final_short_chunk_is_retained(self):
        document, text = fixture(["가" * 801])
        self.assertEqual([c["character_length"] for c in chunks_of(C2, document, text)],
                         [800, 101])

    def test_an_unsupported_source_type_is_refused(self):
        document, text = fixture(["가" * 100])
        document["source_type"] = "HTML"
        with self.assertRaises(cx.ChunkError):
            chunks_of(C1, document, text)

    def test_invalid_boundaries_are_refused_by_the_frozen_c0_checks(self):
        document, text = fixture(["가" * 100, "나" * 100])
        document["page_boundaries"][1]["page"] = 1
        with self.assertRaises(cx.ChunkError):
            chunks_of(C1, document, text)

    def test_hwp_sections_are_sliced_like_pages(self):
        document, text = fixture(["가" * 975], kind="section")
        chunks = chunks_of(C1, document, text)
        self.assertEqual([c["character_length"] for c in chunks], [400, 400, 175])
        self.assertTrue(all(c["provenance"]["stream"] == "BodyText/Section0" for c in chunks))


class C0EquivalenceTests(unittest.TestCase):
    def test_the_c0_variant_reproduces_the_frozen_slicer_byte_for_byte(self):
        for parts, kind in ((["가" * 2409, "나" * 700, ""], "page"),
                            (["가" * 975], "section")):
            with self.subTest(kind=kind):
                document, text = fixture(parts, kind=kind)
                self.assertEqual(c0.canonical_bytes(chunks_of(C0, document, text)),
                                 c0.canonical_bytes(c0.chunk_document(document, text)))

    def test_a_c0_divergence_fails_closed(self):
        # The slicer's own arithmetic is broken while the declared C0 variant
        # stays intact, so only the equivalence comparison can catch it.
        document, text = fixture(["가" * 2000])
        with patch.object(cx, "offsets", lambda start, end, variant: [start]):
            with self.assertRaises(cx.ChunkError):
                chunks_of(C0, document, text)

    def test_a_tampered_c0_variant_never_reaches_the_comparison(self):
        document, text = fixture(["가" * 2000])
        with self.assertRaises(cx.ChunkError):
            chunks_of(cx.Variant("C0", 700, 0), document, text)


class IdentityTests(unittest.TestCase):
    def test_chunk_ids_are_deterministic(self):
        document, text = fixture(["가" * 2000])
        for variant in (C0, C1, C2):
            with self.subTest(variant=variant.control_id):
                self.assertEqual([c["chunk_id"] for c in chunks_of(variant, document, text)],
                                 [c["chunk_id"] for c in chunks_of(variant, document, text)])

    def test_the_c0_variant_keeps_the_frozen_chunk_ids(self):
        document, text = fixture(["가" * 2000])
        self.assertEqual([c["chunk_id"] for c in chunks_of(C0, document, text)],
                         [c["chunk_id"] for c in c0.chunk_document(document, text)])

    def test_variants_never_share_a_chunk_id(self):
        # A boundary shorter than 800 produces ordinal 0 under both C0 and C2,
        # so only the config hash keeps the two artifacts distinguishable.
        document, text = fixture(["가" * 100])
        ids = {v.control_id: chunks_of(v, document, text)[0]["chunk_id"]
               for v in cx.VARIANTS.values()}
        self.assertEqual(len(set(ids.values())), 3)
        self.assertTrue(ids["C0"].startswith("c0-"))
        self.assertTrue(ids["C1"].startswith("c1-"))
        self.assertTrue(ids["C2"].startswith("c2-"))

    def test_identical_text_in_two_documents_keeps_distinct_chunk_ids(self):
        # This is what preserves the academic-calendar exact document-score
        # ties instead of collapsing the shared chunks into one.
        first, text = fixture(["가" * 900], document_id="alpha")
        second, _ = fixture(["가" * 900], document_id="beta")
        for variant in (C0, C1, C2):
            with self.subTest(variant=variant.control_id):
                left = chunks_of(variant, first, text)
                right = chunks_of(variant, second, text)
                self.assertEqual([c["raw_text"] for c in left], [c["raw_text"] for c in right])
                self.assertFalse({c["chunk_id"] for c in left} & {c["chunk_id"] for c in right})

    def test_chunk_id_is_identity_derived_not_content_derived(self):
        left, text = fixture(["가" * 900])
        right, other = fixture(["나" * 900])
        for variant in (C0, C1, C2):
            with self.subTest(variant=variant.control_id):
                self.assertEqual([c["chunk_id"] for c in chunks_of(variant, left, text)],
                                 [c["chunk_id"] for c in chunks_of(variant, right, other)])


class TraceabilityTests(unittest.TestCase):
    def test_every_chunk_carries_document_and_boundary_provenance(self):
        document, text = fixture(["가" * 900, "나" * 900])
        for variant in (C0, C1, C2):
            for chunk in chunks_of(variant, document, text):
                with self.subTest(variant=variant.control_id, chunk=chunk["chunk_id"]):
                    self.assertEqual(chunk["document_id"], "example")
                    self.assertEqual(chunk["source_type"], "PDF")
                    self.assertEqual(chunk["boundary_type"], "page")
                    self.assertIn(chunk["boundary_identity"], (1, 2))
                    self.assertEqual(chunk["provenance"], {"page": chunk["boundary_identity"]})
                    self.assertEqual(chunk["char_end"] - chunk["char_start"],
                                     chunk["character_length"])
                    self.assertEqual(chunk["raw_text"],
                                     text[chunk["char_start"]:chunk["char_end"]])

    def test_ordinals_are_zero_based_within_each_boundary(self):
        document, text = fixture(["가" * 900, "나" * 1300])
        chunks = chunks_of(C1, document, text)
        by_boundary = {}
        for chunk in chunks:
            by_boundary.setdefault(chunk["boundary_identity"], []).append(chunk["chunk_ordinal"])
        self.assertEqual(by_boundary, {1: [0, 1, 2], 2: [0, 1, 2, 3]})

    def test_canonical_ordering_is_document_then_boundary_then_ordinal(self):
        first, text = fixture(["가" * 900], document_id="beta")
        second, _ = fixture(["가" * 900], document_id="alpha")
        chunks = cx.build_chunks(C1, [first, second], {"beta": text, "alpha": text})
        keys = [(c["document_id"], c["boundary_identity"], c["chunk_ordinal"]) for c in chunks]
        self.assertEqual(keys, sorted(keys))
        self.assertEqual(keys[0][0], "alpha")


class DeterminismTests(unittest.TestCase):
    def test_repeated_derivation_is_byte_identical(self):
        first, text = fixture(["가" * 2000, "나" * 300])
        second, other = fixture(["다" * 1500], document_id="zeta")
        documents = [first, second]
        texts = {"example": text, "zeta": other}
        for variant in (C0, C1, C2):
            with self.subTest(variant=variant.control_id):
                self.assertEqual(c0.canonical_bytes(cx.build_chunks(variant, documents, texts)),
                                 c0.canonical_bytes(cx.build_chunks(variant, documents, texts)))

    def test_duplicate_document_identity_is_refused(self):
        document, text = fixture(["가" * 100])
        with self.assertRaises(cx.ChunkError):
            cx.build_chunks(C1, [document, document], {"example": text})


class FrozenCountTests(unittest.TestCase):
    """Pure boundary arithmetic over the committed P0 report; no text needed."""

    def setUp(self):
        self.documents = parse_report()["documents"]

    def derived_counts(self, variant):
        total = {}
        for document in self.documents:
            kind = "page" if document["source_type"] == "PDF" else "section"
            total[document["document_id"]] = sum(
                len(cx.offsets(b["char_start"], b["char_end"], variant))
                for b in document[kind + "_boundaries"])
        return total

    def test_c0_arithmetic_reproduces_the_published_chunk_report(self):
        report = json.loads((c0.OUTPUT / "chunk-report.json").read_bytes())
        published = {d["document_id"]: d["chunk_count"] for d in report["documents"]}
        self.assertEqual(self.derived_counts(C0), published)
        self.assertEqual(report["summary"]["chunk_count"], cx.FROZEN_CHUNK_COUNTS["C0"])

    def test_every_variant_matches_its_frozen_total(self):
        for variant in cx.VARIANTS.values():
            with self.subTest(variant=variant.control_id):
                self.assertEqual(sum(self.derived_counts(variant).values()),
                                 cx.FROZEN_CHUNK_COUNTS[variant.control_id])

    def test_the_recorded_per_document_shape(self):
        self.assertEqual(self.derived_counts(C1), {
            "academic-calendar-2026-0223": 36, "academic-calendar-2026-0312": 37,
            "academic-calendar-2026-0409": 37, "academic-calendar-2026-0618": 37,
            "admission-guide-2027": 91, "afterschool-fee-2026-s1": 3,
            "curriculum-plan-2026": 61})
        self.assertEqual(self.derived_counts(C2), {
            "academic-calendar-2026-0223": 21, "academic-calendar-2026-0312": 21,
            "academic-calendar-2026-0409": 21, "academic-calendar-2026-0618": 21,
            "admission-guide-2027": 51, "afterschool-fee-2026-s1": 2,
            "curriculum-plan-2026": 34})


class TokenGuardTests(unittest.TestCase):
    """The C0 tokenizer preflight is C0-only; §OD-7 guard basis.

    The frozen preflight measured every C0 chunk against each candidate's
    `max_length` and recorded `overflow_count = 0` at a maximum chunk length of
    800 characters. Neither variant can produce a longer chunk — C1 halves the
    size and C2 leaves it unchanged — so no variant can overflow a cap that 800
    characters already cleared. The runner enforces this rather than trusting it.
    """

    def test_no_variant_can_exceed_the_preflighted_character_ceiling(self):
        report = json.loads((c0.OUTPUT / "chunk-report.json").read_bytes())
        ceiling = report["summary"]["max_chunk_char_length"]
        self.assertEqual(ceiling, 800)
        for variant in cx.VARIANTS.values():
            with self.subTest(variant=variant.control_id):
                self.assertLessEqual(variant.chunk_size, ceiling)

    def test_a_derived_chunk_never_exceeds_its_configured_size(self):
        document, text = fixture(["가" * 5000, "나" * 33])
        for variant in cx.VARIANTS.values():
            with self.subTest(variant=variant.control_id):
                lengths = [c["character_length"] for c in chunks_of(variant, document, text)]
                self.assertTrue(all(0 < n <= variant.chunk_size for n in lengths))


class RealInputTests(unittest.TestCase):
    @requires_p0_text
    def test_derive_produces_the_frozen_counts_over_the_real_corpus(self):
        report, texts = c0.load_inputs()
        for variant in cx.VARIANTS.values():
            with self.subTest(variant=variant.control_id):
                chunks, control = cx.derive(variant, report["documents"], texts)
                self.assertEqual(len(chunks), cx.FROZEN_CHUNK_COUNTS[variant.control_id])
                self.assertEqual(control["summary"]["document_count"], 7)
                self.assertEqual(control["summary"]["boundary_count"], 35)
                self.assertLessEqual(control["summary"]["max_chunk_char_length"],
                                     variant.chunk_size)

    @requires_p0_text
    def test_the_c0_variant_equals_the_published_c0_payload(self):
        report, texts = c0.load_inputs()
        chunks, control = cx.derive(C0, report["documents"], texts)
        published, _ = c0.generate()
        self.assertEqual(c0.canonical_bytes(chunks), published)
        self.assertEqual(control["payload"]["sha256"], c0.sha(published))

    @requires_p0_text
    def test_a_drifted_chunk_count_fails_closed(self):
        report, texts = c0.load_inputs()
        documents = [d for d in report["documents"]
                     if d["document_id"] != "afterschool-fee-2026-s1"]
        with self.assertRaises(cx.ChunkError):
            cx.derive(C1, documents, texts)


if __name__ == "__main__":
    unittest.main()
