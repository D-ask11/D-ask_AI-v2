"""Fake adapter only. Never load real weights or run a candidate benchmark.

Orchestration is exercised end to end with injected deterministic embeddings,
so every assertion here is about wiring, invariants and artifact identity, not
about any candidate's retrieval quality.
"""
import json
from pathlib import Path
import sys
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

try:
    # The Stage 2 runner drives S0, which is a numpy component; the whole
    # module is meaningless without the Stage 1 lock environment.
    import numpy as np

    from scripts import c0_chunker as c0
    from scripts import c0_tokenizer_preflight as preflight
    from scripts import stage2_metrics as metrics
    from scripts import stage2_runner as runner
    from scripts.stage1_candidates import CANDIDATES
    from scripts.stage1_embeddings import EmbeddingHealthError
except ImportError as exc:
    raise unittest.SkipTest(f"requires requirements-stage1.lock: {exc}") from exc

DIM = CANDIDATES["bge-m3"].dimension


def evidence(document_id, form="PROSE", quote=None):
    record = dict(document_id=document_id, page=1, evidence_form=form, semantic_note="fixture")
    if quote is not None:
        record["quote"] = quote
    return record


def item(identity, groups, query="q"):
    return dict(id=identity, query=query, question_type="ADMISSION",
                query_temporal_resolution=False,
                evidence_groups=[dict(items=group) for group in groups],
                reference_answer="a", required_facts=["f"], forbidden_claims=[])


ITEMS = [
    item("i1", [[evidence("d1", "PROSE", "alpha")]], query="q1"),
    item("i2", [[evidence("d2", "TABLE")]], query="q2"),
    item("i3", [[evidence("d1", "TABLE")], [evidence("d3", "LIST", "gamma")]], query="q3"),
]
UNANSWERABLE = item("i0", [])

CHUNKS = (
    dict(chunk_id="k1", document_id="d1", raw_text="alpha text"),
    dict(chunk_id="k2", document_id="d1", raw_text="filler text"),
    dict(chunk_id="k3", document_id="d2", raw_text="beta text"),
    dict(chunk_id="k4", document_id="d3", raw_text="gamma text"),
)
TEXTS = {"d1": "alpha text", "d2": "beta text", "d3": "gamma text"}


def report(statuses):
    return dict(documents=[dict(document_id=d, parse_status=s) for d, s in statuses.items()])


def hot(*indices):
    vector = np.zeros(DIM, dtype=np.float64)
    for index in indices:
        vector[index] = 1.0
    return vector


def inputs(*, document_ids=("d1", "d2", "d3"), chunks=CHUNKS, items=ITEMS):
    eligibility = tuple(dict(document_id=d, eligible=True, reason_code=None, detail=None)
                        for d in sorted(document_ids))
    return runner.Stage2Inputs(
        items=tuple(items), excluded=(dict(item_id="i0", reason_code=runner.UNANSWERABLE,
                                           blocking_document_ids=[], detail=None),),
        chunks=tuple(chunks), document_ids=tuple(sorted(document_ids)),
        document_eligibility=eligibility, texts=TEXTS,
        identities=dict(golden=dict(path="g", sha256="0" * 64),
                        corpus=dict(path="c", sha256="1" * 64),
                        shared_input_sha256="2" * 64,
                        p0_control=dict(control_id="P0", config_sha256="3" * 64),
                        c0_control=dict(control_id="C0", config_sha256="4" * 64)))


# i1 retrieves d1 first, i2 retrieves d2 first, i3 retrieves d3 first.
QUERY_VECTORS = {"q1": (0,), "q2": (1,), "q3": (2,)}
CHUNK_VECTORS = {"k1": (0,), "k2": (5,), "k3": (1,), "k4": (2,)}
# Every document scores identically, so d1/d2/d3 tie exactly at every cutoff.
TIED_QUERY_VECTORS = {"q1": (0,), "q2": (0,), "q3": (0,)}
TIED_CHUNK_VECTORS = {"k1": (0,), "k2": (0,), "k3": (0,), "k4": (0,)}


def adapter(candidate=None, queries=None, chunks=None, failure=None):
    candidate = candidate or CANDIDATES["bge-m3"]
    queries = queries or QUERY_VECTORS
    chunks = chunks or CHUNK_VECTORS

    def embed(table):
        def call(text):
            if failure is not None:
                raise failure
            return hot(*table[text])
        return call
    return SimpleNamespace(candidate=candidate,
                           embed_query=embed({i["query"]: queries[i["query"]] for i in ITEMS}),
                           embed_document=embed({c["raw_text"]: chunks[c["chunk_id"]]
                                                 for c in CHUNKS}))


def metadata(accelerator):
    return (dict(os="fixture", accelerator=accelerator),
            dict(source_revision="a" * 40, working_tree_dirty=False, observed_at="fixture"))


class Captured:
    def __init__(self):
        self.calls = []

    def __call__(self, path, artifact):
        self.calls.append((path, artifact))
        return c0.sha(c0.canonical_bytes(artifact))


def execute(candidate=None, *, k_values=metrics.K_VALUES, given=None, fake=None):
    captured = Captured()
    candidate = candidate or CANDIDATES["bge-m3"]
    artifact, digest = runner.run(
        candidate, "evaluation/results/fixture-stage2.json", k_values=k_values,
        loader=lambda c, **kwargs: fake or adapter(c),
        input_loader=lambda: given if given is not None else inputs(),
        metadata_factory=metadata, publish=captured)
    return artifact, digest, captured


class PartitionTests(unittest.TestCase):
    """§4.1/§4.3 derivation; the frozen counts are checked, never assumed."""

    def test_eligibility_covers_every_document_exactly_once(self):
        rows = runner._eligibility(report(dict(d2="SUCCESS", d1="SUCCESS")))
        self.assertEqual([r["document_id"] for r in rows], ["d1", "d2"])
        self.assertTrue(all(r["eligible"] and r["reason_code"] is None for r in rows))

    def test_failed_parse_makes_a_document_ineligible(self):
        rows = runner._eligibility(report(dict(d1="SUCCESS", d2="EXTRACTION_FAILED")))
        self.assertEqual([r["eligible"] for r in rows], [True, False])
        self.assertEqual(rows[1]["reason_code"], "PARSE_FAILED")

    def test_unanswerable_items_are_excluded_with_the_enum_reason(self):
        evaluable, excluded = runner._partition(ITEMS + [UNANSWERABLE], {"d1", "d2", "d3"})
        self.assertEqual([i["id"] for i in evaluable], ["i1", "i2", "i3"])
        self.assertEqual(excluded, [dict(item_id="i0", reason_code=runner.UNANSWERABLE,
                                         blocking_document_ids=[], detail=None)])

    def test_ineligible_evidence_excludes_the_item_and_names_the_blocker(self):
        evaluable, excluded = runner._partition(ITEMS, {"d1", "d3"})
        self.assertEqual([i["id"] for i in evaluable], ["i1", "i3"])
        self.assertEqual(excluded, [dict(item_id="i2",
                                         reason_code=runner.NO_ELIGIBLE_EVIDENCE_GROUP,
                                         blocking_document_ids=["d2"], detail=None)])

    def test_one_eligible_group_keeps_an_or_item_evaluable(self):
        evaluable, _ = runner._partition([ITEMS[2]], {"d3"})
        self.assertEqual([i["id"] for i in evaluable], ["i3"])

    def test_partition_is_a_total_cover(self):
        evaluable, excluded = runner._partition(ITEMS + [UNANSWERABLE], {"d1"})
        seen = [i["id"] for i in evaluable] + [e["item_id"] for e in excluded]
        self.assertEqual(sorted(seen), ["i0", "i1", "i2", "i3"])

    def test_baseline_guard_rejects_drift(self):
        with self.assertRaises(runner.Stage2Error):
            runner._check_baseline(ITEMS, [], CHUNKS, ("d1", "d2", "d3"))

    def test_baseline_guard_accepts_the_frozen_shape(self):
        frozen = runner.FROZEN_BASELINE
        excluded = [dict(item_id=i, reason_code=runner.UNANSWERABLE)
                    for i in frozen["unanswerable_item_ids"]]
        runner._check_baseline([{}] * frozen["evaluable_item_count"], excluded,
                               [{}] * frozen["chunk_count"],
                               range(frozen["document_count"]))


class EmbeddingTests(unittest.TestCase):
    def test_document_vectors_follow_canonical_chunk_order(self):
        queries, documents = runner.embed(adapter(), inputs())
        self.assertEqual(queries.shape, (3, DIM))
        self.assertEqual(documents.shape, (4, DIM))
        for row, chunk in enumerate(CHUNKS):
            with self.subTest(chunk=chunk["chunk_id"]):
                self.assertTrue(np.array_equal(documents[row], hot(*CHUNK_VECTORS[chunk["chunk_id"]])))

    def test_both_matrices_are_held_to_the_candidate_dimension(self):
        queries, documents = runner.embed(adapter(), inputs())
        self.assertEqual(queries.shape[1], CANDIDATES["bge-m3"].dimension)
        self.assertEqual(documents.shape[1], CANDIDATES["bge-m3"].dimension)
        for method in ("embed_query", "embed_document"):
            with self.subTest(method=method):
                fake = adapter()
                setattr(fake, method, lambda text: np.ones(DIM - 1))
                with self.assertRaises(runner.Stage2Error):
                    runner.embed(fake, inputs())

    def test_only_eligible_documents_are_indexed(self):
        self.assertEqual(runner.indexed_chunks(CHUNKS, {"d1", "d3"}),
                         (CHUNKS[0], CHUNKS[1], CHUNKS[3]))
        self.assertEqual(runner.indexed_chunks(CHUNKS, set()), ())
        # Canonical C0 order survives the filter.
        self.assertEqual([c["chunk_id"] for c in runner.indexed_chunks(CHUNKS, {"d1", "d2"})],
                         ["k1", "k2", "k3"])

    def test_health_failures_name_the_offending_input(self):
        fake = adapter(failure=EmbeddingHealthError("token overflow"))
        with self.assertRaises(runner.Stage2Error) as caught:
            runner.embed(fake, inputs())
        self.assertIn("query i1", str(caught.exception))

    def test_zero_norm_and_non_finite_are_surfaced(self):
        for bad in (np.zeros(DIM), np.full(DIM, np.nan), np.full(DIM, np.inf)):
            fake = adapter()
            fake.embed_query = lambda text, value=bad: value
            with self.subTest(vector=float(bad[0])):
                with self.assertRaises(runner.Stage2Error):
                    runner.embed(fake, inputs())

    def test_a_foreign_candidate_configuration_is_refused(self):
        forged = CANDIDATES["bge-m3"].__class__("bge-m3", "BAAI/bge-m3", "0" * 40, "", "cls", 8)
        with self.assertRaises(ValueError):
            runner.embed(adapter(candidate=forged), inputs())


class RunTests(unittest.TestCase):
    def test_full_ranking_reaches_the_metrics(self):
        artifact, _, _ = execute()
        computation = artifact["computation"]
        self.assertEqual(computation["retrieval"]["ranking_lengths"], [3])
        self.assertEqual(computation["retrieval"]["query_count"], 3)
        self.assertEqual(computation["retrieval"]["indexed_chunk_count"], 4)
        self.assertEqual(sorted(computation["rankings"]), ["i1", "i2", "i3"])
        self.assertEqual([r["document_id"] for r in computation["rankings"]["i1"]],
                         ["d1", "d2", "d3"])

    def test_k_values_are_all_scored(self):
        artifact, _, _ = execute()
        at_k = artifact["computation"]["metrics"]["at_k"]
        self.assertEqual(sorted(at_k), ["1", "3", "5"])
        # Hand-computed on the fixture: every query ranks its own evidence first.
        self.assertEqual(at_k["1"]["sufficiency"], 1.0)
        self.assertAlmostEqual(at_k["1"]["document_recall_macro"], 5 / 6)
        self.assertAlmostEqual(at_k["1"]["document_recall_micro"], 3 / 4)
        self.assertEqual(artifact["computation"]["metrics"]["mrr"], 1.0)

    def test_metrics_are_not_recomputed_by_the_runner(self):
        artifact, _, _ = execute()
        direct = metrics.evaluate(ITEMS, {i["id"]: [r["document_id"] for r in rows]
                                          for i, rows in zip(
                                              ITEMS, artifact["computation"]["rankings"].values())},
                                  parsed_texts=TEXTS)
        self.assertEqual(artifact["computation"]["metrics"], runner.serialize_metrics(direct))

    def test_quote_hit_segments_survive_serialization(self):
        artifact, _, _ = execute()
        quote = artifact["computation"]["metrics"]["at_k"]["3"]["quote_hit"]
        self.assertEqual(quote["denominator"], 2)          # i1 PROSE, i3 LIST
        self.assertEqual(quote["not_applicable_item_ids"], ["i2"])
        self.assertEqual(quote["by_evidence_form"]["TABLE"]["denominator"], 0)
        self.assertEqual(quote["by_evidence_form"]["TABLE"]["not_applicable"], 2)

    def test_zero_chunk_documents_are_reported_not_ranked(self):
        artifact, _, _ = execute(given=inputs(document_ids=("d1", "d2", "d3", "d4")))
        self.assertEqual(artifact["computation"]["retrieval"]["zero_chunk_document_ids"], ["d4"])
        self.assertEqual(artifact["computation"]["retrieval"]["ranking_lengths"], [3])
        self.assertNotIn("d4", [r["document_id"]
                                for r in artifact["computation"]["rankings"]["i1"]])

    def test_candidate_provenance_is_recorded(self):
        candidate = CANDIDATES["qwen3-embedding-0-6b"]
        artifact, _, _ = execute(candidate)
        recorded = artifact["computation"]["candidate"]
        self.assertEqual(recorded["config_sha256"], candidate.identity())
        self.assertEqual(recorded["model"], candidate.model)
        self.assertEqual(recorded["revision"], candidate.revision)
        self.assertEqual(recorded["config"]["query_prefix"], candidate.query_prefix)
        self.assertEqual(recorded["stage1_evidence"]["path"],
                         "evaluation/results/stage1-qwen3-0-6b-6ece882a.json")

    def test_controls_and_implementations_are_recorded(self):
        artifact, _, _ = execute()
        computation = artifact["computation"]
        self.assertEqual(computation["controls"]["search_store"]["implementation"],
                         "scripts.s0_search:search")
        self.assertIs(computation["controls"]["search_store"]["config"]["metadata_filtering"],
                      False)
        self.assertEqual(computation["metric_implementation"]["path"],
                         "scripts/stage2_metrics.py")
        self.assertEqual(computation["orchestration"]["path"], "scripts/stage2_runner.py")
        self.assertIs(computation["retrieval"]["metadata_filtering"], False)

    def test_candidate_must_be_a_frozen_stage_one_pass_candidate(self):
        forged = CANDIDATES["bge-m3"].__class__("forged", "x/y", "0" * 40, "", "cls", 8)
        with self.assertRaises(ValueError):
            execute(forged)

    def test_adapter_must_match_the_selected_candidate(self):
        other = adapter(CANDIDATES["qwen3-embedding-0-6b"])
        with self.assertRaises(runner.Stage2Error):
            execute(CANDIDATES["bge-m3"], fake=other)

    def test_k_values_must_be_strictly_increasing_positive_integers(self):
        for bad in ((3, 1), (0, 1), (1, 1), (1.0,)):
            with self.subTest(k_values=bad):
                with self.assertRaises((runner.Stage2Error, ValueError)):
                    execute(k_values=bad)


class AcceleratorProvenanceTests(unittest.TestCase):
    """Run Manifest Spec §9.3: the accelerator model, not the device kind.

    torch is faked, so the contract holds on any host: with or without a GPU,
    and in the evaluation-only CI environment where torch is not installed.
    """

    def test_cpu_records_no_accelerator(self):
        self.assertIsNone(runner.accelerator_name("cpu"))

    def test_cuda_records_the_device_model_name(self):
        # torch is injected, not patched in place: the contract must hold where
        # only requirements-evaluation.txt is installed and torch is absent.
        cuda = Mock()
        cuda.is_available.return_value = True
        cuda.get_device_name.return_value = "Fake GPU"
        with patch.dict(sys.modules, {"torch": SimpleNamespace(cuda=cuda)}):
            self.assertEqual(runner.accelerator_name("cuda"), "Fake GPU")
        cuda.get_device_name.assert_called_once()


class InvariantTests(unittest.TestCase):
    def test_embedding_is_the_only_variable_between_candidates(self):
        first, _, _ = execute(CANDIDATES["bge-m3"])
        second, _, _ = execute(CANDIDATES["qwen3-embedding-0-6b"])
        for value in (first, second):
            value["computation"].pop("candidate")
        self.assertEqual(c0.canonical_bytes(first["computation"]),
                         c0.canonical_bytes(second["computation"]))

    def test_repeated_runs_are_byte_identical(self):
        first, first_digest, _ = execute()
        second, second_digest, _ = execute()
        self.assertEqual(first_digest, second_digest)
        self.assertEqual(first["computation_sha256"], second["computation_sha256"])
        self.assertEqual(c0.canonical_bytes(first), c0.canonical_bytes(second))

    def test_computation_hash_covers_the_deterministic_part_only(self):
        artifact, _, _ = execute()
        expected = c0.sha(c0.canonical_bytes(artifact["computation"]))
        self.assertEqual(artifact["computation_sha256"], expected)
        artifact["environment"]["os"] = "another host"
        self.assertEqual(c0.sha(c0.canonical_bytes(artifact["computation"])), expected)

    def test_artifact_serializes_without_nan_and_round_trips(self):
        artifact, digest, captured = execute()
        payload = c0.canonical_bytes(artifact)
        self.assertEqual(c0.sha(payload), digest)
        self.assertEqual(json.loads(payload), json.loads(json.dumps(artifact)))
        self.assertEqual(captured.calls[0][0], "evaluation/results/fixture-stage2.json")

    def test_no_raw_text_or_vector_is_copied_into_the_artifact(self):
        artifact, _, _ = execute()
        payload = c0.canonical_bytes(artifact).decode("utf-8")
        for chunk in CHUNKS:
            with self.subTest(chunk=chunk["chunk_id"]):
                self.assertNotIn(chunk["raw_text"], payload)


class TieDiagnosticTests(unittest.TestCase):
    """§3.1.1 observation, produced by the runner and not by the metric module."""

    def ties(self, k_values):
        artifact, _, _ = execute(k_values=k_values, fake=adapter(
            queries=TIED_QUERY_VECTORS, chunks=TIED_CHUNK_VECTORS))
        return {(row["item_id"], row["k"]): row
                for row in artifact["computation"]["k_boundary_ties"]}

    def test_tie_crossing_the_k_boundary_is_detected(self):
        row = self.ties((1, 2))[("i1", 1)]
        self.assertEqual(row["tied_document_ids"], ["d1", "d2", "d3"])
        self.assertEqual(row["tied_document_count"], 3)
        self.assertTrue(row["crosses_k_boundary"])
        self.assertTrue(row["boundary_applicable"])

    def test_tie_not_crossing_the_boundary_is_reported_as_such(self):
        rows = self.ties((1, 2, 3))
        self.assertFalse(rows[("i1", 3)]["boundary_applicable"])
        self.assertFalse(rows[("i1", 3)]["crosses_k_boundary"])

    def test_absence_of_a_tie_is_recorded(self):
        artifact, _, _ = execute(k_values=(1, 2))
        rows = {(r["item_id"], r["k"]): r for r in artifact["computation"]["k_boundary_ties"]}
        self.assertEqual(rows[("i1", 1)]["tied_document_count"], 1)
        self.assertFalse(rows[("i1", 1)]["crosses_k_boundary"])
        # d2 and d3 both score 0 and straddle the K=2 cutoff.
        self.assertTrue(rows[("i1", 2)]["crosses_k_boundary"])
        self.assertEqual(rows[("i1", 2)]["tied_document_ids"], ["d2", "d3"])

    def test_every_query_and_k_is_covered_once(self):
        artifact, _, _ = execute(k_values=(1, 3))
        rows = [(r["item_id"], r["k"]) for r in artifact["computation"]["k_boundary_ties"]]
        self.assertEqual(len(rows), len(set(rows)))
        self.assertEqual(sorted(rows), [(i, k) for i in ("i1", "i2", "i3") for k in (1, 3)])

    def test_boundary_scores_use_s0_exact_equality(self):
        artifact, _, _ = execute(k_values=(1, 2))
        rows = {(r["item_id"], r["k"]): r for r in artifact["computation"]["k_boundary_ties"]}
        ranking = artifact["computation"]["rankings"]["i1"]
        self.assertEqual(rows[("i1", 2)]["boundary_score"], ranking[1]["score"])


class DestinationTests(unittest.TestCase):
    def setUp(self):
        self.directory = tempfile.TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        self.root = Path(self.directory.name)
        (self.root / "evaluation/results").mkdir(parents=True)
        patcher = patch.object(runner, "ROOT", self.root)
        patcher.start()
        self.addCleanup(patcher.stop)

    def test_result_must_live_inside_evaluation_results(self):
        for bad in ("evaluation/x.json", "/tmp/x.json", "evaluation/results/../x.json",
                    "evaluation/results"):
            with self.subTest(path=bad):
                with self.assertRaises(runner.Stage2Error):
                    runner.result_destination(bad)

    def test_publication_is_atomic_and_never_overwrites(self):
        artifact = dict(kind="STAGE_2_MINIMAL_RUN", value=1)
        digest = runner.write_result("evaluation/results/x.json", artifact)
        published = self.root / "evaluation/results/x.json"
        self.assertEqual(published.read_bytes(), c0.canonical_bytes(artifact))
        self.assertEqual(digest, c0.sha(published.read_bytes()))
        with self.assertRaises(FileExistsError):
            runner.write_result("evaluation/results/x.json", artifact)
        self.assertEqual(list(p.name for p in published.parent.iterdir()), ["x.json"])

    def test_non_finite_values_are_refused(self):
        with self.assertRaises(ValueError):
            runner.write_result("evaluation/results/nan.json", dict(value=float("nan")))


@unittest.skipUnless((c0.OUTPUT / "chunks/common.json").is_file(),
                     "requires the frozen C0 payload on disk")
class FrozenInputTests(unittest.TestCase):
    """Real frozen artifacts, verified without any embedding call."""

    @classmethod
    def setUpClass(cls):
        cls.inputs = runner.load_inputs()

    def test_frozen_baseline_shape(self):
        self.assertEqual(len(self.inputs.items), 12)
        self.assertEqual(len(self.inputs.chunks), 159)
        self.assertEqual(len(self.inputs.document_ids), 7)
        self.assertEqual([e["item_id"] for e in self.inputs.excluded],
                         ["gd-010", "gd-011", "gd-014"])
        self.assertTrue(all(e["reason_code"] == runner.UNANSWERABLE
                            for e in self.inputs.excluded))

    def test_shared_input_identity_matches_the_tokenizer_preflight(self):
        published = json.loads((runner.ROOT / preflight.REPORT).read_bytes())
        self.assertEqual(self.inputs.identities["shared_input_sha256"],
                         published["shared_input"]["checked_input_sha256"])

    def test_every_corpus_document_appears_once_in_eligibility(self):
        rows = self.inputs.document_eligibility
        self.assertEqual(len(rows), 7)
        self.assertEqual(len({r["document_id"] for r in rows}), 7)
        self.assertTrue(all(r["eligible"] for r in rows))

    def test_every_candidate_has_frozen_stage_one_pass_evidence(self):
        for candidate in CANDIDATES.values():
            with self.subTest(candidate=candidate.candidate_id):
                self.assertEqual(len(runner.stage1_evidence(candidate)["sha256"]), 64)

    def test_check_inputs_stops_before_embedding(self):
        _, summary = runner.check_inputs()
        self.assertEqual(summary["evaluable_queries"], 12)
        self.assertEqual(summary["indexed_chunks"], 159)
        self.assertEqual(summary["documents"], 7)
        self.assertEqual(summary["k_values"], [1, 3, 5])
        self.assertIsNone(summary["snapshots"])

    def test_frozen_golden_and_corpus_identities_are_enforced(self):
        for attribute, expected in (("GOLDEN_SHA256", "Golden"), ("CORPUS_SHA256", "corpus")):
            with self.subTest(identity=attribute):
                with patch.object(runner.sample, attribute, "f" * 64):
                    with self.assertRaises(runner.Stage2Error) as caught:
                        runner.load_inputs()
                self.assertIn(expected, str(caught.exception))

    def test_shared_input_drift_from_the_preflight_is_refused(self):
        original = preflight.raw_identity
        with patch.object(preflight, "raw_identity", lambda chunks: original(chunks)[1:]):
            with self.assertRaises(runner.Stage2Error) as caught:
                runner.load_inputs()
        self.assertIn("shared-input", str(caught.exception))

    def test_load_inputs_enforces_the_frozen_baseline(self):
        drifted = dict(runner.FROZEN_BASELINE, evaluable_item_count=11)
        with patch.object(runner, "FROZEN_BASELINE", drifted):
            with self.assertRaises(runner.Stage2Error) as caught:
                runner.load_inputs()
        self.assertIn("evaluable_item_count", str(caught.exception))

    def test_stage_one_evidence_must_match_the_selected_candidate(self):
        swapped = dict(preflight.STAGE1, **{"bge-m3": preflight.STAGE1["qwen3-embedding-0-6b"]})
        with patch.object(preflight, "STAGE1", swapped):
            with self.assertRaises(runner.Stage2Error):
                runner.stage1_evidence(CANDIDATES["bge-m3"])

    def test_snapshot_probe_reports_availability_without_loading(self):
        rows = runner.snapshot_status("/nonexistent-cache")
        self.assertEqual(len(rows), 3)
        self.assertTrue(all(r["available"] is False for r in rows))


if __name__ == "__main__":
    unittest.main()
