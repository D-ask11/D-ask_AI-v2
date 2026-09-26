"""Fake adapter only. Never load real weights or run a candidate benchmark.

Orchestration is exercised end to end with injected deterministic embeddings,
so every assertion here is about wiring, comparable-run invariants and artifact
identity, not about any candidate's retrieval quality.
"""
import json
from pathlib import Path
import sys
import tempfile
from types import MappingProxyType, SimpleNamespace
import unittest
from unittest.mock import patch

try:
    import numpy as np

    from scripts import c0_chunker as c0
    from scripts import stage2_metrics as metrics
    from scripts import stage2_runner as stage2
    from scripts import stage3_chunker as cx
    from scripts import stage3_runner as runner
    from scripts.stage1_candidates import CANDIDATES
except ImportError as exc:
    raise unittest.SkipTest(f"requires requirements-stage1.lock: {exc}") from exc

DIM = CANDIDATES["bge-m3"].dimension
C0, C1, C2 = (cx.VARIANTS[name] for name in ("C0", "C1", "C2"))

# K_max is the full document domain, so the fixture carries seven documents.
DOCUMENT_IDS = ("d1", "d2", "d3", "d4", "d5", "d6", "d7")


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

CHUNKS = tuple(dict(chunk_id=f"k{i}", document_id=d, raw_text=f"{d} text",
                    character_length=len(f"{d} text"))
               for i, d in enumerate(DOCUMENT_IDS, 1))
TEXTS = {d: f"{d} text" for d in DOCUMENT_IDS}
TEXTS["d1"] = "alpha text"
TEXTS["d3"] = "gamma text"

QUERY_VECTORS = {"q1": (0,), "q2": (1,), "q3": (2,)}
CHUNK_VECTORS = {f"k{i}": (i - 1,) for i in range(1, 8)}


def hot(indices, dimension=DIM):
    vector = np.zeros(dimension, dtype=np.float64)
    for index in indices:
        vector[index] = 1.0
    return vector


def chunking(variant, chunk_count):
    return dict(
        control_id=variant.control_id, implementation=runner.CHUNKER_IMPLEMENTATION,
        version="1", config=variant.config(), config_sha256=variant.config_sha256(),
        payload=dict(sha256="5" * 64, size_bytes=1234),
        documents=[dict(document_id=d, source_type="PDF", boundary_count=1, chunk_count=1,
                        max_chunk_char_length=variant.chunk_size) for d in DOCUMENT_IDS],
        summary=dict(document_count=7, boundary_count=7, chunk_count=chunk_count,
                     max_chunk_char_length=variant.chunk_size),
        token_guard=dict(preflighted_c0_max_chunk_char_length=800,
                         variant_max_chunk_char_length=variant.chunk_size,
                         preflight_verdict="PASS", basis="fixture"))


def inputs(variant=C0, *, document_ids=DOCUMENT_IDS, chunks=CHUNKS, items=ITEMS,
           p0_sha=None, k_max_documents=None):
    ids = tuple(sorted(k_max_documents if k_max_documents is not None else document_ids))
    eligibility = tuple(dict(document_id=d, eligible=True, reason_code=None, detail=None)
                        for d in ids)
    # The real loader hands the runner read-only mappings; a fixture of plain
    # dicts would hide a MappingProxyType leaking into the serialized artifact.
    return runner.Stage3Inputs(
        items=tuple(items), excluded=(dict(item_id="i0", reason_code=stage2.UNANSWERABLE,
                                           blocking_document_ids=[], detail=None),),
        chunks=tuple(chunks), document_ids=ids, document_eligibility=eligibility,
        texts=MappingProxyType(TEXTS),
        chunking=MappingProxyType(chunking(variant, len(chunks))),
        identities=MappingProxyType(dict(golden=dict(path="g", sha256="0" * 64),
                        corpus=dict(path="c", sha256="1" * 64),
                        shared_input_sha256="2" * 64,
                        p0_control=dict(control_id="P0",
                                        config_sha256=p0_sha or c0.P0_CONFIG_SHA),
                        c0_control=dict(control_id="C0", config_sha256="4" * 64))))


def adapter(candidate=None):
    candidate = candidate or CANDIDATES["bge-m3"]

    def embed(table):
        # Each candidate keeps its own frozen dimension; the one-hot index
        # carries the retrieval order, so the vectors stay comparable.
        return lambda text: hot(table[text], candidate.dimension)
    return SimpleNamespace(
        candidate=candidate,
        embed_query=embed({i["query"]: QUERY_VECTORS[i["query"]] for i in ITEMS}),
        embed_document=embed({c["raw_text"]: CHUNK_VECTORS[c["chunk_id"]] for c in CHUNKS}))


def metadata(accelerator):
    return (dict(os="fixture", accelerator=accelerator),
            dict(source_revision="a" * 40, working_tree_dirty=False, observed_at="fixture"))


class Captured:
    def __init__(self):
        self.calls = []

    def __call__(self, path, artifact):
        self.calls.append((path, artifact))
        return c0.sha(c0.canonical_bytes(artifact))


def execute(candidate=None, variant=C0, *, k_values=metrics.K_VALUES, given=None):
    captured = Captured()
    candidate = candidate or CANDIDATES["bge-m3"]
    artifact, digest = runner.run(
        candidate, variant, "evaluation/results/fixture-stage3.json", k_values=k_values,
        loader=lambda c, **kwargs: adapter(c),
        input_loader=lambda v: given if given is not None else inputs(v),
        metadata_factory=metadata, publish=captured)
    return artifact, digest, captured


class ComparableRunTests(unittest.TestCase):
    """Plan §5.3 / Run Manifest §6: every frozen axis is checked, not assumed."""

    def test_the_frozen_shape_is_accepted(self):
        record = runner.comparable_run(inputs(), metrics.K_VALUES, runner.K_MAX)
        self.assertEqual(record["candidate_variables"], ["embedding", "chunking"])
        self.assertEqual(record["frozen_axes"]["k_values"], [1, 3, 5])
        self.assertEqual(record["frozen_axes"]["k_max"], 7)

    def test_a_changed_p0_configuration_is_refused(self):
        with self.assertRaises(runner.Stage3Error):
            runner.comparable_run(inputs(p0_sha="9" * 64), metrics.K_VALUES, runner.K_MAX)

    def test_a_changed_s0_configuration_is_refused(self):
        with patch.object(runner, "S0_CONFIG_SHA256", "9" * 64):
            with self.assertRaises(runner.Stage3Error):
                runner.comparable_run(inputs(), metrics.K_VALUES, runner.K_MAX)

    def test_the_pinned_s0_hash_matches_the_live_s0_configuration(self):
        from scripts.s0_search import CONFIG as live

        self.assertEqual(c0.sha(c0.canonical_bytes(dict(live))), runner.S0_CONFIG_SHA256)

    def test_a_different_k_set_is_refused(self):
        for bad in ((1, 3), (1, 3, 5, 7), (1, 2, 5)):
            with self.subTest(k_values=bad):
                with self.assertRaises(runner.Stage3Error):
                    runner.comparable_run(inputs(), bad, runner.K_MAX)

    def test_k_max_must_stay_at_the_stage_two_value(self):
        for bad in (5, 6, 8):
            with self.subTest(k_max=bad):
                with self.assertRaises(runner.Stage3Error):
                    runner.comparable_run(inputs(), metrics.K_VALUES, bad)

    def test_k_max_must_equal_the_document_domain(self):
        given = inputs(k_max_documents=("d1", "d2", "d3"))
        with self.assertRaises(runner.Stage3Error):
            runner.comparable_run(given, metrics.K_VALUES, runner.K_MAX)

    def test_the_parser_control_must_be_p0(self):
        given = inputs()
        given.identities["p0_control"]["control_id"] = "P1"
        with self.assertRaises(runner.Stage3Error):
            runner.comparable_run(given, metrics.K_VALUES, runner.K_MAX)


class BaselineGuardTests(unittest.TestCase):
    """The run-scoped partition and the per-variant chunk count are derived."""

    def setUp(self):
        self.excluded = [dict(item_id=i, reason_code=stage2.UNANSWERABLE,
                              blocking_document_ids=[], detail=None)
                         for i in ("gd-010", "gd-011", "gd-014")]
        self.evaluable = [dict(id=f"gd-{n:03d}") for n in range(1, 13)]

    def check(self, variant, chunk_count, *, evaluable=None, excluded=None):
        runner._check_baseline(variant, evaluable or self.evaluable, excluded or self.excluded,
                               range(chunk_count), DOCUMENT_IDS)

    def test_each_variant_accepts_only_its_own_frozen_chunk_count(self):
        for name, expected in cx.FROZEN_CHUNK_COUNTS.items():
            with self.subTest(variant=name):
                self.check(cx.VARIANTS[name], expected)
                with self.assertRaises(runner.Stage3Error):
                    self.check(cx.VARIANTS[name], expected + 1)

    def test_the_variants_do_not_share_a_chunk_count(self):
        self.assertEqual(len(set(cx.FROZEN_CHUNK_COUNTS.values())), 3)
        with self.assertRaises(runner.Stage3Error):
            self.check(C1, cx.FROZEN_CHUNK_COUNTS["C0"])

    def test_a_drifted_evaluable_count_is_refused(self):
        with self.assertRaises(runner.Stage3Error):
            self.check(C0, 159, evaluable=self.evaluable[:-1])

    def test_a_drifted_unanswerable_set_is_refused(self):
        forged = list(self.excluded)
        forged[0] = dict(forged[0], item_id="gd-009")
        with self.assertRaises(runner.Stage3Error):
            self.check(C0, 159, excluded=forged)

    def test_an_unexpected_ineligible_group_exclusion_is_refused(self):
        forged = self.excluded + [dict(item_id="gd-001",
                                       reason_code=stage2.NO_ELIGIBLE_EVIDENCE_GROUP,
                                       blocking_document_ids=["d1"], detail=None)]
        with self.assertRaises(runner.Stage3Error):
            self.check(C0, 159, evaluable=self.evaluable[:-1], excluded=forged)


class TokenGuardTests(unittest.TestCase):
    """§OD-7: the frozen C0 preflight is reused as evidence, not re-run."""

    def report(self, verdict="PASS", overflow=0):
        return dict(verdict=verdict,
                    candidates=[dict(summary=dict(overflow_count=overflow))])

    def chunk_report(self, ceiling=800):
        return dict(summary=dict(max_chunk_char_length=ceiling))

    def test_every_variant_clears_the_preflighted_ceiling(self):
        for variant in cx.VARIANTS.values():
            with self.subTest(variant=variant.control_id):
                chunks = [dict(character_length=variant.chunk_size)]
                guard = runner.token_guard(variant, self.chunk_report(), chunks, self.report())
                self.assertEqual(guard["preflighted_c0_max_chunk_char_length"], 800)
                self.assertEqual(guard["variant_max_chunk_char_length"], variant.chunk_size)
                self.assertIn("C1 halves chunk_size", guard["basis"])

    def test_a_chunk_above_the_ceiling_is_refused(self):
        with self.assertRaises(runner.Stage3Error):
            runner.token_guard(C2, self.chunk_report(), [dict(character_length=801)],
                               self.report())

    def test_a_non_passing_preflight_is_refused(self):
        with self.assertRaises(runner.Stage3Error):
            runner.token_guard(C0, self.chunk_report(), [dict(character_length=800)],
                               self.report(verdict="BLOCKED"))

    def test_a_recorded_overflow_is_refused(self):
        with self.assertRaises(runner.Stage3Error):
            runner.token_guard(C0, self.chunk_report(), [dict(character_length=800)],
                               self.report(overflow=1))


class SelectionTests(unittest.TestCase):
    def test_a_foreign_candidate_configuration_is_refused(self):
        from dataclasses import replace

        with self.assertRaises(ValueError):
            execute(replace(CANDIDATES["bge-m3"], dimension=8))

    def test_a_tampered_variant_is_refused(self):
        with self.assertRaises(cx.ChunkError):
            execute(variant=cx.Variant("C1", 512, 0))

    def test_k_values_must_be_strictly_increasing_positive_integers(self):
        for bad in ((3, 1), (1, 1, 3), (0, 1), (1, True), ("1",)):
            with self.subTest(k_values=bad):
                with self.assertRaises((runner.Stage3Error, TypeError)):
                    execute(k_values=bad)

    def test_an_unsupported_device_is_refused(self):
        with self.assertRaises(runner.Stage3Error):
            runner.run(CANDIDATES["bge-m3"], C0, "evaluation/results/x.json", device="tpu",
                       loader=lambda c, **kw: adapter(c), input_loader=inputs,
                       metadata_factory=metadata, publish=Captured())

    def test_adapter_must_match_the_selected_candidate(self):
        with self.assertRaises(runner.Stage3Error):
            runner.run(CANDIDATES["bge-m3"], C0, "evaluation/results/x.json",
                       loader=lambda c, **kw: adapter(CANDIDATES["qwen3-embedding-0-6b"]),
                       input_loader=inputs, metadata_factory=metadata, publish=Captured())

    def test_candidate_must_be_a_frozen_stage_one_pass_candidate(self):
        with patch.object(stage2, "stage1_evidence", side_effect=stage2.Stage2Error("no")):
            with self.assertRaises(stage2.Stage2Error):
                execute()


class ArtifactTests(unittest.TestCase):
    def test_the_artifact_declares_stage_three(self):
        artifact, _, _ = execute()
        self.assertEqual(artifact["kind"], "STAGE_3_MINIMAL_RUN")
        self.assertEqual(artifact["stage"], "STAGE_3")

    def test_the_chunking_variant_is_recorded(self):
        for variant in cx.VARIANTS.values():
            with self.subTest(variant=variant.control_id):
                artifact, _, _ = execute(variant=variant, given=inputs(variant))
                recorded = artifact["computation"]["chunking_variant"]
                self.assertEqual(recorded, dict(
                    control_id=variant.control_id, chunk_size=variant.chunk_size,
                    overlap=variant.overlap, stride=variant.stride,
                    config_sha256=variant.config_sha256()))
                control = artifact["computation"]["controls"]["chunking"]
                self.assertEqual(control["control_id"], variant.control_id)
                self.assertEqual(control["config"]["chunk_size"], variant.chunk_size)
                self.assertEqual(control["config"]["overlap"], variant.overlap)

    def test_k_max_is_recorded_explicitly(self):
        artifact, _, _ = execute()
        self.assertEqual(artifact["computation"]["retrieval"]["k_max"], 7)
        self.assertEqual(artifact["computation"]["comparable_run"]["frozen_axes"]["k_max"], 7)

    def test_contract_notes_disclose_every_known_gap(self):
        artifact, _, _ = execute()
        notes = artifact["contract_notes"]
        self.assertEqual(set(notes), {"k_max", "benchmark_series_id", "result_artifact_schema",
                                      "run_manifest_yaml", "tokenizer_guard", "chunk_payload"})
        self.assertIn("no series id has been assigned", notes["benchmark_series_id"])
        self.assertIn("Open Question", notes["result_artifact_schema"])
        self.assertIn("No manifest and no manifest validator exist",
                      notes["run_manifest_yaml"])
        self.assertIn("never committed", notes["chunk_payload"])

    def test_controls_and_implementations_are_recorded(self):
        artifact, _, _ = execute()
        computation = artifact["computation"]
        self.assertEqual(computation["controls"]["search_store"]["control_id"], "S0")
        self.assertEqual(computation["controls"]["search_store"]["implementation"],
                         "scripts.s0_search:search")
        self.assertEqual(computation["metric_implementation"]["implementation"],
                         "scripts.stage2_metrics:evaluate")
        self.assertEqual(computation["chunker_implementation"]["implementation"],
                         "scripts.stage3_chunker:build_chunks")
        self.assertEqual(computation["orchestration"]["implementation"],
                         "scripts.stage3_runner:run")
        for key in ("metric_implementation", "chunker_implementation", "orchestration"):
            self.assertEqual(len(computation[key]["sha256"]), 64)

    def test_candidate_provenance_is_recorded(self):
        candidate = CANDIDATES["kanana-nano-2-1b-embedding"]
        artifact, _, _ = execute(candidate, given=inputs())
        recorded = artifact["computation"]["candidate"]
        self.assertEqual(recorded["model"], candidate.model)
        self.assertEqual(recorded["revision"], candidate.revision)
        self.assertEqual(recorded["config_sha256"], candidate.identity())

    def test_metrics_are_not_recomputed_by_the_runner(self):
        artifact, _, _ = execute()
        at_k = artifact["computation"]["metrics"]["at_k"]
        self.assertEqual(sorted(at_k), ["1", "3", "5"])
        self.assertEqual(at_k["1"]["sufficiency"], 1.0)
        self.assertEqual(artifact["computation"]["metrics"]["evaluable_item_count"], 3)

    def test_full_ranking_reaches_the_metrics(self):
        artifact, _, _ = execute()
        self.assertEqual(artifact["computation"]["retrieval"]["ranking_lengths"], [7])
        for ranking in artifact["computation"]["rankings"].values():
            self.assertEqual(len(ranking), 7)

    def test_no_raw_text_is_copied_into_the_artifact(self):
        artifact, _, _ = execute()
        payload = c0.canonical_bytes(artifact).decode("utf-8")
        for chunk in CHUNKS:
            with self.subTest(chunk=chunk["chunk_id"]):
                self.assertNotIn(chunk["raw_text"], payload)

    def test_artifact_serializes_without_nan_and_round_trips(self):
        artifact, digest, captured = execute()
        payload = c0.canonical_bytes(artifact)
        self.assertEqual(c0.sha(payload), digest)
        self.assertEqual(json.loads(payload), json.loads(json.dumps(artifact)))
        self.assertEqual(captured.calls[0][0], "evaluation/results/fixture-stage3.json")


class InvariantTests(unittest.TestCase):
    def test_embedding_is_the_only_variable_between_candidates(self):
        first, _, _ = execute(CANDIDATES["bge-m3"])
        second, _, _ = execute(CANDIDATES["qwen3-embedding-0-6b"])
        for value in (first, second):
            value["computation"].pop("candidate")
        self.assertEqual(c0.canonical_bytes(first["computation"]),
                         c0.canonical_bytes(second["computation"]))

    def test_chunking_is_the_only_variable_between_variants(self):
        artifacts = {}
        for variant in cx.VARIANTS.values():
            artifact, _, _ = execute(variant=variant, given=inputs(variant))
            computation = artifact["computation"]
            for key in ("chunking_variant", "controls", "inputs"):
                computation.pop(key)
            artifacts[variant.control_id] = computation
        self.assertEqual(c0.canonical_bytes(artifacts["C0"]), c0.canonical_bytes(artifacts["C1"]))
        self.assertEqual(c0.canonical_bytes(artifacts["C0"]), c0.canonical_bytes(artifacts["C2"]))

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

    def test_tie_diagnostics_are_produced_for_every_query_and_k(self):
        artifact, _, _ = execute()
        rows = artifact["computation"]["k_boundary_ties"]
        self.assertEqual({(r["item_id"], r["k"]) for r in rows},
                         {(i["id"], k) for i in ITEMS for k in (1, 3, 5)})


class PublicationTests(unittest.TestCase):
    """Publication reuses the Stage 2 destination rules verbatim."""

    def setUp(self):
        self.directory = tempfile.TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        self.root = Path(self.directory.name)
        (self.root / "evaluation/results").mkdir(parents=True)
        patcher = patch.object(stage2, "ROOT", self.root)
        patcher.start()
        self.addCleanup(patcher.stop)

    def test_result_must_live_inside_evaluation_results(self):
        for bad in ("evaluation/x.json", "/tmp/x.json", "evaluation/results/../x.json",
                    "evaluation/results"):
            with self.subTest(path=bad):
                with self.assertRaises(stage2.Stage2Error):
                    stage2.result_destination(bad)

    def test_publication_never_overwrites_a_stage_three_artifact(self):
        artifact = dict(kind="STAGE_3_MINIMAL_RUN", value=1)
        digest = stage2.write_result("evaluation/results/s3.json", artifact)
        published = self.root / "evaluation/results/s3.json"
        self.assertEqual(published.read_bytes(), c0.canonical_bytes(artifact))
        self.assertEqual(digest, c0.sha(published.read_bytes()))
        with self.assertRaises(FileExistsError):
            stage2.write_result("evaluation/results/s3.json", artifact)
        self.assertEqual([p.name for p in published.parent.iterdir()], ["s3.json"])


class AcceleratorTests(unittest.TestCase):
    def test_cpu_records_no_accelerator(self):
        self.assertIsNone(stage2.accelerator_name("cpu"))

    def test_cuda_records_the_device_model_name(self):
        from unittest.mock import Mock

        cuda = Mock()
        cuda.is_available.return_value = True
        cuda.get_device_name.return_value = "Fake GPU"
        with patch.dict(sys.modules, {"torch": SimpleNamespace(cuda=cuda)}):
            self.assertEqual(stage2.accelerator_name("cuda"), "Fake GPU")


class ReuseTests(unittest.TestCase):
    """Stage 3 must not own a second copy of Stage 2 semantics."""

    def test_metric_module_is_reused_unchanged(self):
        self.assertIs(runner.metrics, metrics)
        self.assertEqual(runner.METRICS_IMPLEMENTATION, "scripts.stage2_metrics:evaluate")

    def test_eligibility_and_partition_come_from_stage_two(self):
        self.assertIn("stage2._eligibility", Path(runner.__file__).read_text())
        self.assertIn("stage2._partition", Path(runner.__file__).read_text())

    def test_stage_three_defines_no_metric_or_search_function(self):
        source = Path(runner.__file__).read_text()
        for forbidden in ("def sufficiency", "def reciprocal_rank", "def document_recall",
                          "def search(", "def quote_hit"):
            with self.subTest(name=forbidden):
                self.assertNotIn(forbidden, source)


@unittest.skipUnless((c0.OUTPUT / "chunks/common.json").is_file(),
                     "requires the frozen C0 payload on disk")
class FrozenInputTests(unittest.TestCase):
    """Real frozen artifacts, verified without any embedding call."""

    def test_every_variant_loads_the_frozen_partition(self):
        for variant in cx.VARIANTS.values():
            with self.subTest(variant=variant.control_id):
                loaded = runner.load_inputs(variant)
                self.assertEqual(len(loaded.items), 12)
                self.assertEqual(len(loaded.document_ids), 7)
                self.assertEqual(len(loaded.chunks),
                                 cx.FROZEN_CHUNK_COUNTS[variant.control_id])
                self.assertEqual({e["item_id"] for e in loaded.excluded},
                                 {"gd-010", "gd-011", "gd-014"})
                runner.comparable_run(loaded, metrics.K_VALUES, runner.K_MAX)

    def test_the_c0_variant_loads_the_published_c0_payload(self):
        loaded = runner.load_inputs(C0)
        published, _ = c0.generate()
        self.assertEqual(loaded.chunking["payload"]["sha256"], c0.sha(published))

    def test_a_chunker_that_cannot_reproduce_c0_fails_closed(self):
        original = cx.derive

        def broken(variant, documents, texts):
            chunks, control = original(variant, documents, texts)
            if variant.control_id == "C0":
                chunks = chunks[:-1]
            return chunks, control

        with patch.object(cx, "derive", broken):
            with self.assertRaises(runner.Stage3Error):
                runner.load_inputs(C1)

    def test_check_inputs_stops_before_embedding(self):
        _, summary = runner.check_inputs(C1)
        self.assertEqual(summary["indexed_chunks"], cx.FROZEN_CHUNK_COUNTS["C1"])
        self.assertEqual(summary["evaluable_queries"], 12)
        self.assertEqual(summary["variant"]["chunk_size"], 400)
        self.assertEqual(summary["token_guard"]["preflight_verdict"], "PASS")


if __name__ == "__main__":
    unittest.main()
