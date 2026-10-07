"""M5 Generation baseline runner — deterministic structural tests. No provider, no model, no cost.

Nothing here measures generation quality, and nothing may: the provider is a scripted stand-in
that exists only so the production composition (`build_stack`, `bootstrap_index`,
`AIPipeline.answer_question`) can be driven end to end and the artifact's *structure* checked. A
run through it is a DIAGNOSTIC run by construction (`is_production_adapter` is false), the
artifact says so, and a canonical publication is refused. The real run is
`scripts/generation_baseline_runner.py` and is never started from a test.

What is held here:
  - the opt-in: nothing is loaded, built or called without it, and a model must be named
  - the artifact: raw data kept, deterministic metrics reuse the existing sufficiency tools,
    semantic fields are PENDING and no semantic score exists, no failure category is inferred
  - provider failures are recorded as failures (never INSUFFICIENT_EVIDENCE) and do not stop the run
  - no credential value reaches the artifact; no file is overwritten; Golden is not altered
"""

from __future__ import annotations

import copy
import json
import subprocess
import sys
import zlib
from pathlib import Path

import pytest

from dask.composition_root.bootstrap import bootstrap_index
from dask.composition_root.config import Settings
from dask.composition_root.wiring import build_document_registry, build_stack
from dask.errors import FailedComponent, SystemFailure
from dask.knowledge.document import SourceDocument
from dask.knowledge.parsing import ParsedDocument, TextBoundary
from scripts import generation_baseline as core
from scripts import generation_baseline_runner as runner
from scripts import golden_tools, retrieval_latency
from scripts import phase2_runner as m44
from scripts import stage2_metrics as metrics

REPO = Path(__file__).resolve().parents[1]
SECRET = "sk-test-credential-value-0123456789"

TEXTS = {
    "doc-a": "alpha schedule calendar notice",
    "doc-b": "beta fee payment notice",
    "doc-c": "gamma guide admission notice",
    "doc-d": "delta dormitory rule notice",
    "doc-e": "epsilon meal plan notice",
    "doc-f": "zeta library hours notice",
    "doc-g": "eta bus route notice",
}


def gold(item_id, query, groups, *, partial=(), negatives=(), facts=("fact one",), claims=("claim one",)):
    item = {"id": item_id, "query": query, "question_type": "ACADEMIC_SCHEDULE", "query_temporal_resolution": False,
            "evidence_groups": [{"items": [{"document_id": d, "evidence_form": "TABLE"} for d in group]}
                                for group in groups],
            "reference_answer": f"reference for {item_id}", "required_facts": list(facts),
            "forbidden_claims": list(claims)}
    if partial:
        item["partial_evidence_items"] = [{"document_id": d, "evidence_form": "TABLE"} for d in partial]
    if negatives:
        item["hard_negatives"] = [{"document_id": d, "temporal_conflict": True} for d in negatives]
    return item


GOLDEN = [
    gold("q-1", "alpha schedule", [["doc-a"]], negatives=["doc-b"]),
    gold("q-2", "beta fee ABSTAIN", [["doc-b"]]),
    gold("q-3", "gamma guide", [["doc-g"], ["doc-c", "doc-a"]], partial=["doc-d"]),
    gold("q-4", "dormitory lights out LEAK", [], claims=()),
]


# ------------------------------------------------------------------ stand-ins for the ports


class FakeEmbedding:
    dimension = 16

    def embed_query(self, text):
        vector = [0.0] * self.dimension
        for token in text.split():
            vector[zlib.crc32(token.encode()) % self.dimension] += 1.0
        vector[0] += 0.001
        return vector

    def embed_documents(self, texts):
        return [self.embed_query(t) for t in texts]


class PlainTextParser:
    supported_source_types = frozenset({"PDF"})

    def parse(self, document):
        text = document.content.decode("utf-8")
        return ParsedDocument(document.document_id, document.source_type, text,
                              (TextBoundary("page", 1, 0, len(text)),))


class ScriptedLLM:
    """Not a model. It answers by a fixed script so the artifact's structure can be checked."""

    model = "scripted-stand-in"

    def __init__(self):
        self.prompts = []

    def generate(self, prompt):
        self.prompts.append(prompt)
        ids = [line.split("id=", 1)[1].split(" ", 1)[0].rstrip(">")
               for line in prompt.splitlines() if line.startswith("<<<EVIDENCE id=")]
        if "ABSTAIN" in prompt:  # an abstention with no evidence_ids: the production parser refuses it
            return json.dumps({"answer": "근거를 찾을 수 없습니다.", "evidence_ids": []}, ensure_ascii=False)
        if "LEAK" in prompt:  # a provider fault whose message leaks the credential
            raise SystemFailure(FailedComponent.LLM, f"generation provider call failed with key {SECRET}")
        return json.dumps({"answer": "scripted answer", "evidence_ids": ids[:1]}, ensure_ascii=False)


def documents():
    return [SourceDocument(document_id=d, source_type="PDF", title=d, source_name=f"{d}.pdf",
                           content=text.encode()) for d, text in TEXTS.items()]


class FakeBackend(runner.Backend):
    """The production stack over a synthetic corpus, with a scripted provider."""

    def __init__(self, *, production_adapter=False, items=None):
        self.production_adapter = production_adapter
        self.items = copy.deepcopy(GOLDEN if items is None else items)
        self.calls = []
        self.llm = ScriptedLLM()
        self.runtime = None

    def load_inputs(self):
        self.calls.append("load_inputs")
        ref = lambda name: {"path": f"fixture/{name}", "sha256": "0" * 64}  # noqa: E731
        identities = {name: ref(name) for name in runner.ARTIFACT_INPUTS}
        identities["golden"]["version"] = identities["corpus"]["version"] = "fixture"
        return {"identities": identities, "items": copy.deepcopy(self.items), "corpus_document_ids": sorted(TEXTS),
                "c0_chunks": []}

    def snapshot(self):
        self.calls.append("snapshot")
        return {"head": "a" * 40, "tracked": {"paths": [], "diff_sha256": "0" * 64},
                "staged": {"paths": [], "diff_sha256": "0" * 64}, "untracked": [], "allowed_outputs_present": []}

    def clock(self, device):
        return retrieval_latency.Clock("cpu")

    def controls(self, inputs):
        return {name: {"control_id": cid} for name, cid in (("parser", "P0"), ("chunking", "C0"),
                                                           ("search_store", "S0"))}

    def environment(self, device):
        return {"python": "fixture", "device": device}

    def build_runtime(self, *, device, cache_dir, hwp_python, model, max_calls, inputs, clock):
        self.calls.append("build_runtime")
        settings = Settings(app_name="t", environment="test", log_level="WARNING", generation_model=model)
        recorder = runner.RecordingLLM(self.llm, max_calls=max_calls)
        stack = build_stack(settings, embedding=FakeEmbedding(), llm=recorder)
        indexed = bootstrap_index(parser=PlainTextParser(), embedding=stack.embedding,
                                  search_index=stack.search_index, documents=documents(),
                                  registry=build_document_registry(stack.search_index))
        self.runtime = runner.Runtime(
            stack=stack, recorder=recorder, settings=settings, cold={},
            provider={"name": "openai", "adapter": "fixture:ScriptedLLM",
                      "is_production_adapter": self.production_adapter},
            indexed_document_ids=[d.document_id for d in indexed],
            chunk_check={"chunk_count": len(TEXTS), "document_count": len(TEXTS), "matches_frozen_c0_payload": True})
        return self.runtime


ENV = {runner.OPT_IN_ENV: "1", "OPENAI_API_KEY": SECRET}


def run_fake(backend=None, **overrides):
    backend = backend or FakeBackend()
    options = {"model": "scripted-stand-in", "device": "cpu", "canonical": False, "environ": ENV}
    options.update(overrides)
    return backend, runner.run(backend, **options)


def records(artifact):
    return {r["golden_id"]: r for r in artifact["items"]}


# ====================================================================== the opt-in


def test_nothing_is_loaded_built_or_called_without_the_opt_in(monkeypatch, tmp_path, capsys):
    monkeypatch.setattr(m44, "load_inputs", lambda: pytest.fail("inputs were loaded before the opt-in"))
    monkeypatch.setattr(runner, "RealBackend", lambda **kw: pytest.fail("a backend was built"), raising=False)
    from dask.composition_root import wiring

    monkeypatch.setattr(wiring, "build_openai_llm", lambda s: pytest.fail("a provider client was built"))
    backend = FakeBackend()
    code = runner.main(["--provider", "openai", "--model", "m", "--device", "cpu",
                        "--diagnostic-output", str(tmp_path / "out.json")],
                       backend=backend, environ={"OPENAI_API_KEY": SECRET})
    assert code == 2
    assert backend.calls == []
    err = capsys.readouterr().err
    assert runner.OPT_IN_ENV in err and "PAID" in err
    assert not (tmp_path / "out.json").exists()
    assert SECRET not in err


@pytest.mark.parametrize("value", ["", "0", "true", "yes", "2"])
def test_only_an_explicit_one_opts_in(value):
    with pytest.raises(runner.OptInRequired):
        runner.require_opt_in({runner.OPT_IN_ENV: value})
    runner.require_opt_in({runner.OPT_IN_ENV: "1"})


def test_the_real_backend_refuses_to_build_a_runtime_without_the_opt_in():
    backend = runner.RealBackend(environ={})
    with pytest.raises(runner.OptInRequired):
        backend.build_runtime(device="cpu", cache_dir=None, hwp_python=None, model="m", max_calls=1,
                              inputs={}, clock=None)


def test_the_real_backend_uses_the_application_interpreter_for_hwp_by_default():
    # Single-runtime parser (ADR-006): no interpreter is injected, so the production adapter's own
    # `hwp_python or sys.executable` default applies; `.venv-p0` is not consulted.
    settings = runner.RealBackend(environ={}).settings(device="cpu", cache_dir=None, hwp_python=None, model="m")
    assert settings.hwp_python_path is None
    assert not hasattr(runner, "DEFAULT_HWP_PYTHON")


def test_missing_pyhwp_in_the_application_environment_is_a_precondition_failure(monkeypatch):
    monkeypatch.setattr(runner.importlib.util, "find_spec", lambda name, *args: None)
    backend = runner.RealBackend(environ={runner.OPT_IN_ENV: "1"})
    with pytest.raises(runner.GenerationEvalError, match="hwp-parser"):
        backend.build_runtime(device="cpu", cache_dir=None, hwp_python=None, model="m", max_calls=1,
                              inputs={}, clock=None)


def test_an_explicit_missing_hwp_interpreter_is_refused(tmp_path):
    backend = runner.RealBackend(environ={runner.OPT_IN_ENV: "1"})
    with pytest.raises(runner.GenerationEvalError, match="HWP interpreter is missing"):
        backend.build_runtime(device="cpu", cache_dir=None, hwp_python=str(tmp_path / "nope"), model="m",
                              max_calls=1, inputs={}, clock=None)


def test_no_model_means_no_run_because_no_default_model_exists(tmp_path, capsys):
    backend = FakeBackend()
    code = runner.main(["--provider", "openai", "--device", "cpu", "--diagnostic-output", str(tmp_path / "o.json")],
                       backend=backend, environ=dict(ENV))
    assert code == 2 and backend.calls == []
    assert runner.MODEL_ENV in capsys.readouterr().err


def test_a_missing_credential_is_refused_by_name_only(tmp_path, capsys):
    backend = FakeBackend()
    code = runner.main(["--provider", "openai", "--model", "m", "--device", "cpu",
                        "--diagnostic-output", str(tmp_path / "o.json")],
                       backend=backend, environ={runner.OPT_IN_ENV: "1"})
    assert code == 2 and backend.calls == []
    assert "OPENAI_API_KEY" in capsys.readouterr().err


def test_dry_run_builds_no_runtime_and_needs_no_opt_in(capsys):
    backend = FakeBackend()
    assert runner.main(["--provider", "openai", "--model", "m", "--device", "cpu", "--dry-run"],
                       backend=backend, environ={}) == 0
    assert backend.calls == ["load_inputs"]
    out = capsys.readouterr().out
    assert "DRY RUN" in out and "no cost" in out and "4 of 4" in out


def test_dry_run_over_the_real_frozen_inputs(capsys):
    try:
        code = runner.main(["--provider", "openai", "--device", "cpu", "--dry-run"], environ={})
    except (m44.Phase2Error, FileNotFoundError) as exc:  # raw / derived inputs are local, git-ignored files
        pytest.skip(f"frozen local inputs are not present: {exc}")
    assert code == 0
    out = capsys.readouterr().out
    assert "15 of 15 items; 12 answerable, 3 unanswerable" in out and "DENSE" in out


def test_a_canonical_run_must_be_complete_and_use_the_production_adapter(tmp_path):
    with pytest.raises(runner.GenerationEvalError, match="every Golden item"):
        run_fake(canonical=True, item_ids=["q-1"])
    with pytest.raises(runner.GenerationEvalError, match="production provider adapter"):
        run_fake(canonical=True)
    code = runner.main(["--provider", "openai", "--model", "m", "--device", "cpu", "--canonical", "--item-id", "q-1"],
                       backend=FakeBackend(), environ=dict(ENV))
    assert code == 2


def test_the_provider_call_ceiling_is_one_per_selected_item():
    class Inner:
        def generate(self, prompt):
            return "x"

    llm = runner.RecordingLLM(Inner(), max_calls=1)
    llm.generate("a")
    with pytest.raises(runner.ProviderCallLimit):
        llm.generate("b")
    assert llm.calls == 1


# ======================================================================= the run artifact


def test_a_run_is_production_equivalent_dense_over_the_production_defaults():
    backend, artifact = run_fake()
    production = Settings()
    pipeline = artifact["pipeline"]
    assert pipeline["retrieval"]["mode"] == pipeline["retrieval"]["strategy"] == "DENSE" == production.retrieval_mode
    assert pipeline["retrieval"]["top_k"] == production.retrieval_top_k
    assert pipeline["retrieval"]["sparse_index"] is False and pipeline["retrieval"]["reranker"] is None
    assert pipeline["entrypoint"] == "dask.ai.pipeline:AIPipeline.answer_question"
    assert pipeline["evidence_sufficiency_policy"].endswith("RetrievalPresencePolicy")
    assert pipeline["settings"]["generation_max_output_tokens"] == production.generation_max_output_tokens
    assert pipeline["settings"]["generation_timeout_seconds"] == production.generation_timeout_seconds
    assert artifact["embedding"]["revision"] == "32c1bcca1456e32614f23095f8489f2b2a6153f3"
    assert artifact["embedding"]["model"] == "kakaocorp/kanana-nano-2.1b-embedding"
    assert all("secret" not in name for name in runner.SETTINGS_FIELDS)
    assert artifact["run"]["run_class"] == "DIAGNOSTIC" and artifact["provider"]["is_production_adapter"] is False


def test_each_item_keeps_the_raw_data_the_task_lists():
    backend, artifact = run_fake()
    first = records(artifact)["q-1"]
    for field in ("golden_id", "query", "golden", "retrieval", "evidence_decision", "response", "provider_io",
                  "latency_ns", "semantic_review", "deterministic", "status", "question_type"):
        assert field in first
    assert first["golden"]["reference_answer"] == "reference for q-1"
    assert first["golden"]["required_facts"] == ["fact one"] and first["golden"]["forbidden_claims"] == ["claim one"]
    evidence = first["retrieval"]["evidence"]
    assert len(evidence) == first["retrieval"]["returned_count"] == 5
    for row in evidence:
        assert {"document_id", "chunk_id", "evidence_id", "content", "source_location", "source"} <= row.keys()
        assert row["content"] in TEXTS.values() and row["source_location"]["type"] == "PageLocation"
    assert first["evidence_decision"]["status"] == "SUFFICIENT"
    assert first["response"]["response_type"] == "GROUNDED_ANSWER" and first["response"]["citations"]
    assert first["provider_io"]["prompt"] and first["provider_io"]["raw_completion"]
    assert set(first["latency_ns"]) == {"retrieval", "pipeline", "provider_call"}
    assert all(isinstance(v, int) and v > 0 for v in first["latency_ns"].values())
    assert artifact["provider"]["model"] == "scripted-stand-in" and artifact["provider"]["name"] == "openai"
    assert artifact["corpus"]["version"] == "fixture" and artifact["embedding"]["candidate_id"]
    assert artifact["run"]["started_at"] and artifact["run"]["finished_at"] and artifact["source"]["source_revision"]
    assert first["retrieval"]["observed_from"] == "PIPELINE_EXECUTION"
    assert first["retrieval"]["matches_separate_call"] is True


def test_the_prompt_the_provider_saw_is_the_prompt_the_artifact_recorded():
    backend, artifact = run_fake()
    seen = {r["provider_io"]["prompt"] for r in artifact["items"] if r["provider_io"]}
    assert seen == set(backend.llm.prompts)
    for record in artifact["items"]:
        if record["provider_io"]:
            import hashlib

            assert record["provider_io"]["prompt_sha256"] == hashlib.sha256(
                record["provider_io"]["prompt"].encode()).hexdigest()
    assert "evidence_groups" not in "".join(backend.llm.prompts)  # Golden never reaches the pipeline


def test_retrieval_sufficiency_reuses_the_existing_predicate():
    backend, artifact = run_fake()
    by_id = records(artifact)
    items = {i["id"]: i for i in GOLDEN}
    for golden_id in ("q-1", "q-2", "q-3"):
        sufficiency = by_id[golden_id]["deterministic"]["retrieval_sufficiency"]
        ranked = by_id[golden_id]["retrieval"]["ranked_document_ids"]
        assert sufficiency["applicable"] is True
        assert sufficiency["primary"] == metrics.sufficiency_at_k(items[golden_id], ranked, 5)
        for k, value in sufficiency["at_k"].items():
            assert value == golden_tools.sufficient(items[golden_id], ranked[: int(k)])
        assert set(sufficiency["at_k"]) == {"1", "3", "5"}
    q4 = by_id["q-4"]["deterministic"]["retrieval_sufficiency"]
    assert q4 == {"applicable": False, "reason": "UNANSWERABLE", "primary_k": 5, "primary": None, "at_k": None,
                  "groups": None}


def test_sufficiency_follows_or_between_groups_and_and_within_one():
    item = gold("g", "q", [["doc-g"], ["doc-c", "doc-a"]])
    both = core.retrieval_sufficiency(item, ["doc-c", "doc-a", "doc-b"], primary_k=3, exclusion_reason=None)
    assert both["primary"] is True and [g["satisfied"] for g in both["groups"]] == [False, True]
    half = core.retrieval_sufficiency(item, ["doc-c", "doc-b", "doc-d"], primary_k=3, exclusion_reason=None)
    assert half["primary"] is False and half["groups"][1]["missing_document_ids"] == ["doc-a"]
    other = core.retrieval_sufficiency(item, ["doc-g"], primary_k=3, exclusion_reason=None)
    assert other["primary"] is True and other["at_k"] == {"1": True, "3": True}
    excluded = core.retrieval_sufficiency(item, ["doc-g"], primary_k=3, exclusion_reason="NO_ELIGIBLE_EVIDENCE_GROUP")
    assert excluded["applicable"] is False and excluded["primary"] is None  # an exclusion, never a miss


def test_a_provider_failure_is_recorded_as_a_failure_and_the_run_continues():
    backend, artifact = run_fake()
    by_id = records(artifact)
    abstain = by_id["q-2"]
    assert abstain["status"] == "SYSTEM_FAILURE" and abstain["response"] is None
    assert abstain["failure"]["component"] == "LLM" and abstain["failure"]["error_type"] == "SystemFailure"
    # the raw completion that the production parser refused is kept for analysis
    assert json.loads(abstain["provider_io"]["raw_completion"])["evidence_ids"] == []
    assert abstain["retrieval"]["observed_from"] == "SEPARATE_RETRIEVAL_CALL"
    assert abstain["retrieval"]["matches_separate_call"] is None
    assert abstain["evidence_decision"]["observed_from"] == "RECOMPUTED_FROM_SEPARATE_RETRIEVAL"
    assert abstain["deterministic"]["abstention"]["relation"] is None
    assert "NO_RESPONSE_SYSTEM_FAILURE" in abstain["deterministic"]["signals"]
    assert abstain["semantic_review"]["answer_correctness"]["verdict"] == core.NOT_APPLICABLE
    assert [r["status"] for r in artifact["items"]] == ["COMPLETED", "SYSTEM_FAILURE", "COMPLETED", "SYSTEM_FAILURE"]
    totals = artifact["aggregate"]["response_types"]
    assert totals == {"grounded_response_count": 2, "insufficient_evidence_response_count": 0,
                      "no_response_system_failure_count": 2}


def test_no_credential_value_reaches_the_artifact_and_the_leaking_message_is_redacted():
    backend, artifact = run_fake()
    data = core.canonical_bytes(artifact)
    assert SECRET.encode() not in data
    leaked = records(artifact)["q-4"]
    assert leaked["status"] == "SYSTEM_FAILURE" and "[REDACTED]" in leaked["failure"]["message"]
    assert artifact["provider"]["credential"] == {"env_var": "OPENAI_API_KEY", "present": True}
    core.assert_no_secret(data, core.secret_values(ENV))
    with pytest.raises(core.IntegrityError, match="credential"):
        core.assert_no_secret(data + SECRET.encode(), core.secret_values(ENV))


def test_citation_grounding_is_structural_and_checked_against_this_executions_evidence():
    backend, artifact = run_fake()
    first = records(artifact)["q-1"]
    grounding = first["deterministic"]["citation_grounding"]
    retrieved = {r["evidence_id"] for r in first["retrieval"]["evidence"]}
    assert grounding["structurally_valid"] is True and set(grounding["cited_evidence_ids"]) <= retrieved
    assert grounding["cited"][0]["golden_role"] in {"SUFFICIENT", "PARTIAL", "HARD_NEGATIVE", "NONE"}
    assert artifact["aggregate"]["citation_structural_validity"] == {
        "valid": 2, "applicable": 2, "rate": 1.0, "scope": "structure only; support is a manual field"}


def _rows(*document_ids):
    return [{"rank": i, "evidence_id": f"ev-{i:03d}", "document_id": d, "chunk_id": f"c-{d}", "content": "x"}
            for i, d in enumerate(document_ids, 1)]


def response(kind, citations):
    return {"response_type": kind, "content": "text", "citations": citations}


def test_citation_grounding_rules():
    item = gold("g", "q", [["doc-a"]], negatives=["doc-b"], partial=["doc-c"])
    rows = _rows("doc-a", "doc-b", "doc-c")
    ok = core.citation_grounding(item, response("GROUNDED_ANSWER", ["ev-001"]), rows)
    assert ok["structurally_valid"] is True and ok["cited"][0]["golden_role"] == "SUFFICIENT"
    assert core.citation_grounding(item, response("GROUNDED_ANSWER", ["ev-002"]), rows)["cited"][0][
        "golden_role"] == "HARD_NEGATIVE"
    assert core.citation_grounding(item, response("GROUNDED_ANSWER", ["ev-003"]), rows)["cited"][0][
        "golden_role"] == "PARTIAL"
    foreign = core.citation_grounding(item, response("GROUNDED_ANSWER", ["ev-009"]), rows)
    assert foreign["structurally_valid"] is False and foreign["unknown_evidence_ids"] == ["ev-009"]
    assert core.citation_grounding(item, response("GROUNDED_ANSWER", []), rows)["structurally_valid"] is False
    assert core.citation_grounding(item, response("GROUNDED_ANSWER", ["ev-001", "ev-001"]),
                                   rows)["structurally_valid"] is False
    assert core.citation_grounding(item, response("INSUFFICIENT_EVIDENCE", []), rows)["structurally_valid"] is True
    assert core.citation_grounding(item, response("INSUFFICIENT_EVIDENCE", ["ev-001"]),
                                   rows)["structurally_valid"] is False
    none = core.citation_grounding(item, None, rows)
    assert none["applicable"] is False and none["structurally_valid"] is None


def test_abstention_relation_is_recorded_and_never_judged():
    answerable, unanswerable = gold("a", "q", [["doc-a"]]), gold("u", "q", [])
    decision = {"status": "SUFFICIENT", "reason": "EVIDENCE_PRESENT"}
    for item, kind, relation in ((answerable, "GROUNDED_ANSWER", "ANSWERABLE+GROUNDED_ANSWER"),
                                 (answerable, "INSUFFICIENT_EVIDENCE", "ANSWERABLE+INSUFFICIENT_EVIDENCE"),
                                 (unanswerable, "GROUNDED_ANSWER", "UNANSWERABLE+GROUNDED_ANSWER"),
                                 (unanswerable, "INSUFFICIENT_EVIDENCE", "UNANSWERABLE+INSUFFICIENT_EVIDENCE")):
        record = core.abstention_record(item, decision, response(kind, []))
        assert record["relation"] == relation and set(record) == {
            "golden_answerable", "evidence_decision_status", "evidence_decision_reason", "response_type", "relation"}
    # the unanswerable Golden item q-4 normally reaches the provider under the production policy
    backend, artifact = run_fake(backend=FakeBackend(items=[gold("u", "unanswerable thing", [])]))
    assert records(artifact)["u"]["deterministic"]["abstention"]["relation"] == "UNANSWERABLE+GROUNDED_ANSWER"
    assert "answerable_correct" not in json.dumps(artifact)


def test_no_semantic_score_and_no_failure_category_exist_in_a_run():
    backend, artifact = run_fake()
    state = artifact["aggregate"]["semantic_review"]
    completed = artifact["aggregate"]["completed_items"]
    assert state["judge"] == "NONE_MANUAL_REVIEW_ONLY"
    assert state["items"] == {"PENDING": completed, "PASS": 0, "FAIL": 0,
                              "NOT_APPLICABLE": artifact["aggregate"]["system_failure_items"]}
    for record in artifact["items"]:
        review = record["semantic_review"]
        assert review["failure_category"] is None and review["reviewer"] is None
        for entry in [*review["required_facts"], *review["forbidden_claims"]]:
            assert entry["verdict"] in (core.PENDING, core.NOT_APPLICABLE)
        assert set(record["deterministic"]["signals"]) <= set(core.SIGNALS)
    assert artifact["evaluation_contract"]["semantic_judge"]["status"] == "NONE"
    keys = set()

    def walk(value):
        if isinstance(value, dict):
            keys.update(value)
            for child in value.values():
                walk(child)
        elif isinstance(value, list):
            for child in value:
                walk(child)

    walk(artifact)  # key names only: hashes and Golden text may contain any substring
    for key in keys:
        for forbidden in ("accuracy", "faithfulness", "groundedness", "f1", "bleu", "rouge", "score_semantic"):
            assert forbidden not in key.lower(), key


def test_aggregate_carries_the_required_counts_and_latency():
    backend, artifact = run_fake()
    totals = artifact["aggregate"]
    assert totals["total_items"] == 4
    sufficiency = totals["retrieval_sufficiency"]
    assert sufficiency["denominator"] == 3 and sufficiency["not_applicable_items"] == ["q-4"]
    assert sufficiency["count"] == sum(1 for r in artifact["items"]
                                       if r["deterministic"]["retrieval_sufficiency"]["primary"])
    assert sufficiency["rate"] == sufficiency["count"] / 3
    assert set(sufficiency["at_k"]) == {"1", "3", "5"}
    assert totals["response_types"]["grounded_response_count"] == totals["completed_items"] == 2
    assert totals["abstention_relation"] == {"ANSWERABLE+GROUNDED_ANSWER": 2}
    for name in ("retrieval_ns", "pipeline_ns", "provider_call_ns"):
        assert totals["latency"][name]["count"] > 0 and totals["latency"][name]["p50_ms"] > 0
    assert totals["latency"]["provider_call_ns"]["count"] == 4  # a call was made for every item


def test_running_does_not_alter_the_golden_items_it_was_given():
    backend = FakeBackend()
    before = copy.deepcopy(backend.items)
    run_fake(backend)
    assert backend.items == before


# ============================================================= publication and integrity


def test_published_bytes_verify_and_are_never_overwritten(tmp_path):
    backend, artifact = run_fake()
    target = tmp_path / "diagnostic.json"
    sha = runner.publish(artifact, target, ENV)
    assert core.sha256_bytes(target.read_bytes()) == sha
    verified = core.verify_artifact(target.read_bytes())
    assert verified["run"]["run_id"].startswith("m5-generation-baseline-dense-kanana-c0-aaaaaaaa")
    with pytest.raises(FileExistsError):
        runner.publish(artifact, target, ENV)
    assert not [p for p in tmp_path.iterdir() if p.name.startswith(".m5-")]


def test_tampering_is_detected():
    backend, artifact = run_fake()
    data = core.canonical_bytes(artifact)
    core.verify_artifact(data)
    edited = json.loads(data)
    edited["aggregate"]["retrieval_sufficiency"]["count"] += 1
    with pytest.raises(core.IntegrityError, match="payload_sha256"):
        core.verify_artifact(core.canonical_bytes(edited))
    resealed = core.seal(edited)
    with pytest.raises(core.IntegrityError, match="aggregate"):
        core.verify_artifact(core.canonical_bytes(resealed))
    with pytest.raises(core.IntegrityError, match="canonical"):
        core.verify_artifact(data.replace(b"\n", b"\r\n", 1))
    categorised = json.loads(data)
    categorised["items"][0]["semantic_review"]["failure_category"] = {"category": "RETRIEVAL"}
    with pytest.raises(core.IntegrityError, match="failure category"):
        core.verify_artifact(core.canonical_bytes(core.seal(categorised)))
    canonical_claim = json.loads(data)
    canonical_claim["run"]["run_class"] = "CANONICAL"
    with pytest.raises(core.IntegrityError, match="non-production provider"):
        core.verify_artifact(core.canonical_bytes(core.seal(canonical_claim)))


def test_a_diagnostic_run_cannot_write_into_the_results_directory(tmp_path, monkeypatch):
    backend, artifact = run_fake()
    with pytest.raises(runner.GenerationEvalError, match="outside"):
        runner.destination(False, artifact, runner.RESULTS / "m5-generation-baseline-x.json")
    assert runner.destination(False, artifact, tmp_path / "x.json") == (tmp_path / "x.json").resolve()
    monkeypatch.setattr(runner, "RESULTS", tmp_path)
    assert runner.destination(True, artifact, None) == tmp_path / f"{artifact['run']['run_id']}.json"


def test_canonical_naming_follows_the_results_convention():
    backend, artifact = run_fake()
    run_id = artifact["run"]["run_id"]
    assert run_id == "m5-generation-baseline-dense-kanana-c0-aaaaaaaa"
    assert runner.RESULTS == REPO / "evaluation/results"
    assert runner.is_own_output(f"evaluation/results/{run_id}.json")
    assert runner.is_own_output("evaluation/results/m5-generation-review-dense-kanana-c0-aaaaaaaa.json")
    assert not runner.is_own_output("evaluation/results/p2-final-dense-kanana-c0-ff55b9e0.json")
    assert not runner.is_own_output("scripts/m5-generation-baseline-x.json")


def test_main_runs_end_to_end_as_a_diagnostic_and_prints_no_credential(tmp_path, capsys):
    target = tmp_path / "diag.json"
    code = runner.main(["--provider", "openai", "--model", "scripted-stand-in", "--device", "cpu",
                        "--diagnostic-output", str(target)], backend=FakeBackend(), environ=dict(ENV))
    captured = capsys.readouterr()
    assert code == 0 and target.is_file()
    assert SECRET not in captured.out + captured.err
    assert "DIAGNOSTIC" in captured.out and "semantic review PENDING" in captured.out
    assert core.main(["verify", str(target)]) == 0


# ====================================================== real Golden shapes, no run needed


def test_every_real_golden_item_can_be_recorded():
    items = golden_tools.load_items(REPO / "evaluation/datasets/golden-v1.jsonl")
    assert len(items) == 15
    rows = _rows("academic-calendar-2026-0618", "admission-guide-2027", "curriculum-plan-2026")
    for item in items:
        observation = {"retrieval": {"observed_from": "PIPELINE_EXECUTION", "strategy": "DENSE",
                                     "requested_top_k": 5, "returned_count": 3, "matches_separate_call": True,
                                     "evidence": rows},
                       "decision": {"status": "SUFFICIENT", "reason": "EVIDENCE_PRESENT", "confidence": None},
                       "response": response("GROUNDED_ANSWER", ["ev-001"]), "provider_io": None, "failure": None,
                       "latency_ns": {"retrieval": 1, "pipeline": 2, "provider_call": 1}}
        record = core.build_item_record(item, observation, primary_k=5, exclusion_reason=None)
        assert record["golden"]["reference_answer"] == item["reference_answer"]
        assert record["golden"]["required_facts"] == item["required_facts"]
        assert record["golden"]["forbidden_claims"] == item["forbidden_claims"]
        assert record["golden"]["answerable"] is bool(item["evidence_groups"])
        assert len(record["semantic_review"]["required_facts"]) == len(item["required_facts"])
        assert record["deterministic"]["retrieval_sufficiency"]["applicable"] is bool(item["evidence_groups"])


def test_the_core_module_needs_no_application_runtime():
    code = ("import sys, scripts.generation_baseline; "
            "assert not [m for m in sys.modules if m == 'dask' or m.startswith('dask.') or m == 'torch'], 'imported'")
    subprocess.run([sys.executable, "-c", code], cwd=REPO, check=True, capture_output=True)


# ============================================================================ manual review


def reviewed(artifact):
    review = core.review_template(artifact)
    first = review["items"]["q-1"]
    for entry in first["required_facts"]:
        entry["verdict"] = "SATISFIED"
    for entry in first["forbidden_claims"]:
        entry["verdict"] = "ABSENT"
    first["answer_correctness"]["verdict"] = "PASS"
    first["citation_support"]["verdict"] = "PASS"
    first["reviewer"], first["reviewed_at"] = "reviewer-1", "2026-10-08T00:00:00+00:00"
    third = review["items"]["q-3"]
    third["required_facts"][0]["verdict"] = "NOT_SATISFIED"
    third["reviewer"], third["reviewed_at"] = "reviewer-1", "2026-10-08T00:00:00+00:00"
    third["failure_category"] = {"category": "GENERATION", "basis": "MANUAL_REVIEW", "note": "states the wrong date"}
    return review


def test_the_review_template_is_all_pending_and_the_summary_counts_states():
    backend, artifact = run_fake()
    template = core.review_template(artifact)
    assert template["run_payload_sha256"] == artifact["payload_sha256"]
    blank = core.review_summary(artifact, template)
    assert blank["semantic_review"]["items"] == {"PENDING": 2, "PASS": 0, "FAIL": 0, "NOT_APPLICABLE": 2}
    assert blank["failure_categories"] == {c: 0 for c in core.FAILURE_CATEGORIES}

    summary = core.review_summary(artifact, reviewed(artifact))
    assert summary["item_states"] == {"q-1": "PASS", "q-2": "NOT_APPLICABLE", "q-3": "FAIL", "q-4": "NOT_APPLICABLE"}
    assert summary["semantic_review"]["items"] == {"PENDING": 0, "PASS": 1, "FAIL": 1, "NOT_APPLICABLE": 2}
    assert summary["failure_categories"]["GENERATION"] == 1
    assert summary["semantic_review"]["by_dimension"]["required_facts"]["FAIL"] == 1
    assert summary["items_without_category"] == ["q-1", "q-2", "q-4"]
    # the run artifact is untouched by a review
    assert core.verify_artifact(core.canonical_bytes(artifact))["items"][0]["semantic_review"]["reviewer"] is None


def test_a_failure_dominates_pending_but_pending_never_counts_as_pass():
    review = core.blank_review(GOLDEN[0], status="COMPLETED", has_citations=True)
    assert core.review_state(review) == core.PENDING
    review["required_facts"][0]["verdict"] = "SATISFIED"
    assert core.review_state(review) == core.PENDING
    review["forbidden_claims"][0]["verdict"] = "PRESENT"
    assert core.review_state(review) == "FAIL"
    no_citation = core.blank_review(GOLDEN[0], status="COMPLETED", has_citations=False)
    assert no_citation["citation_support"]["verdict"] == core.NOT_APPLICABLE
    empty = core.blank_review(gold("e", "q", [], claims=()), status="COMPLETED", has_citations=False)
    assert core.review_dimensions(empty)["forbidden_claims"] == core.NOT_APPLICABLE


def test_a_review_may_set_verdicts_but_not_change_what_is_reviewed():
    backend, artifact = run_fake()

    def mutate(edit, match):
        review = reviewed(artifact)
        edit(review)
        with pytest.raises(core.IntegrityError, match=match):
            core.validate_review(artifact, review)

    mutate(lambda r: r["items"]["q-1"]["required_facts"][0].update(fact="a different fact"), "unchanged")
    mutate(lambda r: r["items"]["q-1"]["required_facts"][0].update(verdict="PASS"), "verdict")
    mutate(lambda r: r["items"]["q-1"]["forbidden_claims"][0].update(verdict="NOT_SATISFIED"), "verdict")
    mutate(lambda r: r["items"]["q-2"]["answer_correctness"].update(verdict="PASS"), "answer_correctness")
    mutate(lambda r: r["items"]["q-1"].update(reviewer=None), "reviewer")
    mutate(lambda r: r["items"].pop("q-4"), "exactly the run's items")
    mutate(lambda r: r.update(run_payload_sha256="0" * 64), "different run")
    mutate(lambda r: r["items"]["q-3"]["failure_category"].update(category="BAD"), "category")
    mutate(lambda r: r["items"]["q-3"]["failure_category"].update(basis="GUESS"), "basis")
    mutate(lambda r: r["items"]["q-3"]["failure_category"].update(note=" "), "note")
    mutate(lambda r: r["items"]["q-3"]["failure_category"].update(
        basis="DETERMINISTIC_EVIDENCE", evidence=["CITATION_STRUCTURALLY_INVALID"]), "signals present")


def test_a_deterministic_category_must_cite_a_signal_the_run_actually_recorded():
    backend, artifact = run_fake()
    review = core.review_template(artifact)
    block = review["items"]["q-2"]
    block["failure_category"] = {"category": "GENERATION", "basis": "DETERMINISTIC_EVIDENCE",
                                 "evidence": ["NO_RESPONSE_SYSTEM_FAILURE"], "note": "provider reply refused"}
    core.validate_review(artifact, review)
    assert core.review_summary(artifact, review)["failure_categories"]["GENERATION"] == 1


def test_the_offline_cli_writes_a_template_and_a_summary_without_overwriting(tmp_path, capsys):
    backend, artifact = run_fake()
    run_path = tmp_path / "run.json"
    runner.publish(artifact, run_path, ENV)
    template_path = tmp_path / "review.json"
    assert core.main(["review-template", str(run_path), "--output", str(template_path)]) == 0
    assert core.main(["review-template", str(run_path), "--output", str(template_path)]) == 1  # no overwrite
    review = json.loads(template_path.read_text())
    review["items"]["q-1"]["answer_correctness"].update(verdict="PASS")
    review["items"]["q-1"].update(reviewer="r", reviewed_at="2026-10-08")
    template_path.write_text(json.dumps(review))
    capsys.readouterr()
    assert core.main(["review-summary", str(run_path), str(template_path)]) == 0
    summary = json.loads(capsys.readouterr().out)
    assert summary["kind"] == core.SUMMARY_KIND and summary["item_states"]["q-1"] == "PENDING"
