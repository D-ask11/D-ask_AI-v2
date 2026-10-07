"""M5 Generation baseline runner — Golden v1 through the production DENSE retrieval + generation pipeline.

THIS COMMAND SPENDS REAL MONEY. A full run makes one paid provider request per Golden item
(15 for Golden v1) against the real provider. It therefore refuses to start unless the opt-in is
explicit, and it never has a default model:

    DASK_EVAL_GENERATION=1                      opt in to paid provider calls
    --provider openai --model <model id>        name exactly what is being paid for
                                                (or DASK_GENERATION_MODEL)
    OPENAI_API_KEY                              read by the provider SDK; this file only tests
                                                that it is set, and never reads, prints or stores it

`--dry-run` validates the frozen inputs and prints the plan without a provider call, a model load
or any cost. A refused run exits 2 before anything is built.

What runs. Nothing is reimplemented: `build_stack(Settings(...), llm=...)` assembles the
production composition (DENSE retrieval, Kanana embedding at its frozen revision, C0 chunks over
the pilot-v0.1 package, `RetrievalPresencePolicy`, `GenerationService` over the production
`OpenAIResponsesLLM`), the corpus is loaded through the production `bootstrap_index`, and each
Golden query is answered by `AIPipeline.answer_question` — the entry point UC-001 uses. Every
setting that production defines (top_k, candidate depth, token ceiling, timeout) is left at its
production default. Golden is read, never consulted by the pipeline and never modified.

Two pass-through observers are injected at documented ports and change nothing:

  - `RecordingLLM` at the `LLMPort` records the prompt, the raw completion and the provider-call
    time of each execution, and enforces a hard ceiling of one call per selected item.
  - Retrieval is timed by one separate call of the production `RetrievalService` immediately before
    the pipeline call. It costs no money, and the pipeline's own retrieval is compared with it
    (`matches_separate_call`).

A provider failure is a `SystemFailure` and is recorded as a `SYSTEM_FAILURE` item with the raw
completion when there was one. It is never turned into INSUFFICIENT_EVIDENCE (dask.ai §31), and
it does not stop the remaining items. Any other exception aborts the run and publishes nothing.

Run classes (the Phase 2 convention): `--canonical` runs all items on a clean tree with the real
provider adapter and writes `evaluation/results/m5-generation-baseline-dense-kanana-c0-<rev8>.json`
(never overwritten); `--diagnostic-output PATH` may run a subset or a dirty tree and must write
outside `evaluation/results/`.

    DASK_EVAL_GENERATION=1 HF_HUB_OFFLINE=1 TRANSFORMERS_OFFLINE=1 .venv/bin/python \\
        -m scripts.generation_baseline_runner --provider openai --model <MODEL> --device cuda --canonical

The artifact holds raw data and deterministic structural metrics only. Semantic quality is a
separate manual step (`scripts/generation_baseline.py review-*`).
"""

from __future__ import annotations

import argparse
import hashlib
import importlib.metadata
import importlib.util
import os
import sys
import time
from dataclasses import asdict
from datetime import datetime, timezone
from pathlib import Path

from scripts import generation_baseline as core
from scripts import phase2_runner as m44  # frozen-input checks and the production-equivalent helpers; unmodified
from scripts import retrieval_latency as latency

ROOT = Path(__file__).resolve().parents[1]
RESULTS = ROOT / core.RESULT_DIR

OPT_IN_ENV = "DASK_EVAL_GENERATION"
MODEL_ENV = "DASK_GENERATION_MODEL"
# provider name -> the environment variable its SDK reads. Names only: no value is ever read here.
PROVIDERS = {"openai": "OPENAI_API_KEY"}
RETRIEVAL_MODE = "DENSE"
ARTIFACT_INPUTS = ("golden", "corpus", "c0_payload", "phase1_reference", "p0_parse_report",
                   "metric_implementation")
# Non-secret Settings fields worth recording. An allowlist, because `Settings` also holds a secret.
SETTINGS_FIELDS = ("retrieval_mode", "retrieval_top_k", "retrieval_candidate_depth", "embedding_candidate_id",
                   "embedding_device", "embedding_local_files_only", "generation_model",
                   "generation_max_output_tokens", "generation_timeout_seconds", "parse_timeout_seconds",
                   "conversation_context_max_exchanges")

COST_NOTICE = (
    f"This run sends one PAID request per selected Golden item to the real provider "
    f"(up to {{calls}} request(s)). Set {OPT_IN_ENV}=1 to accept that cost. "
    "--dry-run shows the plan without calling anything."
)


class GenerationEvalError(RuntimeError):
    """A frozen input, gate or invariant differs from what this run requires."""


class OptInRequired(GenerationEvalError):
    """Paid provider calls were not explicitly enabled."""


def require(condition, message):
    if not condition:
        raise GenerationEvalError(message)


def require_opt_in(environ, calls: int | None = None) -> None:
    if environ.get(OPT_IN_ENV) != "1":
        raise OptInRequired(COST_NOTICE.format(calls="N" if calls is None else calls))


def qualname(value) -> str:
    kind = value if isinstance(value, type) else type(value)
    return f"{kind.__module__}:{kind.__qualname__}"


# ------------------------------------------------------------------------ provider observer


class ProviderCallLimit(RuntimeError):
    """More provider calls were attempted than items selected. Not a SystemFailure: it aborts the run."""


class RecordingLLM:
    """A pass-through `LLMPort` that records each call and refuses to exceed `max_calls`.

    It adds no behaviour: the prompt goes to the wrapped production adapter unchanged and its
    completion (or its failure) comes back unchanged.
    """

    def __init__(self, inner, *, max_calls: int):
        self._inner = inner
        self.max_calls = max_calls
        self.calls = 0
        self.current: dict | None = None

    def begin(self) -> None:
        self.current = None

    def generate(self, prompt: str) -> str:
        if self.calls >= self.max_calls:
            raise ProviderCallLimit(f"provider call ceiling of {self.max_calls} reached")
        self.calls += 1
        self.current = {"prompt": prompt, "raw_completion": None, "elapsed_ns": None}
        start = time.perf_counter_ns()
        try:
            completion = self._inner.generate(prompt)
        finally:
            self.current["elapsed_ns"] = time.perf_counter_ns() - start
        self.current["raw_completion"] = completion
        return completion

    @property
    def model(self):
        return getattr(self._inner, "model", None)


# ----------------------------------------------------------------------- source snapshot


def is_own_output(path: str) -> bool:
    name = path.removeprefix(core.RESULT_DIR + "/")
    return (path.startswith(core.RESULT_DIR + "/") and "/" not in name and name.endswith(".json")
            and name.startswith((core.RESULT_PREFIX, core.REVIEW_PREFIX)))


def source_snapshot() -> dict:
    """Phase 2's snapshot, with this runner's own earlier outputs not counted as source changes."""
    snapshot = m44.source_snapshot()
    ours = [entry for entry in snapshot["untracked"] if is_own_output(entry[0])]
    snapshot["untracked"] = [e for e in snapshot["untracked"] if not is_own_output(e[0])]
    snapshot["allowed_outputs_present"] = sorted([*snapshot["allowed_outputs_present"], *(e[0] for e in ours)])
    return snapshot


def provenance(snapshot: dict, canonical: bool) -> dict:
    dirty = not m44.snapshot_is_clean(snapshot)
    require(not (canonical and dirty), "canonical run refused: the working tree has uncommitted source "
                                       "changes. Commit them or use --diagnostic-output.")
    return {"source_revision": snapshot["head"], "working_tree_dirty": dirty,
            "source_snapshot": m44.fingerprint(snapshot)}


# ---------------------------------------------------------------------------- backends


class Backend:
    """Everything the run needs from the outside world. `RealBackend` is production; tests supply another."""

    def load_inputs(self) -> dict:
        raise NotImplementedError

    def snapshot(self) -> dict:
        raise NotImplementedError

    def clock(self, device):
        raise NotImplementedError

    def controls(self, inputs) -> dict:
        raise NotImplementedError

    def environment(self, device) -> dict:
        raise NotImplementedError

    def build_runtime(self, *, device, cache_dir, hwp_python, model, max_calls, inputs, clock):
        raise NotImplementedError


class Runtime:
    """One assembled production stack and the observers around it."""

    def __init__(self, *, stack, recorder, provider, settings, cold, indexed_document_ids, chunk_check):
        self.stack = stack
        self.recorder = recorder
        self.provider = provider
        self.settings = settings
        self.cold = cold
        self.indexed_document_ids = indexed_document_ids
        self.chunk_check = chunk_check


class RealBackend(Backend):
    """Production wiring, the pilot corpus package, the pinned embedding and the real provider adapter."""

    def __init__(self, root: Path = ROOT, environ=None):
        self.root = root
        self.environ = os.environ if environ is None else environ

    def load_inputs(self) -> dict:
        return m44.load_inputs()

    def snapshot(self) -> dict:
        return source_snapshot()

    def clock(self, device):
        return latency.Clock(device)

    def controls(self, inputs) -> dict:
        return m44.controls_record(inputs)

    def environment(self, device) -> dict:
        env = latency.environment(device, latency.gpu_processes_snapshot() if device == "cuda" else None)
        env["packages"]["openai"] = importlib.metadata.version("openai")
        return env

    def settings(self, *, device, cache_dir, hwp_python, model):
        from dask.composition_root.config import Settings

        # Every value production defines is left at its default; only the environment and the
        # explicitly named model are set. `retrieval_mode` is not passed, so it is production's.
        return Settings(app_name="d-ask-m5-generation-baseline", environment="benchmark", log_level="WARNING",
                        embedding_device=device, embedding_cache_dir=cache_dir, embedding_local_files_only=True,
                        hwp_python_path=hwp_python, generation_model=model)

    def build_runtime(self, *, device, cache_dir, hwp_python, model, max_calls, inputs, clock) -> Runtime:
        # Second line of defence behind the CLI: nothing below can run without the opt-in.
        require_opt_in(self.environ, max_calls)
        from dask.composition_root.bootstrap import bootstrap_index, load_corpus_package
        from dask.composition_root.wiring import (
            build_document_registry,
            build_embedding,
            build_openai_llm,
            build_stack,
        )
        from dask.infrastructure.embedding.frozen_candidate import FROZEN_CANDIDATES
        from dask.infrastructure.llm.openai_responses import OpenAIResponsesLLM

        # Production-equivalent single runtime (ADR-006): unless overridden, `Settings.hwp_python_path` stays None
        # and the production parser adapter runs `hwp5proc` with the running interpreter, i.e. the application venv.
        if hwp_python is None:
            require(importlib.util.find_spec("hwp5") is not None,
                    "pyhwp is not installed in this environment. The frozen C0 chunks include the HWP document; "
                    "run `uv sync --extra hwp-parser ...` (ADR-006) or pass --hwp-python.")
        else:
            require(Path(hwp_python).is_file(), f"the HWP interpreter is missing: {hwp_python}")
        m44.check_candidate(asdict(FROZEN_CANDIDATES[m44.CANDIDATE_ID]), inputs["reference"]["candidate"])
        settings = self.settings(device=device, cache_dir=cache_dir, hwp_python=hwp_python, model=model)
        require(settings.retrieval_mode == RETRIEVAL_MODE,
                f"production retrieval_mode is {settings.retrieval_mode}, not {RETRIEVAL_MODE}")
        # Before the multi-gigabyte embedding load: a missing credential fails here, at no cost.
        inner = build_openai_llm(settings)
        recorder = RecordingLLM(inner, max_calls=max_calls)
        cold = {}
        cold["model_load"], adapter = clock.time(lambda: build_embedding(settings))
        stack = build_stack(settings, embedding=adapter, llm=recorder)

        def load():
            documents = load_corpus_package(self.root / m44.CORPUS_MANIFEST)
            return bootstrap_index(parser=stack.parser, embedding=stack.embedding, search_index=stack.search_index,
                                   documents=documents, registry=build_document_registry(stack.search_index),
                                   sparse_index=stack.sparse_index)

        cold["corpus_load_and_indexing"], indexed = clock.time(load)
        chunk_check = m44.check_chunks(stack, inputs["c0_chunks"])
        provider = {"name": "openai", "adapter": qualname(inner), "is_production_adapter": isinstance(
            inner, OpenAIResponsesLLM)}
        return Runtime(stack=stack, recorder=recorder, provider=provider, settings=settings, cold=cold,
                       indexed_document_ids=[d.document_id for d in indexed], chunk_check=chunk_check)


# --------------------------------------------------------------------------- execution


def _same_evidence(left, right) -> bool:
    def key(result):
        return [(e.evidence_id, e.document_id, e.chunk_id, e.content) for e in result.evidence]

    return key(left) == key(right)


def execute_item(item, runtime: Runtime, clock, secrets) -> dict:
    """One Golden query: a timed retrieval, then the production pipeline. Returns plain data."""
    from dask.ai.input import AIInput
    from dask.ai.query import ContextUsage, ContextUsageReason, QueryContext
    from dask.errors import SystemFailure

    stack, recorder = runtime.stack, runtime.recorder
    query_context = QueryContext(item["query"], ContextUsage(False, False, ContextUsageReason.NO_CONTEXT))
    retrieval_ns, separate = clock.time(lambda: stack.retrieval.retrieve(query_context))
    recorder.begin()

    def call():
        try:
            return stack.pipeline.answer_question(AIInput(item["query"])), None
        except SystemFailure as exc:  # a provider fault is data here; anything else aborts the run
            return None, exc

    pipeline_ns, (result, failure) = clock.time(call)
    call_record = recorder.current
    retrieval = result.retrieval if result is not None else separate
    trace = retrieval.trace
    if result is not None:
        decision, decision_from = result.evidence_decision, "PIPELINE_EXECUTION"
    else:
        # The pipeline made this decision before the provider call, but a failed execution returns
        # nothing. The production policy is applied to the same retrieval; it calls no provider.
        decision, decision_from = stack.sufficiency.decide(separate), "RECOMPUTED_FROM_SEPARATE_RETRIEVAL"
    response = None
    if result is not None:
        generated = result.response
        response = {"response_type": generated.response_type.value, "content": generated.content,
                    "citations": [c.evidence_id for c in generated.citations],
                    "generation_metadata": None if generated.generation_metadata is None
                    else dict(generated.generation_metadata)}
    return {
        "retrieval": {
            "observed_from": "PIPELINE_EXECUTION" if result is not None else "SEPARATE_RETRIEVAL_CALL",
            "strategy": trace.strategy, "requested_top_k": trace.requested_top_k,
            "returned_count": trace.returned_count,
            "matches_separate_call": None if result is None else _same_evidence(separate, result.retrieval),
            "evidence": [core.evidence_row(rank, e) for rank, e in enumerate(retrieval.evidence, 1)]},
        "decision": {"status": decision.status.value, "reason": decision.reason, "confidence": decision.confidence,
                     "observed_from": decision_from},
        "response": response,
        "provider_io": None if call_record is None else {
            "prompt_sha256": hashlib.sha256(call_record["prompt"].encode("utf-8")).hexdigest(),
            "prompt": call_record["prompt"], "raw_completion": call_record["raw_completion"]},
        "failure": None if failure is None else {
            "component": failure.component.value, "error_type": type(failure).__name__,
            "message": core.redact(failure.message, secrets)},
        "latency_ns": {"retrieval": retrieval_ns, "pipeline": pipeline_ns,
                       "provider_call": None if call_record is None else call_record["elapsed_ns"]},
    }


def run(backend: Backend, *, model: str, device: str, canonical: bool, item_ids=None, cache_dir=None,
        hwp_python=None, environ=None, log=lambda message: None) -> dict:
    """Run the selected Golden items and return the sealed artifact. Nothing is written here."""
    environ = os.environ if environ is None else environ
    secrets = core.secret_values(environ)
    inputs = backend.load_inputs()
    items = sorted(inputs["items"], key=lambda i: i["id"])
    known = {i["id"] for i in items}
    wanted = sorted(known if not item_ids else set(item_ids))
    require(set(wanted) <= known, f"unknown golden id(s): {sorted(set(wanted) - known)}")
    full = wanted == sorted(known)
    require(full or not canonical, "a canonical run covers every Golden item; use --diagnostic-output for a subset")
    selected = [i for i in items if i["id"] in set(wanted)]

    started = time.monotonic()
    started_at = datetime.now(timezone.utc).isoformat()
    snapshot = backend.snapshot()
    prov = provenance(snapshot, canonical)
    clock = backend.clock(device)
    runtime = backend.build_runtime(device=device, cache_dir=cache_dir, hwp_python=hwp_python, model=model,
                                    max_calls=len(selected), inputs=inputs, clock=clock)
    stack = runtime.stack
    require(stack.retrieval.mode.value == RETRIEVAL_MODE and stack.sparse_index is None,
            f"the assembled retrieval is not the production {RETRIEVAL_MODE} path")
    require(not canonical or runtime.provider["is_production_adapter"],
            "a canonical run requires the production provider adapter")

    evaluable, excluded = m44.partition(items, set(runtime.indexed_document_ids))
    exclusion = {e["item_id"]: e["reason_code"] for e in excluded}
    primary_k = stack.retrieval.default_top_k

    # One untimed retrieval so the first measured query does not carry device warm-up.
    from dask.ai.query import ContextUsage, ContextUsageReason, QueryContext
    clock.time(lambda: stack.retrieval.retrieve(QueryContext(
        selected[0]["query"], ContextUsage(False, False, ContextUsageReason.NO_CONTEXT))))

    records = []
    for item in selected:
        observation = execute_item(item, runtime, clock, secrets)
        record = core.build_item_record(item, observation, primary_k=primary_k,
                                        exclusion_reason=exclusion.get(item["id"]))
        records.append(record)
        log(f"{item['id']}: {record['status']}"
            + ("" if record["response"] is None else f" {record['response']['response_type']}"))

    from dask.ai.generation.prompt import PROMPT_VERSION

    run_id = f"m5-generation-baseline-{RETRIEVAL_MODE.lower()}-kanana-c0-{prov['source_revision'][:8]}"
    artifact = {
        "schema_version": core.SCHEMA_VERSION, "kind": core.KIND, "stage": core.STAGE,
        "run": {"run_id": run_id, "run_class": "CANONICAL" if canonical else "DIAGNOSTIC",
                "scope": "FULL" if full else "SUBSET", "item_ids": [r["golden_id"] for r in records],
                "started_at": started_at, "finished_at": datetime.now(timezone.utc).isoformat(),
                "wall_seconds": time.monotonic() - started, "retrieval_warmup_passes": 1,
                "cold_ns": runtime.cold},
        "source": prov,
        "inputs": {name: inputs["identities"][name] for name in ARTIFACT_INPUTS},
        "controls": backend.controls(inputs),
        "corpus": {"version": inputs["identities"]["corpus"]["version"],
                   "indexed_document_ids": sorted(runtime.indexed_document_ids), "chunk_check": runtime.chunk_check,
                   "evaluable_item_ids": [i["id"] for i in evaluable], "excluded_items": excluded},
        "embedding": asdict(stack.candidate),
        "pipeline": {
            "entrypoint": "dask.ai.pipeline:AIPipeline.answer_question",
            "composition": "dask.composition_root.wiring:build_stack",
            "prompt_version": PROMPT_VERSION,
            "query_context": "NO_CONTEXT: single-turn, original query unchanged, no contextualization call",
            "evidence_sufficiency_policy": qualname(stack.sufficiency),
            "retrieval": {"mode": stack.retrieval.mode.value, "strategy": stack.retrieval.mode.value,
                          "top_k": primary_k, "sparse_index": False, "fusion": None, "reranker": None},
            "settings": {name: getattr(runtime.settings, name) for name in SETTINGS_FIELDS}},
        "provider": {**runtime.provider, "model": runtime.recorder.model,
                     "max_output_tokens": runtime.settings.generation_max_output_tokens,
                     "timeout_seconds": runtime.settings.generation_timeout_seconds,
                     "sampling": "provider default: the adapter sets no temperature or seed",
                     "credential": {"env_var": PROVIDERS[runtime.provider["name"]], "present": True},
                     "provider_calls": runtime.recorder.calls, "max_provider_calls": runtime.recorder.max_calls},
        "environment": backend.environment(device),
        "items": records,
        "aggregate": core.aggregate(records, primary_k=primary_k),
        "evaluation_contract": core.EVALUATION_CONTRACT,
    }
    if canonical:
        require(m44.fingerprint(backend.snapshot()) == prov["source_snapshot"],
                "the source tree changed during the run; refusing to publish")
    return core.seal(artifact)


def destination(canonical: bool, artifact: dict, diagnostic_output) -> Path:
    if canonical:
        return RESULTS / f"{artifact['run']['run_id']}.json"
    target = Path(diagnostic_output).resolve()
    require(not target.is_relative_to(RESULTS.resolve()),
            f"a diagnostic run must write outside {core.RESULT_DIR}/")
    return target


def publish(artifact: dict, target: Path, environ) -> str:
    data = core.canonical_bytes(artifact)
    core.assert_no_secret(data, core.secret_values(environ))
    core.verify_artifact(data)  # the published bytes must verify before they exist
    return core.integrity.write_new(target, data, ".m5-generation-")


# ------------------------------------------------------------------------------- CLI


def plan_lines(inputs, wanted, model) -> list[str]:
    items = sorted(inputs["items"], key=lambda i: i["id"])
    selected = [i for i in items if not wanted or i["id"] in set(wanted)]
    answerable = sum(1 for i in selected if i["evidence_groups"])
    return [
        "DRY RUN — no provider call, no model load, no cost.",
        f"golden: {inputs['identities']['golden']['path']} sha256={inputs['identities']['golden']['sha256'][:12]}… "
        f"({len(selected)} of {len(items)} items; {answerable} answerable, {len(selected) - answerable} unanswerable)",
        f"corpus: {inputs['identities']['corpus']['version']} ({len(inputs['corpus_document_ids'])} documents)",
        f"retrieval: {RETRIEVAL_MODE} (production default), embedding {m44.CANDIDATE_ID}",
        f"model: {model or '(not set: pass --model or ' + MODEL_ENV + ')'}",
        f"a real run would make up to {len(selected)} paid provider request(s) "
        f"(one per item: RetrievalPresencePolicy sends every non-empty retrieval to the provider)",
        f"it needs {OPT_IN_ENV}=1 and the credential in the environment.",
    ]


def main(argv=None, backend: Backend | None = None, environ=None) -> int:
    environ = os.environ if environ is None else environ
    parser = argparse.ArgumentParser(description=__doc__.split("\n", 1)[0])
    parser.add_argument("--provider", choices=sorted(PROVIDERS), required=True)
    parser.add_argument("--model", help=f"provider model id; no default exists (or {MODEL_ENV})")
    parser.add_argument("--device", choices=("cpu", "cuda"), required=True)
    parser.add_argument("--cache-dir", help="Hugging Face cache for the embedding snapshot")
    parser.add_argument("--hwp-python", help="HWP interpreter override (default: the running application venv, as in production)")
    parser.add_argument("--item-id", action="append", help="run only this Golden id (repeatable; diagnostic only)")
    parser.add_argument("--dry-run", action="store_true", help="validate inputs and print the plan; no cost")
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--canonical", action="store_true",
                      help=f"all items, clean tree; writes {core.RESULT_DIR}/m5-generation-baseline-*.json")
    mode.add_argument("--diagnostic-output", metavar="PATH",
                      help=f"non-canonical run; PATH must be outside {core.RESULT_DIR}/")
    args = parser.parse_args(argv)
    backend = backend or RealBackend(environ=environ)
    model = args.model or environ.get(MODEL_ENV)
    try:
        if args.dry_run:
            for line in plan_lines(backend.load_inputs(), args.item_id, model):
                print(line)
            return 0
        if not (args.canonical or args.diagnostic_output):
            parser.error("choose --canonical or --diagnostic-output PATH (or --dry-run)")
        try:
            require_opt_in(environ)
        except OptInRequired as exc:
            print(f"REFUSED: {exc}", file=sys.stderr)
            return 2
        if not model or not model.strip():
            print(f"REFUSED: no model named. There is no default model; pass --model or set {MODEL_ENV}.",
                  file=sys.stderr)
            return 2
        credential = PROVIDERS[args.provider]
        if not environ.get(credential):
            print(f"REFUSED: {credential} is not set in this environment.", file=sys.stderr)
            return 2
        if args.canonical and args.item_id:
            print("REFUSED: --item-id selects a subset; use --diagnostic-output.", file=sys.stderr)
            return 2
        print(f"paid run: provider={args.provider} model={model}; at most one request per item", file=sys.stderr)
        artifact = run(backend, model=model, device=args.device, canonical=args.canonical, item_ids=args.item_id,
                       cache_dir=args.cache_dir, hwp_python=args.hwp_python, environ=environ,
                       log=lambda m: print(m, file=sys.stderr))
        target = destination(args.canonical, artifact, args.diagnostic_output)
        sha = publish(artifact, target, environ)
        totals = artifact["aggregate"]
        print(f"{artifact['run']['run_class']}: {target} sha256={sha}")
        print(f"  items={totals['total_items']} completed={totals['completed_items']} "
              f"system_failures={totals['system_failure_items']} provider_calls={artifact['provider']['provider_calls']}")
        sufficiency = totals["retrieval_sufficiency"]
        print(f"  retrieval sufficiency@{sufficiency['primary_k']}: {sufficiency['count']}/{sufficiency['denominator']}; "
              f"semantic review PENDING for {totals['semantic_review']['items']['PENDING']} item(s) (manual)")
        return 0
    except (GenerationEvalError, core.IntegrityError, m44.Phase2Error, FileExistsError, OSError, ValueError) as exc:
        print(f"FAILED: {type(exc).__name__}: {exc}", file=sys.stderr)
        return 1
    except Exception as exc:  # noqa: BLE001 - SystemFailure at start-up, provider-call ceiling: nothing is published
        print(f"FAILED: {type(exc).__name__}: {core.redact(str(exc), core.secret_values(environ))}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
