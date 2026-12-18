"""Dense retrieval latency / resource observation — ADR-001 §4.3 evidence.

What this measures, and what it does not
----------------------------------------
This runner observes the **service** dense retrieval path — the code a D-ask
request actually executes — for one frozen embedding candidate on one device:

    build_embedding(settings)               cold: model load
    bootstrap_index(...)                    cold: parse → chunk → embed → index
    RetrievalService.retrieve(QueryContext) warm: the request path

It records three nested latency boundaries of that path:

    A  query_embedding   EmbeddingPort.embed_query(text)            → vector
    B  search            InMemoryExactSearchIndex.search(vector, k) → evidence
    C  retrieval         RetrievalService.retrieve(query, top_k=k)  → result

C is the representative *retrieval latency* (NFR-P02 "Retrieval Latency"): it
is exactly the call the AI pipeline makes, query text in, top-K evidence out. A
and B are measured by separate calls, never by splitting C, so C carries no
instrumentation and A + B ≠ C is expected (C also builds the result objects).

It is **not** a quality benchmark and computes no Golden metric: Sufficiency@K,
Recall@K and MRR are owned by retrieval-benchmark-plan and were produced by the
Stage 2/3 runners. The only Golden use is the query *text* of the Stage 2/3
evaluable partition, replayed unchanged. A ranking cross-check against the
published Stage 3 C0 artifact is recorded as a path-fidelity diagnostic — it
shows the timed path is the evaluated path — and is not a metric.

It is not generation latency, not full-RAG latency, and not a load test: one
request at a time, one process, no concurrency (NFR-P03 is a separate test).

Ownership
---------
No canonical document defines a latency measurement protocol: the Benchmark
Plan makes resource/latency ceilings a Non-Goal (§8) owned by ADR-001 §4.3, and
Run Manifest Spec's `stage` enum (STAGE_1..3) has no operational-measurement
stage. This artifact is therefore a self-describing observation record, not a
Run Manifest and not a Plan stage. PROTOCOL below is recorded verbatim in every
artifact so that the protocol a number was produced under travels with it.

Timing rules
------------
* `time.perf_counter_ns`, monotonic.
* On CUDA, `torch.cuda.synchronize()` immediately before the start stamp and
  immediately after the call returns, so queued kernels from the previous call
  cannot leak in and the measured call's kernels cannot leak out. (The adapter
  already copies the vector to host, which synchronizes, but the rule does not
  depend on that detail.) B is NumPy on the host; it is not synchronized.
* Cold and warm are never pooled. Cold phases are single observations per
  process and are reported as such, not as a distribution.
* Cold boundaries are measured first and guarded. `runtime_import` refuses to
  run if torch or transformers is already imported, and `cuda_context_init`
  refuses to run if CUDA is already initialized. Environment metadata, which
  imports the runtime and queries CUDA (`torch.backends.cudnn.version()` and
  `get_device_name` both initialize it), is collected only after every
  measurement phase. The executed order is recorded as `phase_order`.
* No sample is dropped, trimmed or winsorized. Raw nanoseconds are stored.
* Percentiles are nearest-rank: value at 1-based rank ceil(p/100 · n).

Resource rules
--------------
Process-attributed values only; system-wide free memory is never used.

* host: /proc/self/status VmRSS (current) and VmHWM (peak). VmHWM is reset per
  phase through /proc/self/clear_refs ("5"), so each phase reports its own
  peak. The process peak is the maximum over all phase peaks. `ru_maxrss` (the
  Stage 1 convention) is not used: on Linux it reads the same high-water mark
  that clear_refs resets, so after a reset it is no longer a lifetime peak.
* CUDA: PyTorch `memory_allocated` / `memory_reserved` and their peaks, peak
  counters reset at each phase start. These exclude the CUDA context. The
  process's device footprint *including* the context is taken from
  `nvidia-smi --query-compute-apps` for this PID (current, not peak).

Run one process per (candidate, device); never two candidates in one process,
because lifetime counters and allocator state would mix.

Run (application runtime, not .venv-stage1):
    HF_HUB_OFFLINE=1 TRANSFORMERS_OFFLINE=1 .venv/bin/python -m scripts.retrieval_latency \
        --candidate kanana-nano-2-1b-embedding --device cuda \
        --result-path evaluation/results/retrieval-latency-kanana-2-1b-cuda-<rev8>.json
"""

from __future__ import annotations

import argparse
import gc
import hashlib
import json
import math
import os
import platform
import statistics
import subprocess
import sys
import tempfile
import time
from collections.abc import Callable, Sequence
from datetime import UTC, datetime
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
RESULTS = ROOT / "evaluation/results"
CORPUS_MANIFEST = "evaluation/corpus/pilot-v0.1/manifest.jsonl"
GOLDEN = "evaluation/datasets/golden-v1.jsonl"
BENCHMARK_PLAN = "docs/evaluation/retrieval-benchmark-plan.md"
DEPENDENCY_LOCK = "uv.lock"
P0_VENV_PYTHON = ".venv-p0/bin/python"
# Outputs of this runner are excluded from the dirty patch: they are results,
# not source, and including them would make the patch depend on run order.
OUTPUT_GLOB = "evaluation/results/retrieval-latency-*"

ARTIFACT_KIND = "RETRIEVAL_LATENCY_OBSERVATION"
PROTOCOL = {
    "protocol_id": "retrieval-latency-v0.2",
    "protocol_change": "v0.2 fixes the cold boundaries only (v0.1 collected environment metadata before them); warm protocol unchanged",
    "owner": None,
    "owner_note": (
        "No canonical owner defines a latency protocol (Benchmark Plan §8 Non-Goal; "
        "Run Manifest Spec stage enum STAGE_1..3). Recorded here, not adopted."
    ),
    "boundaries": {
        "query_embedding": "EmbeddingPort.embed_query(effective_retrieval_query)",
        "search": "InMemoryExactSearchIndex.search(query_vector, top_k=k)",
        "retrieval": "RetrievalService.retrieve(QueryContext(query, NO_CONTEXT), top_k=k)",
    },
    "representative_boundary": "retrieval",
    "k_values": [1, 3, 5],
    "query_set": "Golden v1 Stage 2/3 evaluable partition, query text unchanged, id order",
    "warmup_passes": 3,
    "measured_passes": 20,
    "pass_order": "per pass, per query (id order): A, then B for each k, then C for each k",
    "timer": "time.perf_counter_ns",
    "cuda_synchronization": "torch.cuda.synchronize() before start and after return (A, C, cold phases)",
    "percentile_method": "nearest-rank, rank = ceil(p/100 * n), 1-based",
    "outlier_policy": "none removed; raw samples retained",
    "cold_boundaries": {
        "runtime_import": "import torch, transformers in a process where neither is imported yet",
        "cuda_context_init": "torch.cuda.init() + torch.cuda.synchronize() after runtime_import, CUDA not yet initialized (cuda only)",
        "application_import": "import of the dask modules the runner drives (after the runtime is loaded)",
        "model_load": "wiring.build_embedding(settings), synchronized",
        "corpus_load": "bootstrap.load_corpus_package",
        "indexing": "bootstrap.bootstrap_index: parse, chunk, embed, index, mark_ready; synchronized",
        "first_retrieval_after_ready": "first RetrievalService.retrieve after indexing, top_k=5",
    },
    "environment_collection": "after all measurement phases; a nvidia-smi subprocess snapshot of other GPU processes is taken before them",
    "gc_policy": "Python gc left enabled (service default)",
    "thread_policy": "torch thread defaults left unchanged (service default)",
    "concurrency": "single request at a time, single process",
    "resource_metrics": {
        "host_rss_current": "/proc/self/status VmRSS",
        "host_rss_phase_peak": "/proc/self/status VmHWM after clear_refs=5 at phase start",
        "host_rss_process_peak": "max of host_rss_phase_peak over all phases (ru_maxrss is reset by clear_refs)",
        "cuda_allocated": "torch.cuda.memory_allocated / max_memory_allocated (peak reset per phase)",
        "cuda_reserved": "torch.cuda.memory_reserved / max_memory_reserved (peak reset per phase)",
        "cuda_process_footprint": "nvidia-smi --query-compute-apps used_memory for this PID (incl. context)",
    },
}


class LatencyError(RuntimeError):
    pass


# --------------------------------------------------------------- statistics


def nearest_rank(sorted_values: Sequence[int], p: float) -> int:
    if not sorted_values:
        raise LatencyError("percentile of an empty sample")
    rank = max(1, math.ceil(p / 100 * len(sorted_values)))
    return sorted_values[rank - 1]


def summarize(samples_ns: Sequence[int]) -> dict:
    """Distribution summary in milliseconds; raw values stay in nanoseconds."""
    if not samples_ns:
        raise LatencyError("empty sample")
    ordered = sorted(samples_ns)
    n = len(ordered)
    ms = lambda v: v / 1e6  # noqa: E731
    return {
        "count": n,
        "min_ms": ms(ordered[0]),
        "p50_ms": ms(nearest_rank(ordered, 50)),
        "p95_ms": ms(nearest_rank(ordered, 95)),
        "p99_ms": ms(nearest_rank(ordered, 99)),
        "mean_ms": ms(statistics.fmean(ordered)),
        "stdev_ms": ms(statistics.stdev(ordered)) if n > 1 else None,
        "max_ms": ms(ordered[-1]),
        # How many samples sit above the p99 order statistic: the tail a p99
        # rests on. With n = 240 that is 2, which is why p99 is reported but
        # not treated as a stable estimate.
        "p99_samples_above": n - max(1, math.ceil(0.99 * n)),
    }


# ---------------------------------------------------------------- resources


def _proc_status_bytes(field: str) -> int:
    if sys.platform == "darwin" and field == "VmRSS":
        # BSD ps reports resident memory in KiB. There is no resettable phase peak.
        try:
            rss = subprocess.check_output(
                ["/bin/ps", "-o", "rss=", "-p", str(os.getpid())], timeout=5
            ).strip()
        except (OSError, subprocess.SubprocessError) as exc:
            raise LatencyError("cannot read current RSS with ps") from exc
        if not rss.isdigit():
            raise LatencyError("invalid RSS from ps")
        return int(rss) * 1024
    for line in Path("/proc/self/status").read_text().splitlines():
        if line.startswith(field + ":"):
            value, unit = line.split()[1:3]
            if unit != "kB":
                raise LatencyError(f"unexpected unit for {field}: {unit}")
            return int(value) * 1024
    raise LatencyError(f"{field} missing from /proc/self/status")


class Resources:
    """Process-attributed resource probe; CUDA fields only when device is cuda."""

    def __init__(self, device: str):
        self.device = device
        self._torch = None
        if device == "cuda":
            import torch

            self._torch = torch
        self.hwm_reset_supported = self._reset_hwm()

    @staticmethod
    def _reset_hwm() -> bool:
        if sys.platform == "darwin":
            return False
        try:
            Path("/proc/self/clear_refs").write_text("5")
            return True
        except OSError:
            return False

    def start_phase(self) -> None:
        self._reset_hwm()
        if self._torch is not None:
            self._torch.cuda.synchronize()
            self._torch.cuda.reset_peak_memory_stats()

    def snapshot(self) -> dict:
        out = {
            "host_rss_bytes": _proc_status_bytes("VmRSS"),
            "host_rss_phase_peak_bytes": _proc_status_bytes("VmHWM")
            if self.hwm_reset_supported
            else None,
        }
        if self._torch is None:
            out["cuda"] = None
            return out
        cuda = self._torch.cuda
        cuda.synchronize()
        out["cuda"] = {
            "allocated_bytes": int(cuda.memory_allocated()),
            "reserved_bytes": int(cuda.memory_reserved()),
            "phase_peak_allocated_bytes": int(cuda.max_memory_allocated()),
            "phase_peak_reserved_bytes": int(cuda.max_memory_reserved()),
            "process_footprint_bytes": _nvidia_smi_process_bytes(os.getpid()),
        }
        return out


def _nvidia_smi(*args: str) -> str | None:
    try:
        return subprocess.run(
            ["nvidia-smi", *args], capture_output=True, text=True, check=True, timeout=30
        ).stdout.strip()
    except (OSError, subprocess.SubprocessError):
        return None


def _nvidia_smi_process_bytes(pid: int) -> int | None:
    out = _nvidia_smi("--query-compute-apps=pid,used_memory", "--format=csv,noheader,nounits")
    if out is None:
        return None
    for line in out.splitlines():
        fields = [f.strip() for f in line.split(",")]
        if len(fields) == 2 and fields[0] == str(pid):
            return int(fields[1]) * 1024 * 1024
    return None


# ------------------------------------------------------------------ timing


class Clock:
    def __init__(self, device: str):
        self._sync: Callable[[], None] = lambda: None
        if device == "cuda":
            import torch

            self._sync = torch.cuda.synchronize

    def time(self, fn: Callable[[], object], *, sync: bool = True) -> tuple[int, object]:
        if sync:
            self._sync()
        start = time.perf_counter_ns()
        value = fn()
        if sync:
            self._sync()
        return time.perf_counter_ns() - start, value


class TimedDocumentEmbedding:
    """EmbeddingPort wrapper for the bootstrap only: times each document chunk.

    `embed_documents` delegates one text at a time. The adapter itself encodes
    batch-one in a loop, so this changes no arithmetic, only where the clock
    reads. Retrieval is built on the unwrapped adapter and never sees this.
    """

    def __init__(self, inner, clock: Clock):
        self._inner = inner
        self._clock = clock
        self.chunk_ns: list[int] = []

    def embed_documents(self, texts):
        vectors = []
        for text in texts:
            elapsed, value = self._clock.time(lambda t=text: self._inner.embed_documents([t]))
            self.chunk_ns.append(elapsed)
            vectors.append(value[0])
        return vectors

    def embed_query(self, text):
        raise LatencyError("the bootstrap wrapper must not embed queries")


# --------------------------------------------------------------- provenance


def _git(*args: str, check: bool = True) -> str:
    result = subprocess.run(["git", *args], cwd=ROOT, capture_output=True, text=True)
    if check and result.returncode != 0:
        raise LatencyError(f"git {' '.join(args)} failed: {result.stderr.strip()}")
    return result.stdout


def sha256_file(path: str | Path) -> str:
    return hashlib.sha256((ROOT / path).read_bytes()).hexdigest()


def reference(path: str) -> dict:
    return {"path": path, "sha256": sha256_file(path)}


def dirty_patch_bytes() -> bytes:
    """Tracked diff against HEAD plus every untracked, non-ignored file.

    Built without touching the index (no `git add -N`). This runner's own
    outputs are excluded (OUTPUT_GLOB); everything else that differs from HEAD
    is in the patch.
    """
    exclude = f":(exclude){OUTPUT_GLOB}"
    parts = [
        subprocess.run(
            ["git", "diff", "--binary", "HEAD", "--", ".", exclude],
            cwd=ROOT, capture_output=True, check=True,
        ).stdout
    ]
    untracked = _git("ls-files", "--others", "--exclude-standard", "--", ".", exclude).split()
    for path in sorted(untracked):
        # `--no-index` exits 1 when files differ, which is the expected case.
        result = subprocess.run(
            ["git", "diff", "--binary", "--no-index", "--", "/dev/null", path],
            cwd=ROOT, capture_output=True,
        )
        if result.returncode not in (0, 1):
            raise LatencyError(f"cannot diff untracked {path}")
        parts.append(result.stdout)
    return b"".join(parts)


def provenance(dirty_patch: str | None) -> dict:
    exclude = f":(exclude){OUTPUT_GLOB}"
    dirty = bool(_git("status", "--porcelain", "--", ".", exclude).strip())
    if dirty:
        if dirty_patch is None:
            raise LatencyError("dirty source tree: pass --dirty-patch (generate with --write-dirty-patch)")
        if (ROOT / dirty_patch).read_bytes() != dirty_patch_bytes():
            raise LatencyError(f"{dirty_patch} does not match the current working-tree changes")
    elif dirty_patch is not None:
        raise LatencyError("--dirty-patch given for a clean tree")
    return {
        "source_revision": _git("rev-parse", "HEAD").strip(),
        "working_tree_dirty": dirty,
        "dirty_patch": reference(dirty_patch) if dirty else None,
        "dirty_patch_excludes": [OUTPUT_GLOB],
        "observed_at": datetime.now(UTC).isoformat(),
    }


def _cpu_model() -> str | None:
    if sys.platform == "darwin":
        if __package__:
            from .macos_metrics import cpu_model
        else:
            from macos_metrics import cpu_model

        return cpu_model()
    for line in Path("/proc/cpuinfo").read_text().splitlines():
        if line.startswith("model name"):
            return line.split(":", 1)[1].strip()
    return platform.processor() or platform.machine()


def gpu_processes_snapshot() -> str | None:
    """Other GPU compute processes, via a separate nvidia-smi process (no in-process CUDA)."""
    return _nvidia_smi("--query-compute-apps=pid,process_name,used_memory", "--format=csv,noheader")


def environment(device: str, gpu_processes_at_start: str | None) -> dict:
    """Runtime metadata. Imports torch and initializes CUDA: call only after measurement."""
    import huggingface_hub
    import numpy
    import torch
    import transformers

    env = {
        "os": platform.platform(),
        "architecture": platform.machine(),
        "cpu": _cpu_model(),
        "logical_cpus": os.cpu_count(),
        "memory_total_bytes": os.sysconf("SC_PHYS_PAGES") * os.sysconf("SC_PAGE_SIZE"),
        "python": platform.python_version(),
        "dependency_lock": reference(DEPENDENCY_LOCK),
        "packages": {
            "torch": torch.__version__,
            "torch_cuda": torch.version.cuda,
            "cudnn": torch.backends.cudnn.version() if torch.backends.cudnn.is_available() else None,
            "transformers": transformers.__version__,
            "huggingface_hub": huggingface_hub.__version__,
            "numpy": numpy.__version__,
        },
        "torch_num_threads": torch.get_num_threads(),
        "torch_num_interop_threads": torch.get_num_interop_threads(),
        "pdftotext": subprocess.run(
            ["pdftotext", "-v"], capture_output=True, text=True
        ).stderr.splitlines()[0],
        "device": device,
        "accelerator": None,
    }
    if sys.platform == "darwin":
        # Preserve the reference protocol and record the actual collection method separately.
        env["host_rss_source"] = "BSD ps rss (KiB converted to bytes)"
        env["host_rss_peak_supported"] = False
    gpu = _nvidia_smi(
        "--query-gpu=name,driver_version,memory.total,clocks.max.sm,persistence_mode,power.limit",
        "--format=csv,noheader",
    )
    if device == "cuda":
        env["accelerator"] = torch.cuda.get_device_name(0)
        env["accelerator_detail"] = gpu
        # Other compute processes share the device and can perturb timing.
        env["other_gpu_compute_processes_at_start"] = gpu_processes_at_start
    else:
        env["accelerator_present_but_unused"] = gpu
    return env


# ------------------------------------------------------------------- inputs


def load_queries(candidate_id: str) -> tuple[list[tuple[str, str]], dict]:
    """The Stage 2/3 evaluable partition's query text, in item-id order.

    Answerability is derived from the Golden (empty `evidence_groups` means
    unanswerable) and must equal the partition the published Stage 3 C0
    artifact of this candidate recorded; otherwise this is not the query set
    the quality evidence used, and the run stops.
    """
    items = [json.loads(line) for line in (ROOT / GOLDEN).read_text().splitlines() if line.strip()]
    evaluable = sorted((i["id"], i["query"]) for i in items if i["evidence_groups"])
    stage3 = stage3_c0_artifact(candidate_id)
    recorded = stage3["computation"]["evaluation"]["evaluable_item_ids"]
    if [item_id for item_id, _ in evaluable] != recorded:
        raise LatencyError("Golden evaluable partition differs from the Stage 3 C0 artifact")
    return evaluable, stage3


STAGE3_C0 = {
    "kanana-nano-2-1b-embedding": "evaluation/results/stage3-kanana-2-1b-c0-b3e914b1.json",
    "bge-m3": "evaluation/results/stage3-bge-m3-c0-b3e914b1.json",
    "qwen3-embedding-0-6b": "evaluation/results/stage3-qwen3-0-6b-c0-b3e914b1.json",
}


def stage3_c0_artifact(candidate_id: str) -> dict:
    return json.loads((ROOT / STAGE3_C0[candidate_id]).read_text())


def c0_chunk_ids() -> list[str]:
    payload = json.loads((ROOT / "evaluation/chunked/pilot-v0.1/c0/chunks/common.json").read_text())
    chunks = payload["chunks"] if isinstance(payload, dict) else payload
    return sorted(c["chunk_id"] for c in chunks)


# --------------------------------------------------------------------- run


RUNTIME_MODULES = ("torch", "transformers")
PHASE_ORDER = {
    "cuda": ("runtime_import", "cuda_context_init", "application_import", "model_load",
             "corpus_load", "indexing", "first_retrieval_after_ready", "warmup", "measured"),
    "cpu": ("runtime_import", "application_import", "model_load",
            "corpus_load", "indexing", "first_retrieval_after_ready", "warmup", "measured"),
}


def measure_runtime_import() -> tuple[dict, object]:
    """Time the first import of the ML runtime; refuse if it is already loaded."""
    preloaded = sorted(m for m in RUNTIME_MODULES if m in sys.modules)
    if preloaded:
        raise LatencyError(f"runtime_import is not cold: already imported {preloaded}")
    start = time.perf_counter_ns()
    import torch
    import transformers  # noqa: F401

    elapsed = time.perf_counter_ns() - start
    return {"elapsed_ns": elapsed, "modules": list(RUNTIME_MODULES), "precondition": "none imported"}, torch


def measure_cuda_context_init(torch) -> dict:
    """Time the first CUDA initialization; refuse if CUDA is already initialized."""
    if torch.cuda.is_initialized():
        raise LatencyError("cuda_context_init is not cold: CUDA is already initialized")
    start = time.perf_counter_ns()
    torch.cuda.init()
    torch.cuda.synchronize()
    elapsed = time.perf_counter_ns() - start
    if not torch.cuda.is_initialized():
        raise LatencyError("CUDA did not initialize")
    return {"elapsed_ns": elapsed, "precondition": "torch.cuda.is_initialized() == False"}


def run(candidate_id: str, device: str, *, cache_dir: str | None = None) -> dict:
    order: list[str] = []
    runtime, torch = measure_runtime_import()
    order.append("runtime_import")
    cold: dict = {"runtime_import": runtime}
    if device == "cuda":
        cold["cuda_context_init"] = measure_cuda_context_init(torch)
        order.append("cuda_context_init")

    t_app = time.perf_counter_ns()
    from dask.ai.query import ContextUsage, ContextUsageReason, QueryContext
    from dask.composition_root.bootstrap import bootstrap_index, load_corpus_package
    from dask.composition_root.config import Settings
    from dask.composition_root.wiring import build_embedding, build_stack
    from dask.infrastructure.embedding.frozen_candidate import FROZEN_CANDIDATES

    cold["application_import"] = {"elapsed_ns": time.perf_counter_ns() - t_app}
    order.append("application_import")
    candidate = FROZEN_CANDIDATES[candidate_id]
    queries, stage3 = load_queries(candidate_id)
    no_context = ContextUsage(False, False, ContextUsageReason.NO_CONTEXT)
    clock = Clock(device)
    phases: dict = {}

    probe = Resources(device)
    phases["before_model_load"] = probe.snapshot()

    settings = Settings(
        app_name="d-ask-latency",
        environment="benchmark",
        log_level="WARNING",
        embedding_candidate_id=candidate_id,
        embedding_device=device,
        embedding_cache_dir=cache_dir,
        embedding_local_files_only=True,
        hwp_python_path=str(ROOT / P0_VENV_PYTHON),
    )

    probe.start_phase()
    load_ns, adapter = clock.time(lambda: build_embedding(settings))
    cold["model_load"] = {"elapsed_ns": load_ns, "call": "wiring.build_embedding(settings)"}
    phases["model_load"] = probe.snapshot()
    order.append("model_load")
    stack = build_stack(settings, embedding=adapter)

    probe.start_phase()
    corpus_ns, documents = clock.time(lambda: load_corpus_package(ROOT / CORPUS_MANIFEST), sync=False)
    order.append("corpus_load")
    timed = TimedDocumentEmbedding(adapter, clock)
    bootstrap_ns, indexed = clock.time(
        lambda: bootstrap_index(
            parser=stack.parser,
            embedding=timed,
            search_index=stack.search_index,
            documents=documents,
        )
    )
    phases["indexing"] = probe.snapshot()
    order.append("indexing")
    embed_total = sum(timed.chunk_ns)
    cold["corpus_load"] = {"elapsed_ns": corpus_ns, "call": "bootstrap.load_corpus_package"}
    cold["indexing"] = {
        "elapsed_ns": bootstrap_ns,
        "call": "bootstrap.bootstrap_index (parse, chunk, embed, index, mark_ready)",
        "document_count": len(indexed),
        "chunk_count": len(stack.search_index),
        "document_embedding_ns_total": embed_total,
        "non_embedding_ns": bootstrap_ns - embed_total,
        "document_embedding_per_chunk": summarize(timed.chunk_ns),
        "document_embedding_per_chunk_samples_ns": timed.chunk_ns,
    }

    # The indexed chunk set must be exactly frozen C0, or this is not the
    # configuration the quality evidence measured.
    indexed_ids = sorted(e.chunk_id for e in stack.search_index._snapshot.entries)
    expected_ids = c0_chunk_ids()
    if indexed_ids != expected_ids:
        raise LatencyError(
            f"indexed chunks ({len(indexed_ids)}) differ from frozen C0 ({len(expected_ids)})"
        )

    retrieval = stack.retrieval
    index = stack.search_index
    k_values = PROTOCOL["k_values"]

    first_text = queries[0][1]
    first_ns, _ = clock.time(
        lambda: retrieval.retrieve(QueryContext(first_text, no_context), top_k=max(k_values))
    )
    cold["first_retrieval_after_ready"] = {
        "elapsed_ns": first_ns,
        "item_id": queries[0][0],
        "top_k": max(k_values),
    }
    order.append("first_retrieval_after_ready")

    samples: list[dict] = []
    rankings: dict[str, set[tuple[str, ...]]] = {item_id: set() for item_id, _ in queries}

    def one_pass(pass_index: int, record: bool) -> None:
        for item_id, text in queries:
            a_ns, vector = clock.time(lambda: adapter.embed_query(text))
            b = []
            for k in k_values:
                b_ns, _ = clock.time(lambda k=k: index.search(vector, top_k=k), sync=False)
                b.append((k, b_ns))
            c = []
            for k in k_values:
                c_ns, result = clock.time(
                    lambda k=k: retrieval.retrieve(QueryContext(text, no_context), top_k=k)
                )
                c.append((k, c_ns))
                if record and k == max(k_values):
                    rankings[item_id].add(tuple(e.document_id for e in result.evidence))
            if record:
                samples.append({"pass": pass_index, "item_id": item_id, "boundary": "query_embedding", "k": None, "ns": a_ns})
                samples.extend({"pass": pass_index, "item_id": item_id, "boundary": "search", "k": k, "ns": ns} for k, ns in b)
                samples.extend({"pass": pass_index, "item_id": item_id, "boundary": "retrieval", "k": k, "ns": ns} for k, ns in c)

    probe.start_phase()
    for p in range(PROTOCOL["warmup_passes"]):
        one_pass(p, record=False)
    phases["warmup"] = probe.snapshot()
    order.append("warmup")

    probe.start_phase()
    gc_before = gc.get_stats()
    for p in range(PROTOCOL["measured_passes"]):
        one_pass(p, record=True)
    phases["steady_state_retrieval"] = probe.snapshot()
    order.append("measured")
    if tuple(order) != PHASE_ORDER[device]:
        raise LatencyError(f"phase order {order} differs from {PHASE_ORDER[device]}")
    gc_collections = [after["collections"] - before["collections"]
                      for before, after in zip(gc_before, gc.get_stats(), strict=True)]

    def pick(boundary: str, k: int | None) -> list[int]:
        return [s["ns"] for s in samples if s["boundary"] == boundary and s["k"] == k]

    warm = {"query_embedding": summarize(pick("query_embedding", None))}
    for boundary in ("search", "retrieval"):
        warm[boundary] = {str(k): summarize(pick(boundary, k)) for k in k_values}

    # Path fidelity: the service top-K document order against the published
    # Stage 3 C0 ranking of the same candidate. Diagnostic only.
    fidelity = {}
    for item_id, observed in rankings.items():
        expected = tuple(r["document_id"] for r in stage3["computation"]["rankings"][item_id][: max(k_values)])
        fidelity[item_id] = {
            "distinct_rankings_across_passes": len(observed),
            "matches_stage3_c0_top_k": observed == {expected},
        }

    for name, value in cold.items():
        value["elapsed_ms"] = value["elapsed_ns"] / 1e6
    return {
        "candidate": {
            "candidate_id": candidate.candidate_id,
            "model": candidate.model,
            "revision": candidate.revision,
            "dimension": candidate.dimension,
            "dtype": candidate.dtype,
            "attention_backend": candidate.attention_backend,
        },
        "controls": {
            "parser": "P0 (service P0-compatible parser, dask.infrastructure.parsing.p0_compatible)",
            "chunking": "C0 800 / overlap 0 (dask.knowledge.chunking); chunk ids checked equal to frozen C0",
            "search_store": "S0-compatible dask.infrastructure.search.in_memory_exact",
        },
        "inputs": {
            "corpus": reference(CORPUS_MANIFEST),
            "golden": reference(GOLDEN),
            "stage3_c0_reference": reference(STAGE3_C0[candidate_id]),
            "benchmark_plan": reference(BENCHMARK_PLAN),
            "query_item_ids": [item_id for item_id, _ in queries],
            "c0_chunk_count": len(expected_ids),
        },
        "phase_order": order,
        "cold_start": cold,
        "warm_latency": warm,
        "resources": {
            "hwm_reset_supported": probe.hwm_reset_supported,
            "host_rss_process_peak_bytes": max(
                (p["host_rss_phase_peak_bytes"] for p in phases.values()
                 if p["host_rss_phase_peak_bytes"] is not None), default=None),
            "cuda_process_peak_allocated_bytes": max(
                (p["cuda"]["phase_peak_allocated_bytes"] for p in phases.values() if p["cuda"]),
                default=None),
            "cuda_process_peak_reserved_bytes": max(
                (p["cuda"]["phase_peak_reserved_bytes"] for p in phases.values() if p["cuda"]),
                default=None),
            "phases": phases,
        },
        "gc_collections_during_measurement": gc_collections,
        "path_fidelity": {
            "all_deterministic": all(v["distinct_rankings_across_passes"] == 1 for v in fidelity.values()),
            "all_match_stage3_c0": all(v["matches_stage3_c0_top_k"] for v in fidelity.values()),
            "per_item": fidelity,
        },
        "raw_samples": samples,
    }


# ------------------------------------------------------------------- output


def canonical_bytes(value: dict) -> bytes:
    return (json.dumps(value, ensure_ascii=False, sort_keys=True, indent=1, allow_nan=False) + "\n").encode()


def result_destination(path: str) -> Path:
    relative = Path(path)
    resolved = (ROOT / relative).resolve()
    if relative.is_absolute() or ".." in relative.parts or resolved.parent != RESULTS \
            or not relative.name.startswith("retrieval-latency-") or relative.suffix != ".json":
        raise LatencyError("result path must be evaluation/results/retrieval-latency-*.json")
    if resolved.exists():
        raise FileExistsError(resolved)
    return resolved


def write_result(path: str, result: dict) -> str:
    """Publish atomically; never replace an existing artifact."""
    resolved = result_destination(path)
    data = canonical_bytes(result)
    temporary = None
    try:
        with tempfile.NamedTemporaryFile(dir=resolved.parent, prefix=".latency-", delete=False) as stream:
            temporary = Path(stream.name)
            stream.write(data)
            stream.flush()
            os.fsync(stream.fileno())
        os.link(temporary, resolved)
    finally:
        if temporary is not None:
            temporary.unlink(missing_ok=True)
    return hashlib.sha256(data).hexdigest()


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n", 1)[0])
    parser.add_argument("--candidate", choices=sorted(STAGE3_C0))
    parser.add_argument("--device", choices=("cpu", "cuda"))
    parser.add_argument("--result-path")
    parser.add_argument("--cache-dir")
    parser.add_argument("--dirty-patch", help="repository-relative patch matching the dirty tree")
    parser.add_argument("--write-dirty-patch", metavar="PATH",
                        help="write the current dirty patch to PATH and exit")
    args = parser.parse_args(argv)
    try:
        if args.write_dirty_patch:
            target = ROOT / args.write_dirty_patch
            if target.exists():
                raise FileExistsError(target)
            target.write_bytes(dirty_patch_bytes())
            print(f"{args.write_dirty_patch} sha256={sha256_file(args.write_dirty_patch)}")
            return 0
        if not (args.candidate and args.device and args.result_path):
            parser.error("--candidate, --device and --result-path are required")
        result_destination(args.result_path)  # fail before any costly work
        prov = provenance(args.dirty_patch)
        # Only external processes before measurement (git, nvidia-smi): nothing
        # that imports the runtime or touches CUDA in this process.
        gpu_at_start = gpu_processes_snapshot() if args.device == "cuda" else None
        observation = run(args.candidate, args.device, cache_dir=args.cache_dir)
        env = environment(args.device, gpu_at_start)
        observation["phase_order"].append("environment_metadata")
        artifact = {
            "kind": ARTIFACT_KIND,
            "protocol": PROTOCOL,
            "orchestration": reference("scripts/retrieval_latency.py"),
            "provenance": prov,
            "environment": env,
            **observation,
        }
        digest = write_result(args.result_path, artifact)
        warm = observation["warm_latency"]["retrieval"]["5"]
        print(f"PASS: {args.result_path} sha256={digest} retrieval@5 p50={warm['p50_ms']:.3f}ms "
              f"p95={warm['p95_ms']:.3f}ms fidelity={observation['path_fidelity']['all_match_stage3_c0']}")
        return 0
    except (LatencyError, FileExistsError, OSError, ValueError) as exc:
        print(f"FAILED: {type(exc).__name__}: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
