"""Unit tests for the retrieval latency observation runner.

Only the protocol mechanics are tested here — statistics, output guards,
provenance and the bootstrap timing wrapper. Running the real model is the
measurement itself, not a unit test.
"""

from __future__ import annotations

import json
import subprocess
import sys

import pytest

from scripts import retrieval_latency as rl


def test_nearest_rank_uses_the_ceiling_rank() -> None:
    values = list(range(1, 101))
    assert rl.nearest_rank(values, 50) == 50
    assert rl.nearest_rank(values, 95) == 95
    assert rl.nearest_rank(values, 99) == 99
    assert rl.nearest_rank([7], 99) == 7
    # 240 samples: p99 is the 238th order statistic, two samples above it.
    assert rl.nearest_rank(list(range(240)), 99) == 237


def test_nearest_rank_refuses_an_empty_sample() -> None:
    with pytest.raises(rl.LatencyError):
        rl.nearest_rank([], 50)


def test_summarize_reports_milliseconds_without_dropping_outliers() -> None:
    samples = [1_000_000] * 99 + [500_000_000]
    summary = rl.summarize(samples)
    assert summary["count"] == 100
    assert summary["p50_ms"] == 1.0
    assert summary["p99_ms"] == 1.0
    assert summary["max_ms"] == 500.0
    assert summary["mean_ms"] == pytest.approx((99 * 1.0 + 500.0) / 100)
    assert summary["p99_samples_above"] == 1


def test_summarize_is_order_independent() -> None:
    assert rl.summarize([3, 1, 2]) == rl.summarize([1, 2, 3])


def test_result_path_must_be_a_new_latency_artifact(tmp_path, monkeypatch) -> None:
    for bad in (
        "/tmp/retrieval-latency-x.json",
        "evaluation/results/../retrieval-latency-x.json",
        "evaluation/results/stage2-x.json",
        "evaluation/manifests/retrieval-latency-x.json",
        "evaluation/results/retrieval-latency-x.yaml",
    ):
        with pytest.raises(rl.LatencyError):
            rl.result_destination(bad)
    monkeypatch.setattr(rl, "ROOT", tmp_path)
    monkeypatch.setattr(rl, "RESULTS", tmp_path / "evaluation/results")
    (tmp_path / "evaluation/results").mkdir(parents=True)
    path = "evaluation/results/retrieval-latency-test.json"
    digest = rl.write_result(path, {"b": 1, "a": "한"})
    written = (tmp_path / path).read_bytes()
    assert json.loads(written) == {"a": "한", "b": 1}
    assert rl.hashlib.sha256(written).hexdigest() == digest
    with pytest.raises(FileExistsError):
        rl.write_result(path, {"a": 2})
    assert (tmp_path / path).read_bytes() == written
    assert not list((tmp_path / "evaluation/results").glob(".latency-*"))


def test_canonical_bytes_refuse_non_finite_values() -> None:
    with pytest.raises(ValueError):
        rl.canonical_bytes({"x": float("nan")})


class _Inner:
    def __init__(self) -> None:
        self.calls: list[list[str]] = []

    def embed_documents(self, texts):
        self.calls.append(list(texts))
        return [[float(len(t))] for t in texts]


def test_bootstrap_wrapper_delegates_one_text_at_a_time_in_order() -> None:
    inner = _Inner()
    wrapper = rl.TimedDocumentEmbedding(inner, rl.Clock("cpu"))
    vectors = wrapper.embed_documents(["a", "bb", "ccc"])
    assert vectors == [[1.0], [2.0], [3.0]]
    assert inner.calls == [["a"], ["bb"], ["ccc"]]
    assert len(wrapper.chunk_ns) == 3 and all(ns >= 0 for ns in wrapper.chunk_ns)
    with pytest.raises(rl.LatencyError):
        wrapper.embed_query("q")


def test_cpu_clock_times_without_touching_cuda() -> None:
    elapsed, value = rl.Clock("cpu").time(lambda: 42)
    assert value == 42 and elapsed >= 0


def test_resources_probe_reports_process_memory_on_cpu() -> None:
    probe = rl.Resources("cpu")
    probe.start_phase()
    snapshot = probe.snapshot()
    assert snapshot["cuda"] is None
    assert snapshot["host_rss_bytes"] > 0
    assert "host_rss_lifetime_peak_bytes" not in snapshot
    if probe.hwm_reset_supported:
        assert snapshot["host_rss_phase_peak_bytes"] >= snapshot["host_rss_bytes"]


def test_query_set_is_the_stage3_evaluable_partition() -> None:
    queries, _ = rl.load_queries("kanana-nano-2-1b-embedding")
    ids = [item_id for item_id, _ in queries]
    assert len(ids) == 12
    assert not {"gd-010", "gd-011", "gd-014"} & set(ids)
    assert ids == sorted(ids)
    assert all(text.strip() for _, text in queries)


def test_protocol_fixes_counts_before_measurement() -> None:
    assert rl.PROTOCOL["warmup_passes"] == 3
    assert rl.PROTOCOL["measured_passes"] == 20
    assert rl.PROTOCOL["k_values"] == [1, 3, 5]
    assert rl.PROTOCOL["representative_boundary"] == "retrieval"
    assert rl.PROTOCOL["owner"] is None


# ------------------------------------------------ measurement ordering contract


def test_main_collects_environment_only_after_measurement(monkeypatch) -> None:
    calls: list[str] = []
    observation = {"phase_order": ["runtime_import"], "warm_latency": {"retrieval": {"5": {
        "p50_ms": 1.0, "p95_ms": 1.0}}}, "path_fidelity": {"all_match_stage3_c0": True}}
    monkeypatch.setattr(rl, "result_destination", lambda path: calls.append("destination"))
    monkeypatch.setattr(rl, "provenance", lambda patch: calls.append("provenance") or {})
    monkeypatch.setattr(rl, "gpu_processes_snapshot", lambda: calls.append("gpu_snapshot"))
    monkeypatch.setattr(rl, "run", lambda *a, **k: calls.append("run") or observation)
    monkeypatch.setattr(rl, "environment", lambda *a: calls.append("environment") or {})
    monkeypatch.setattr(rl, "reference", lambda path: {})
    monkeypatch.setattr(rl, "write_result", lambda path, result: calls.append("write") or "0")
    code = rl.main(["--candidate", "bge-m3", "--device", "cuda",
                    "--result-path", "evaluation/results/retrieval-latency-x.json"])
    assert code == 0
    # Nothing that imports the runtime or touches CUDA in-process runs before
    # `run`, whose first phases are the cold boundaries.
    assert calls == ["destination", "provenance", "gpu_snapshot", "run", "environment", "write"]
    assert observation["phase_order"][-1] == "environment_metadata"


def test_phase_order_puts_cold_boundaries_first() -> None:
    for device, order in rl.PHASE_ORDER.items():
        assert order[0] == "runtime_import"
        assert order.index("model_load") < order.index("indexing") < order.index("warmup")
        assert order[-2:] == ("warmup", "measured")
        if device == "cuda":
            assert order[1] == "cuda_context_init"
        else:
            assert "cuda_context_init" not in order


def test_runtime_import_refuses_a_preloaded_runtime(monkeypatch) -> None:
    monkeypatch.setitem(rl.sys.modules, "torch", object())
    with pytest.raises(rl.LatencyError, match="not cold"):
        rl.measure_runtime_import()


class _FakeCuda:
    def __init__(self, initialized: bool) -> None:
        self.initialized = initialized
        self.calls: list[str] = []

    def is_initialized(self) -> bool:
        return self.initialized

    def init(self) -> None:
        self.calls.append("init")
        self.initialized = True

    def synchronize(self) -> None:
        self.calls.append("synchronize")


class _FakeTorch:
    def __init__(self, initialized: bool) -> None:
        self.cuda = _FakeCuda(initialized)


def test_cuda_init_refuses_an_already_initialized_context() -> None:
    fake = _FakeTorch(initialized=True)
    with pytest.raises(rl.LatencyError, match="not cold"):
        rl.measure_cuda_context_init(fake)
    assert fake.cuda.calls == []


def test_cuda_init_times_init_then_synchronize_from_a_cold_state() -> None:
    fake = _FakeTorch(initialized=False)
    result = rl.measure_cuda_context_init(fake)
    assert fake.cuda.calls == ["init", "synchronize"]
    assert result["elapsed_ns"] >= 0


def test_a_fresh_process_import_is_cold_and_leaves_cuda_uninitialized() -> None:
    pytest.importorskip("torch")
    code = (
        "import json, sys\n"
        "from scripts import retrieval_latency as rl\n"
        "assert 'torch' not in sys.modules\n"
        "result, torch = rl.measure_runtime_import()\n"
        "print(json.dumps({'ok': 'torch' in sys.modules,"
        " 'cuda_initialized': torch.cuda.is_initialized()}))\n"
    )
    out = subprocess.run([sys.executable, "-c", code], cwd=rl.ROOT,
                         capture_output=True, text=True, check=True).stdout
    assert json.loads(out.splitlines()[-1]) == {"ok": True, "cuda_initialized": False}


def test_published_artifacts_record_the_ordering_contract() -> None:
    artifacts = sorted(rl.RESULTS.glob("retrieval-latency-*.json"))
    for path in artifacts:
        artifact = json.loads(path.read_text())
        device = artifact["environment"]["device"]
        assert artifact["protocol"]["protocol_id"] == "retrieval-latency-v0.2"
        assert tuple(artifact["phase_order"]) == rl.PHASE_ORDER[device] + ("environment_metadata",)
        assert artifact["cold_start"]["runtime_import"]["precondition"] == "none imported"


def test_darwin_rss_is_current_bytes_without_resettable_peak(monkeypatch):
    monkeypatch.setattr(sys, "platform", "darwin")
    monkeypatch.setattr(subprocess, "check_output", lambda *a, **kw: b" 1024\n")
    probe = rl.Resources("cpu")
    snapshot = probe.snapshot()
    assert snapshot["host_rss_bytes"] == 1048576
    assert snapshot["host_rss_phase_peak_bytes"] is None
    assert not probe.hwm_reset_supported


@pytest.mark.parametrize("output", [b"", b"-1", b"10 20", subprocess.TimeoutExpired("ps", 5)])
def test_darwin_invalid_rss_fails_explicitly(monkeypatch, output):
    def read(*args, **kwargs):
        if isinstance(output, Exception):
            raise output
        return output

    monkeypatch.setattr(sys, "platform", "darwin")
    monkeypatch.setattr(subprocess, "check_output", read)
    with pytest.raises(rl.LatencyError, match="RSS"):
        rl._proc_status_bytes("VmRSS")


def test_darwin_cpu_metadata_without_procfs(monkeypatch):
    monkeypatch.setattr(sys, "platform", "darwin")
    monkeypatch.setattr(subprocess, "check_output", lambda *a, **kw: "Apple test\n")
    assert rl._cpu_model() == "Apple test"

    def unavailable(*args, **kwargs):
        raise OSError("sysctl unavailable")

    monkeypatch.setattr(subprocess, "check_output", unavailable)
    assert rl._cpu_model() is None


def test_linux_rss_and_hwm_are_distinct_kib_fields(monkeypatch):
    monkeypatch.setattr(sys, "platform", "linux")
    monkeypatch.setattr(rl.Path, "read_text", lambda path: "VmRSS: 12 kB\nVmHWM: 25 kB\n")
    assert rl._proc_status_bytes("VmRSS") == 12288
    assert rl._proc_status_bytes("VmHWM") == 25600
