"""`scripts/latency_overhead_ab.py` — the M10-L4 overhead A/B harness.

What is pinned here is the *harness*, not the service's speed:

* the request sequence is deterministic and the same for every arm of a cell;
* the schedule balances arm order and covers the design's matrix;
* the criteria in code are the numbers in `docs/proposals/m10-latency-overhead-ab-design.md`;
* the analysis computes paired deltas / noise floors / gates as the design defines them,
  fails closed (INCONCLUSIVE counts as not met), and a broken log (missing, duplicated,
  mismatched, or an OFF run that wrote a latency record) cannot pass;
* real worker processes run end to end: OFF writes no latency record, ON writes exactly
  one per request, the real `latency_report.py` accepts the ON log with `--expected-count`,
  and the responses are identical across arms.

Values in the synthetic tests are test data. Nothing below measures the service.
"""

from __future__ import annotations

import json
import logging
import math
import subprocess
import sys
from pathlib import Path

import pytest

from scripts import latency_overhead_ab as ab
from scripts import latency_report as lr

REPO = Path(__file__).resolve().parent.parent
DESIGN = ab.DESIGN_DOC.read_text("utf-8")


# ------------------------------------------------------------------ sequences


def test_sequence_is_deterministic_and_identical_across_calls() -> None:
    first = ab.build_sequence(500, ab.SEED, "sleep-c4")
    second = ab.build_sequence(500, ab.SEED, "sleep-c4")
    assert first == second
    assert ab.sequence_digest(first) == ab.sequence_digest(second)


def test_sequence_changes_with_seed_and_cell() -> None:
    base = ab.sequence_digest(ab.build_sequence(300, ab.SEED, "sleep-c4"))
    assert base != ab.sequence_digest(ab.build_sequence(300, ab.SEED + 1, "sleep-c4"))
    assert base != ab.sequence_digest(ab.build_sequence(300, ab.SEED, "cpu-c4"))


@pytest.mark.parametrize("n", [100, 1000, 2400])
def test_sequence_mix_is_exact_and_ids_are_unique(n: int) -> None:
    specs = ab.build_sequence(n, ab.SEED, "x")
    counts = {k: sum(1 for s in specs if s.kind == k) for k, _ in ab.MIX}
    assert sum(counts.values()) == n
    assert counts["reject"] == n * 4 // 100
    assert counts["followup"] == n * 18 // 100
    assert counts["replay"] == n * 8 // 100
    assert counts["first"] == n - counts["reject"] - counts["followup"] - counts["replay"]
    assert [s.index for s in specs] == list(range(n))
    turn_ids = [s.turn_id for s in specs if s.kind != "replay"]
    assert len(turn_ids) == len(set(turn_ids))


def test_replay_resends_the_earlier_turn_and_followup_adds_a_new_one() -> None:
    for spec in ab.build_sequence(400, ab.SEED, "x"):
        if spec.kind == "replay":
            assert spec.turn_id == spec.setup_turn_id and spec.query == spec.setup_query
        elif spec.kind == "followup":
            assert spec.turn_id != spec.setup_turn_id and spec.setup_query
        elif spec.kind == "reject":
            assert spec.conversation_ref and not spec.needs_conversation
            assert spec.expected_status == 404
        else:
            assert spec.setup_turn_id is None and spec.expected_status == 200


# ------------------------------------------------------------------- schedule


def test_main_schedule_covers_the_matrix_and_balances_arm_order() -> None:
    schedule = ab.build_schedule("main")
    assert len(schedule) == 8 * 3 * ab.MAIN_REPS == 144
    assert len({e["run_id"] for e in schedule}) == 144
    cells = {e["cell"] for e in schedule}
    assert cells == {f"{p}-c{c}" for p in ab.PROFILES for c in ab.CONCURRENCIES}
    for cell in cells:
        orders = {}
        for e in schedule:
            if e["cell"] == cell:
                orders.setdefault(e["block"], {})[e["position"]] = e["arm"]
        sequences = [tuple(orders[b][p] for p in (1, 2, 3)) for b in sorted(orders)]
        assert len(sequences) == ab.MAIN_REPS
        assert len(set(sequences)) == 6, "all 3! arm orders appear once"
        for position in (1, 2, 3):
            assert {a: sum(1 for s in sequences if s[position - 1] == a) for a in ab.ARMS} == {
                "off_a": 2, "off_b": 2, "on": 2,
            }, "each arm leads, middles and trails equally often"


def test_schedule_is_reproducible_and_blocks_are_contiguous() -> None:
    assert ab.build_schedule("main") == ab.build_schedule("main")
    assert ab.build_schedule("main", seed=1) != ab.build_schedule("main", seed=2)
    blocks = [e["block"] for e in ab.build_schedule("main")]
    assert blocks == sorted(blocks)


def test_sink_schedule_covers_every_sink_for_both_arms() -> None:
    schedule = ab.build_schedule("sink")
    assert len(schedule) == len(ab.SINK_CELLS) * len(ab.SINKS) * 2 * ab.SINK_REPS == 48
    assert {e["sink"] for e in schedule} == set(ab.SINKS)
    assert {e["arm"] for e in schedule} == {"off", "on"}
    assert {(e["profile"], e["concurrency"]) for e in schedule} == set(ab.SINK_CELLS)


def test_run_sizes_support_a_p95() -> None:
    for sizes in ab.REQUESTS.values():
        for n in sizes.values():
            assert n * 96 // 100 >= lr.MIN_P95_SAMPLES * 10  # 2xx population is ~96%


# ----------------------------------------------- the design document is the spec


def test_criteria_in_code_are_the_numbers_in_the_design_document() -> None:
    c = ab.CRITERIA
    assert f"Δp50 ≤ {c['g3a_p50_abs_ms']:.2f} ms" in DESIGN
    assert f"Δp95 ≤ {c['g3a_p95_abs_ms']:.2f} ms" in DESIGN
    assert f"Δ(요청당 CPU) ≤ {c['g3b_cpu_per_request_abs_ms']:.2f} ms" in DESIGN
    assert f"Δp50 ≤ {c['g3c_p50_rel_pct']:.0f}%" in DESIGN
    assert f"Δp95 ≤ {c['g3c_p95_rel_pct']:.0f}%" in DESIGN
    assert "동시성 1·4" in DESIGN and c["g3c_concurrencies"] == (1, 4)


def test_protocol_constants_are_the_numbers_in_the_design_document() -> None:
    sleep, cpu = ab.REQUESTS["sleep"], ab.REQUESTS["cpu"]
    assert "`sleep`: {1: %d, 4: %d, 16: %d, 32: %d}" % tuple(sleep[c] for c in (1, 4, 16, 32)) in DESIGN
    assert "`cpu`: {1: %d, 4: %d, 16: %d, 32: %d}" % tuple(cpu[c] for c in (1, 4, 16, 32)) in DESIGN
    assert f"{ab.WARMUP_REQUESTS}요청" in DESIGN
    assert "1, 4, 16, 32" in DESIGN and ab.CONCURRENCIES == (1, 4, 16, 32)
    assert f"셀당 {ab.MAIN_REPS}회" in DESIGN
    assert "{12, 14}" in DESIGN and ab.PINNED_CPUS == (12, 14)
    assert f"{ab.INDEX_CHUNKS}개" in DESIGN
    assert f"`time.sleep` {ab.PROFILES['sleep']['embedding_delay_ms']:.0f} ms" in DESIGN
    assert f"`time.sleep` {ab.PROFILES['sleep']['llm_delay_ms']:.0f} ms" in DESIGN
    for kind, share in ab.MIX:
        assert f"| {share}% |" in DESIGN
    assert f"{ab.QUIET_BUSY_MAX * 100:.0f}% 이하" in DESIGN


def test_saturation_cells_are_the_ones_the_design_names() -> None:
    assert ab.is_saturation_cell("sleep", 16) and ab.is_saturation_cell("sleep", 32)
    assert ab.is_saturation_cell("cpu", 4) and ab.is_saturation_cell("cpu", 16)
    assert not ab.is_saturation_cell("sleep", 1) and not ab.is_saturation_cell("sleep", 4)
    assert not ab.is_saturation_cell("cpu", 1)


# ---------------------------------------------------------------- statistics


def test_summarize_uses_the_report_tools_nearest_rank() -> None:
    values = [float(v) for v in range(1, 101)]
    s = ab.summarize(values)
    assert (s["n"], s["p50"], s["p95"], s["max"]) == (100, 50.0, 95.0, 100.0)
    assert s["p95"] == lr.summarize(values)["p95"] and s["p50"] == lr.summarize(values)["p50"]
    assert ab.summarize(values[:19])["p95"] is None  # fewer than 20 samples: no p95
    assert ab.summarize([])["n"] == 0


def test_normalized_response_ignores_ids_that_differ_by_design() -> None:
    body_a = json.dumps({"conversation_id": "conv_aaa", "answer": "A", "citations": []}).encode()
    body_b = json.dumps({"conversation_id": "conv_bbb", "answer": "A", "citations": []}).encode()
    assert ab.normalize_response(200, body_a, {"conv_aaa": 3}) == ab.normalize_response(
        200, body_b, {"conv_bbb": 3}
    )
    err_a = json.dumps({"error": {"code": "X", "request_id": "r1"}}).encode()
    err_b = json.dumps({"error": {"code": "X", "request_id": "r2"}}).encode()
    assert ab.normalize_response(404, err_a, {}) == ab.normalize_response(404, err_b, {})


def test_normalized_response_detects_real_differences() -> None:
    base = json.dumps({"conversation_id": "c", "answer": "A"}).encode()
    changed = json.dumps({"conversation_id": "c", "answer": "B"}).encode()
    assert ab.normalize_response(200, base, {"c": 1}) != ab.normalize_response(200, changed, {"c": 1})
    assert ab.normalize_response(200, base, {"c": 1}) != ab.normalize_response(500, base, {"c": 1})
    # a different slot is a different conversation
    assert ab.normalize_response(200, base, {"c": 1}) != ab.normalize_response(200, base, {"c": 2})
    assert isinstance(ab.normalize_response(200, b"not json", {}), str)


# ------------------------------------------------------------- the log joiner


def _log(path: Path, lines: list[dict]) -> Path:
    path.write_text("".join(json.dumps(line, ensure_ascii=False) + "\n" for line in lines), "utf-8")
    return path


def _specs(kinds: list[str]) -> list[ab.RequestSpec]:
    return [ab.RequestSpec(i, k, "질문", f"turn_{i}") for i, k in enumerate(kinds)]


def _good_lines(n: int) -> tuple[list[dict], list[tuple]]:
    lines, rows = [], []
    for i in range(n):
        rid = f"rid{i}"
        rows.append((0.005, 200, rid, b"{}"))
        lines.append({"logger": "dask.api.request", "message": "request completed", "request_id": rid,
                      "http_path": ab.CHAT_PATH, "http_status": 200, "duration_ms": 1.5})
        lines.append({"logger": "dask.latency", "message": "chat latency", "request_id": rid,
                      "http_status": 200, "e2e_ms": 1.5, "chat_outcome": "GROUNDED_ANSWER",
                      "retrieval_ms": 0.2, "sufficiency_ms": 0.1, "generation_ms": 0.3})
    return lines, rows


def test_inspect_log_accepts_a_complete_on_log(tmp_path: Path) -> None:
    lines, rows = _good_lines(4)
    out = ab.inspect_log(_log(tmp_path / "l", lines), rows, _specs(["first"] * 4), True)
    assert out["chat_latency_records"] == 4 and out["request_completed_chat"] == 4
    assert out["latency_missing"] == out["latency_duplicate"] == out["e2e_duration_mismatch"] == 0
    assert out["server_e2e_ms"]["n"] == 4 and out["stage_coverage_ok"] is True


@pytest.mark.parametrize(
    "mutate,field",
    [
        (lambda ls: [x for x in ls if not (x["message"] == "chat latency" and x["request_id"] == "rid1")],
         "latency_missing"),
        (lambda ls: ls + [x for x in ls if x["message"] == "chat latency"][:1], "latency_duplicate"),
        (lambda ls: [dict(x, e2e_ms=9.9) if x["message"] == "chat latency" else x for x in ls],
         "e2e_duration_mismatch"),
        (lambda ls: [x for x in ls if x["message"] != "request completed"], "completed_missing"),
        (lambda ls: [dict(x, http_status=500) if x["message"] == "chat latency" else x for x in ls],
         "latency_status_mismatch"),
        (lambda ls: ls + [{"logger": "dask.latency", "message": "chat latency", "request_id": "ghost",
                           "http_status": 200, "e2e_ms": 1.0}], "latency_unmatched"),
    ],
)
def test_inspect_log_reports_each_kind_of_log_defect(tmp_path: Path, mutate, field: str) -> None:
    lines, rows = _good_lines(3)
    out = ab.inspect_log(_log(tmp_path / "l", mutate(lines)), rows, _specs(["first"] * 3), True)
    assert out[field] > 0


def test_inspect_log_sees_the_user_text_canary(tmp_path: Path) -> None:
    lines, rows = _good_lines(1)
    lines.append({"logger": "x", "message": "leak", "request_id": "r", "q": ab.QUERIES[0]})
    out = ab.inspect_log(_log(tmp_path / "l", lines), rows, _specs(["first"]), True)
    assert out["text_canary_hits"] == 1


def test_inspect_log_flags_missing_stage_fields(tmp_path: Path) -> None:
    lines, rows = _good_lines(2)
    # a follow-up must carry contextualize_ms; these records do not
    out = ab.inspect_log(_log(tmp_path / "l", lines), rows, _specs(["followup", "first"]), True)
    assert out["stage_coverage_ok"] is False


def test_inspect_log_off_arm_counts_latency_lines(tmp_path: Path) -> None:
    lines, rows = _good_lines(2)
    off_only = [x for x in lines if x["message"] != "chat latency"]
    clean = ab.inspect_log(_log(tmp_path / "a", off_only), rows, _specs(["first"] * 2), False)
    assert clean["dask_latency_logger_lines"] == clean["chat_latency_records"] == 0
    dirty = ab.inspect_log(_log(tmp_path / "b", lines), rows, _specs(["first"] * 2), False)
    assert dirty["chat_latency_records"] == 2


# ----------------------------------------------------------------- the sinks


@pytest.mark.parametrize("kind", ab.SINKS)
def test_every_sink_receives_and_keeps_the_records(tmp_path: Path, kind: str) -> None:
    root = logging.getLogger()
    saved = list(root.handlers)
    sink = ab.Sink(kind, tmp_path / f"{kind}.log")
    try:
        sink.install()
        for i in range(5):
            logging.getLogger("dask.test").warning("line %d", i)
    finally:
        sink.close()
        root.handlers[:] = saved
    if kind == "null":
        assert not (tmp_path / "null.log").exists() and not sink.counts_lines
    else:
        lines = (tmp_path / f"{kind}.log").read_text("utf-8").splitlines()
        assert [json.loads(x)["message"] for x in lines] == [f"line {i}" for i in range(5)]


def test_unknown_sink_is_refused(tmp_path: Path) -> None:
    with pytest.raises(ValueError):
        ab.Sink("journald", tmp_path / "x")


def test_outbound_connections_are_blocked_in_a_worker_process() -> None:
    code = (
        "import socket\n"
        "from scripts.latency_overhead_ab import block_network\n"
        "block_network()\n"
        "s = socket.socket()\n"
        "try:\n"
        "    s.connect(('127.0.0.1', 9))\n"
        "except OSError as e:\n"
        "    print('blocked', e)\n"
        "else:\n"
        "    print('CONNECTED')\n"
    )
    out = subprocess.run([sys.executable, "-c", code], cwd=REPO, capture_output=True, text=True)
    assert out.stdout.startswith("blocked"), out.stdout + out.stderr


# ------------------------------------------------------------------- analysis


def _integrity(arm_on: bool, n: int, **override) -> dict:
    base = {
        "log_lines": n * 4, "non_json_lines": 0,
        "dask_latency_logger_lines": n if arm_on else 0,
        "chat_latency_records": n if arm_on else 0,
        "request_completed_chat": n, "completed_missing": 0, "completed_duplicate": 0,
        "completed_status_mismatch": 0, "text_canary_hits": 0,
        "server_duration_ms": {"n": n, "mean": 1.0, "p50": 1.0, "p95": 2.0, "max": 3.0},
        "server_e2e_ms": {"n": n, "mean": 1.0, "p50": 1.0, "p95": 2.0, "max": 3.0} if arm_on else None,
        "client_minus_server_ms": {"n": n, "mean": 0.1, "p50": 0.1, "p95": 0.2, "max": 0.3},
    }
    if arm_on:
        base.update(latency_missing=0, latency_duplicate=0, latency_unmatched=0,
                    e2e_duration_mismatch=0, latency_status_mismatch=0, stage_coverage_ok=True)
    base.update(override)
    return base


def synth(profile, conc, block, arm, *, p50, p95=None, cpu=1.0, rps=500.0, digest="d",
          integrity=None, cli=None, n=1000, exit_code=0, noisy=False) -> dict:
    on = arm == "on"
    cell = f"{profile}-c{conc}"
    record = {
        "entry": {"run_id": f"main-b{block}-{cell}-{arm}", "matrix": "main", "block": block,
                  "cell": cell, "profile": profile, "concurrency": conc, "sink": "file",
                  "arm": arm, "arm_label": arm, "position": 1, "n": n},
        "worker_exit_code": exit_code,
        "quiet_start": {"busy_fraction": 0.5 if noisy else 0.0, "waited_s": 0.0, "noisy_start": noisy},
    }
    if exit_code == 0:
        record["result"] = {
            "client_ms_2xx": {"n": n, "mean": p50, "p50": p50, "p95": p95 or p50 * 1.5, "max": p50 * 3},
            "throughput_rps": rps, "cpu_per_request_ms": cpu, "unexpected_status": 0,
            "error_rate": 0.0, "responses_sha256": digest, "sequence_sha256": "seq",
            "integrity": integrity if integrity is not None else _integrity(on, n),
            "log_sha256": "0" * 64, "log_bytes": 1, "maxrss_kb": 1, "status_counts": {"200": n},
            "loadavg_before_after": [[0, 0, 0], [0, 0, 0]],
        }
        if on:
            record["report_cli"] = cli or {
                "exit_code": 0, "valid": n, "invalid": 0, "duplicated_ids": 0,
                "log_loss_verified": True, "passed": True,
                "expected_count": {"status": "pass"}, "stage_sum_violations": 0,
            }
    return record


def full_matrix(*, on_p50_delta=0.1, on_cpu_delta=0.05, off_noise=0.0, base_p50=10.0,
                tweak=None) -> list[dict]:
    runs = []
    for profile in ab.PROFILES:
        for conc in ab.CONCURRENCIES:
            for block in range(1, ab.MAIN_REPS + 1):
                runs.append(synth(profile, conc, block, "off_a", p50=base_p50, cpu=1.0))
                runs.append(synth(profile, conc, block, "off_b", p50=base_p50 + off_noise, cpu=1.0 + off_noise))
                runs.append(synth(profile, conc, block, "on", p50=base_p50 + on_p50_delta,
                                  cpu=1.0 + on_cpu_delta))
    if tweak:
        tweak(runs)
    return runs


def rows_of(result: dict, gate: str, cell: str) -> dict:
    (row,) = [r for r in result["gates"]["performance_gates"] if r["gate"] == gate and r["cell"] == cell]
    return row


def test_a_clean_matrix_passes_every_gate() -> None:
    result = ab.analyze_runs(full_matrix())
    assert result["gates"]["verdict"] == "PASS", result["gates"]["performance_gates"]
    assert result["integrity"]["problems"] == []
    # G3a at c=1 for both profiles (2 gates each), G3b everywhere, G3c for sleep c in {1, 4}
    names = [r["gate"] for r in result["gates"]["performance_gates"]]
    assert names.count("G3a p50 abs") == 2 and names.count("G3a p95 abs") == 2
    assert names.count("G3b cpu/request abs") == 8
    assert names.count("G3c p50 rel %") == 2 and names.count("G3c p95 rel %") == 2


def test_paired_delta_and_noise_floor_are_computed_per_block() -> None:
    runs = []
    for block, (a, b, on) in enumerate([(10.0, 10.2, 10.5), (10.0, 10.0, 10.3), (10.0, 10.4, 10.6)], 1):
        runs += [synth("sleep", 1, block, "off_a", p50=a), synth("sleep", 1, block, "off_b", p50=b),
                 synth("sleep", 1, block, "on", p50=on)]
    stat = ab.analyze_runs(runs)["cells"]["sleep-c1"]["stats"]["client_p50"]
    # Δ per block = ON − mean(OFF): 0.4, 0.3, 0.4 ; noise = |A−B|: 0.2, 0.0, 0.4
    assert stat["delta_median"] == pytest.approx(0.4)
    assert (stat["delta_min"], stat["delta_max"]) == (pytest.approx(0.3), pytest.approx(0.4))
    assert stat["noise_median"] == pytest.approx(0.2)
    # relative Δ per block: 3.96 %, 3.00 %, 3.92 % -> the median is the third block's
    assert stat["delta_rel_pct_median"] == pytest.approx(0.4 / 10.2 * 100, rel=1e-6)
    assert stat["indistinguishable_from_noise"] is False


def test_a_difference_below_the_noise_floor_is_reported_as_indistinguishable() -> None:
    runs = full_matrix(on_p50_delta=0.05, off_noise=0.2)
    stat = ab.analyze_runs(runs)["cells"]["sleep-c1"]["stats"]["client_p50"]
    assert stat["indistinguishable_from_noise"] is True


def test_a_point_estimate_over_the_limit_fails() -> None:
    result = ab.analyze_runs(full_matrix(on_p50_delta=0.45))
    assert rows_of(result, "G3a p50 abs", "sleep-c1")["status"] == "FAIL"
    assert result["gates"]["verdict"] == "FAIL"


def test_cpu_per_request_over_the_limit_fails() -> None:
    result = ab.analyze_runs(full_matrix(on_cpu_delta=0.5))
    assert rows_of(result, "G3b cpu/request abs", "cpu-c32")["status"] == "FAIL"
    assert result["gates"]["verdict"] == "FAIL"


def test_relative_gate_uses_percent_of_off() -> None:
    result = ab.analyze_runs(full_matrix(on_p50_delta=0.6))  # 6% of 10.0 > 5%, also > 0.30 ms
    assert rows_of(result, "G3c p50 rel %", "sleep-c4")["status"] == "FAIL"


def test_noise_larger_than_the_limit_is_inconclusive_not_a_pass() -> None:
    result = ab.analyze_runs(full_matrix(on_p50_delta=0.0, off_noise=0.8))
    row = rows_of(result, "G3a p50 abs", "sleep-c1")
    assert row["status"] == "INCONCLUSIVE" and row["noise"] > row["limit"]
    assert result["gates"]["verdict"] == "INCONCLUSIVE"


def test_fail_outranks_inconclusive() -> None:
    def tweak(runs: list[dict]) -> None:
        # a noisy OFF-B in one cell makes its latency gates inconclusive ...
        for r in runs:
            if r["entry"]["cell"] == "sleep-c1" and r["entry"]["arm"] == "off_b":
                r["result"]["client_ms_2xx"]["p50"] += 0.8

    result = ab.analyze_runs(full_matrix(on_cpu_delta=0.9, on_p50_delta=0.0, tweak=tweak))
    statuses = {r["status"] for r in result["gates"]["performance_gates"]}
    # ... and a clean CPU gate over its limit fails; the verdict is the worse of the two
    assert {"INCONCLUSIVE", "FAIL"} <= statuses
    assert result["gates"]["verdict"] == "FAIL"


def test_saturation_cells_are_reported_but_never_gated_on_latency() -> None:
    result = ab.analyze_runs(full_matrix(on_p50_delta=3.0))
    gated = {(r["cell"], r["gate"]) for r in result["gates"]["performance_gates"]}
    assert ("sleep-c16", "G3a p50 abs") not in gated and ("sleep-c32", "G3c p50 rel %") not in gated
    assert ("cpu-c4", "G3c p50 rel %") not in gated
    assert result["cells"]["sleep-c32"]["saturation_cell"] is True
    assert result["cells"]["sleep-c32"]["stats"]["client_p50"]["delta_median"] == pytest.approx(3.0)


def test_throughput_ratio_and_implied_service_time_are_reported() -> None:
    runs = []
    for block in range(1, 4):
        runs += [synth("cpu", 32, block, "off_a", p50=1, rps=1000.0), synth("cpu", 32, block, "off_b", p50=1, rps=1000.0),
                 synth("cpu", 32, block, "on", p50=1, rps=800.0)]
    cell = ab.analyze_runs(runs)["cells"]["cpu-c32"]
    assert cell["throughput_ratio_median"] == pytest.approx(0.8)
    assert cell["implied_service_delta_ms_median"] == pytest.approx(1000 / 800 - 1000 / 1000)


def test_a_log_defect_in_any_on_run_breaks_g2() -> None:
    def tweak(runs: list[dict]) -> None:
        on = next(r for r in runs if r["entry"]["arm"] == "on")
        on["result"]["integrity"]["latency_missing"] = 1

    result = ab.analyze_runs(full_matrix(tweak=tweak))
    assert result["integrity"]["g2_ok"] is False and result["gates"]["verdict"] == "FAIL"


@pytest.mark.parametrize(
    "patch",
    [
        {"valid": 999},
        {"invalid": 1},
        {"duplicated_ids": 1},
        {"exit_code": 1},
        {"log_loss_verified": False},
    ],
)
def test_the_report_cli_result_gates_each_on_run(patch: dict) -> None:
    def tweak(runs: list[dict]) -> None:
        on = next(r for r in runs if r["entry"]["arm"] == "on")
        on["report_cli"].update(patch)

    assert ab.analyze_runs(full_matrix(tweak=tweak))["integrity"]["g2_ok"] is False


def test_an_off_run_that_wrote_a_latency_record_breaks_g2() -> None:
    def tweak(runs: list[dict]) -> None:
        off = next(r for r in runs if r["entry"]["arm"] == "off_a")
        off["result"]["integrity"]["chat_latency_records"] = 1

    assert ab.analyze_runs(full_matrix(tweak=tweak))["integrity"]["g2_ok"] is False


def test_different_responses_between_arms_break_g1() -> None:
    def tweak(runs: list[dict]) -> None:
        on = next(r for r in runs if r["entry"]["arm"] == "on")
        on["result"]["responses_sha256"] = "different"

    result = ab.analyze_runs(full_matrix(tweak=tweak))
    assert result["integrity"]["g1_ok"] is False and result["gates"]["verdict"] == "FAIL"


def test_an_unexpected_status_or_error_rate_breaks_g1() -> None:
    def tweak(runs: list[dict]) -> None:
        runs[0]["result"]["unexpected_status"] = 2
        runs[0]["result"]["error_rate"] = 0.002

    assert ab.analyze_runs(full_matrix(tweak=tweak))["integrity"]["g1_ok"] is False


def test_a_failed_worker_is_listed_and_not_averaged_in() -> None:
    runs = full_matrix()
    runs[0] = synth("cpu", 1, 1, "off_a", p50=1, exit_code=3)
    result = ab.analyze_runs(runs)
    assert result["failed_runs"] == [runs[0]["entry"]["run_id"]]
    assert result["cells"]["cpu-c1"]["blocks_complete"] == ab.MAIN_REPS - 1


def test_a_cell_without_paired_blocks_is_inconclusive() -> None:
    runs = [synth("sleep", 1, 1, "on", p50=10.0), synth("sleep", 1, 1, "off_a", p50=10.0)]
    result = ab.analyze_runs(runs)
    assert result["gates"]["verdict"] in ("INCONCLUSIVE", "FAIL")
    assert result["gates"]["verdict"] != "PASS"


def test_noisy_start_runs_are_listed() -> None:
    runs = full_matrix()
    runs[1] = synth("cpu", 1, 1, "off_b", p50=10.0, noisy=True)
    assert ab.analyze_runs(runs)["cells"]["cpu-c1"]["noisy_start_runs"] == [runs[1]["entry"]["run_id"]]


# --------------------------------------------------------------------- report


def test_analyze_command_writes_valid_json_and_markdown(tmp_path: Path) -> None:
    (tmp_path / "runs").mkdir()
    for run in full_matrix():
        (tmp_path / "runs" / f"{run['entry']['run_id']}.json").write_text(json.dumps(run))
    (tmp_path / "environment-main.json").write_text(json.dumps({"python": "test"}))
    notes = tmp_path / "notes.md"
    notes.write_text("## 9. 해석\n\n테스트 메모\n", "utf-8")
    code = ab.main(["analyze", "--in", str(tmp_path), "--json", str(tmp_path / "r.json"),
                    "--markdown", str(tmp_path / "r.md"), "--notes", str(notes)])
    assert code == 0
    document = json.loads((tmp_path / "r.json").read_text())  # strict JSON: allow_nan=False wrote it
    assert document["analysis"]["gates"]["verdict"] == "PASS"
    assert "실사용자 환경의 지연이 아니다" in document["scope_note"] or "Not a measurement" in document["scope_note"]
    markdown = (tmp_path / "r.md").read_text("utf-8")
    assert "판정: **PASS**" in markdown and "테스트 메모" in markdown
    assert "journald가 아니다" in markdown and "클라이언트 E2E와 다른 지표" in markdown
    assert not any(isinstance(v, float) and not math.isfinite(v) for v in _floats(document))


def _floats(node):
    if isinstance(node, dict):
        for v in node.values():
            yield from _floats(v)
    elif isinstance(node, list):
        for v in node:
            yield from _floats(v)
    else:
        yield node


# ------------------------------------------------ hosts without the helper commands


def test_environment_collection_survives_hosts_without_ps_systemctl_or_git(monkeypatch) -> None:
    """A CI container has no `systemctl` (the run aborted there); none of these may be required."""
    real_run = subprocess.run

    def missing(command, *args, **kwargs):
        if command[0] in ("ps", "systemctl", "git"):
            raise FileNotFoundError(2, "No such file or directory", command[0])
        return real_run(command, *args, **kwargs)

    monkeypatch.setattr(subprocess, "run", missing)
    environment = ab.collect_environment(())
    assert environment["dask_service_active"] is None
    assert environment["top_processes"] == []
    assert environment["git_head"] is None
    assert environment["design_sha256"] and environment["python"]


# ----------------------------------------------- real worker processes, end to end


def _run_cli(tmp_path: Path, *extra: str) -> list[dict]:
    done = subprocess.run(
        [sys.executable, "-m", "scripts.latency_overhead_ab", "run", "--out", str(tmp_path),
         "--cooldown", "0", "--cpus", *extra],
        cwd=REPO, capture_output=True, text=True, timeout=300,
    )
    assert done.returncode == 0, done.stdout + done.stderr
    return [json.loads(p.read_text()) for p in sorted((tmp_path / "runs").glob("*.json"))]


def test_workers_run_end_to_end_off_writes_no_latency_record_on_writes_one_per_request(
    tmp_path: Path,
) -> None:
    # The first three entries of the schedule are the three arms of one cell. No `--cpus` value
    # means "do not pin": the test host's cores are not the benchmark host's.
    records = _run_cli(tmp_path, "--matrix", "main", "--limit", "3", "--n", "80")
    assert len(records) == 3
    by_arm = {r["entry"]["arm"]: r for r in records}
    assert set(by_arm) == set(ab.ARMS)
    n = 80
    for arm in ("off_a", "off_b"):
        integrity = by_arm[arm]["result"]["integrity"]
        assert integrity["dask_latency_logger_lines"] == 0 and integrity["chat_latency_records"] == 0
        assert integrity["request_completed_chat"] == n
        assert "report_cli" not in by_arm[arm]
    on = by_arm["on"]
    integrity = on["result"]["integrity"]
    assert integrity["chat_latency_records"] == n and integrity["request_completed_chat"] == n
    assert integrity["latency_missing"] == integrity["latency_duplicate"] == 0
    assert integrity["e2e_duration_mismatch"] == 0 and integrity["stage_coverage_ok"] is True
    assert integrity["text_canary_hits"] == 0
    assert on["report_cli"]["exit_code"] == 0 and on["report_cli"]["valid"] == n
    assert on["report_cli"]["expected_count"]["status"] == "pass"
    assert on["report_cli"]["log_loss_verified"] is True
    # identical sequence and identical responses in every arm; no unexpected status
    assert len({r["result"]["responses_sha256"] for r in records}) == 1
    assert len({r["result"]["sequence_sha256"] for r in records}) == 1
    assert all(r["result"]["unexpected_status"] == 0 for r in records)
    statuses = on["result"]["status_counts"]
    assert statuses == {"200": n - n * 4 // 100, "404": n * 4 // 100}
    # and the analysis accepts what the workers wrote
    analysis = ab.analyze_runs(ab.load_runs(tmp_path))
    assert analysis["integrity"]["problems"] == []


def test_a_sink_matrix_slice_runs_with_every_sink_kind(tmp_path: Path) -> None:
    records = _run_cli(tmp_path, "--matrix", "sink", "--limit", "16", "--n", "40")
    assert {r["entry"]["sink"] for r in records} == set(ab.SINKS)
    assert all(r["worker_exit_code"] == 0 for r in records)
    for r in records:
        integrity = r["result"]["integrity"]
        if r["entry"]["sink"] == "null":
            assert integrity is None
        elif r["entry"]["arm"] == "on":
            assert integrity["chat_latency_records"] == 40, r["entry"]["run_id"]
            assert r["report_cli"]["exit_code"] == 0
        else:
            assert integrity["chat_latency_records"] == 0
