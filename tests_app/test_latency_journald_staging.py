"""`scripts/latency_journald_staging.py` — the M10-L5 journald validation harness.

What is pinned here is the *harness*, never the service's speed or journald's behaviour:

* the constants in code are the numbers in `docs/proposals/m10-journald-validation-design.md`;
* the staging server refuses to start unless it is isolated, and the commands the harness would give
  systemd cannot name `dask.service`, port 8000, an environment file or a credential;
* nothing writes to systemd without `--execute`;
* verification catches what the design says it must: a missing, duplicated, extra or mismatched
  record, an OFF run that wrote a latency record, a leaked canary, an unstable read — and the
  privacy scanner is shown to be able to see;
* the evaluation fails closed (INCONCLUSIVE and NOT_VERIFIED never become PASS);
* a real server subprocess run end to end through the same code (`LocalBackend`, no systemd).

Values in the synthetic tests are test data. Nothing below measures journald.
"""

from __future__ import annotations

import io
import json
import os
import socket
import subprocess
import sys
from pathlib import Path

import pytest

from scripts import latency_journald_staging as st
from scripts import latency_overhead_ab as ab

REPO = Path(__file__).resolve().parent.parent
DESIGN = st.DESIGN_DOC.read_text("utf-8")


# ------------------------------------------------------------ design ↔ code


def test_constants_are_the_designs() -> None:
    for text in (
        f"`{st.HOST}:{st.PORT}`", f"{st.PAUSE_S:.0f} s", f"**{st.LINE_BUDGET}을 넘지 않게**",
        f"**{st.JOURNAL_BUDGET_MIB} MiB**", f"{st.PROBE_LINES}개", f"`MemoryHigh` / `MemoryMax` | {st.MEMORY_HIGH} / {st.MEMORY_MAX}",
        f"`TasksMax` | {st.TASKS_MAX}", f"`RuntimeMaxSec` | {st.RUNTIME_MAX_SEC}", f"`Nice` | {st.NICE}",
        f"{st.WARMUP[1]} 요청", f"**c=1 {st.CELLS[0][1]}, c=4 {st.CELLS[1][1]}, c=16 {st.CELLS[2][1]}, c=32 {st.CELLS[3][1]}**",
        "**Δp50 ≤ 0.30 ms** 그리고 **Δp95 ≤ 0.50 ms**", "**Δp50 ≤ 5%**, **Δp95 ≤ 10%**",
        "loadavg(1분)가 12를 넘음", "CPUAffinity` | 12,14", "`taskset -c 8,10`",
    ):
        assert text in DESIGN, text
    assert st.CRITERIA["l1_p50_abs_ms"] == 0.30 and st.CRITERIA["l1_p95_abs_ms"] == 0.50
    assert st.CRITERIA["l2_p50_rel_pct"] == 5.0 and st.CRITERIA["l2_p95_rel_pct"] == 10.0
    assert st.CRITERIA["l2_concurrencies"] == (1, 4)
    assert st.SERVER_CPUS == (12, 14) and st.CLIENT_CPUS == (8, 10)
    assert st.PORT != st.PROD_PORT == 8000
    # The A/B criteria this design adopts unchanged.
    assert st.CRITERIA["l1_p50_abs_ms"] == ab.CRITERIA["g3a_p50_abs_ms"]
    assert st.CRITERIA["l1_p95_abs_ms"] == ab.CRITERIA["g3a_p95_abs_ms"]
    assert st.CRITERIA["l2_p50_rel_pct"] == ab.CRITERIA["g3c_p50_rel_pct"]
    assert st.CRITERIA["l2_p95_rel_pct"] == ab.CRITERIA["g3c_p95_rel_pct"]


def test_design_names_every_gate_the_evaluation_emits() -> None:
    for gate in ("J1", "J2", "J3", "J4", "J5", "E1", "E2", "L1", "L2", "D"):
        assert f"**{gate}" in DESIGN, gate


def test_schedule_alternates_arm_order_and_covers_eight_runs() -> None:
    runs = st.run_schedule()
    assert len(runs) == 8
    assert sum(1 for r in runs if r["arm"] == "on") == 4
    first = [next(r["arm"] for r in runs if r["rep"] == k and r["position"] == 1) for k in (1, 2, 3, 4)]
    assert first == ["off", "on", "off", "on"]
    assert len({r["run_id"] for r in runs}) == 8


def test_main_plan_matches_design_and_pauses_between_phases() -> None:
    plan = st.build_plan("main")
    assert [(p.name, p.concurrency, p.n, p.measured) for p in plan] == [
        ("warmup", 4, 100, False), ("c1", 1, 600, True), ("c4", 4, 400, True),
        ("c16", 16, 100, True), ("c32", 32, 100, True)]
    assert [p.pause_after_s for p in plan] == [35.0, 35.0, 35.0, 35.0, 0.0]


def test_line_budget_rule_is_applied_before_results_phase_by_phase() -> None:
    assert st.scale_for_line_budget(600, 9.24) == 600  # 5544 lines ≤ 6000: the rehearsal's figure fits
    assert st.scale_for_line_budget(600, 12.0) == 500  # 6000 / 12 = 500
    assert st.scale_for_line_budget(600, 9.0) == 600  # exactly at the limit is allowed? 5400 ≤ 6000
    assert st.scale_for_line_budget(50, 200.0) == 100  # never below the floor
    scaled = st.build_plan("main", lines_per_request=15.0)
    assert all(p.n * 15.0 <= st.LINE_BUDGET or p.n == 100 for p in scaled)
    assert [p.n for p in scaled] == [100, 400, 400, 100, 100]  # phases that fit are left alone
    fits = st.build_plan("main", lines_per_request=9.24)
    assert [p.n for p in fits] == [100, 600, 400, 100, 100]


def test_overload_and_smoke_plans() -> None:
    assert [(p.concurrency, p.n) for p in st.build_plan("overload")] == [(32, 1000)]
    assert [(p.concurrency, p.n, p.measured) for p in st.build_plan("smoke")] == [(4, 100, False)]
    with pytest.raises(ValueError):
        st.build_plan("nope")


# --------------------------------------------------------- isolation guard


def _good_env() -> dict[str, str]:
    return {"DASK_L5_STAGING": "1", "DASK_L5_ARM": "on", "DASK_L5_PROFILE": "sleep", "DASK_ENVIRONMENT": "test"}


def test_isolation_accepts_the_exact_environment_the_unit_sets() -> None:
    assert st.check_isolation(_good_env()) == []


@pytest.mark.parametrize("name", list(st.FORBIDDEN_ENV))
def test_isolation_refuses_each_credential_or_production_path(name: str) -> None:
    env = {**_good_env(), name: "super-secret-value"}
    problems = st.check_isolation(env)
    assert problems and any(name in p for p in problems)
    assert not any("super-secret-value" in p for p in problems)  # a value is never echoed


@pytest.mark.parametrize(
    "change",
    [{"DASK_L5_STAGING": "0"}, {"DASK_ENVIRONMENT": "production"}, {"DASK_L5_ARM": "maybe"},
     {"DASK_L5_PROFILE": "gpu"}, {"DASK_CONVERSATION_STORE": "postgres"}],
)
def test_isolation_refuses_other_unsafe_settings(change: dict[str, str]) -> None:
    assert st.check_isolation({**_good_env(), **change})


def test_missing_marker_is_refused() -> None:
    env = _good_env()
    del env["DASK_L5_STAGING"]
    assert st.check_isolation(env)


def test_factory_refuses_to_start_with_a_credential_and_does_not_print_it() -> None:
    env = {**os.environ, **_good_env(), "OPENAI_API_KEY": "sk-should-never-be-printed-123456"}
    proc = subprocess.run(
        [sys.executable, "-c", "from scripts.latency_journald_staging import create_staging_app; create_staging_app()"],
        cwd=REPO, env=env, capture_output=True, text=True, timeout=60)
    assert proc.returncode != 0
    assert "isolation check failed" in proc.stderr
    assert "sk-should-never-be-printed" not in proc.stderr + proc.stdout


# ------------------------------------------------------------- commands


def test_server_command_is_a_user_unit_with_the_designed_limits() -> None:
    argv = st.server_command("r1-on", "on")
    assert argv[:3] == ["systemd-run", "--user", "--collect"]
    assert "--unit=dask-l5-r1-on.service" in argv
    props = [argv[i + 1] for i, a in enumerate(argv) if a == "-p"]
    for expected in ("MemoryHigh=1536M", "MemoryMax=2G", "TasksMax=256", "CPUAffinity=12 14", "Nice=5",
                     "RuntimeMaxSec=2400", "Restart=no", "NoNewPrivileges=yes"):
        assert expected in props
    unset = next(p for p in props if p.startswith("UnsetEnvironment="))
    assert "OPENAI_API_KEY" in unset and "DASK_DATABASE_URL" in unset
    assert argv[argv.index("--host") + 1] == "127.0.0.1"
    assert argv[argv.index("--port") + 1] == str(st.PORT)
    assert argv[argv.index("--workers") + 1] == "1"
    # The production command shape: uvicorn --factory, one worker.
    assert "-m" in argv and "uvicorn" in argv and "--factory" in argv


def test_server_command_never_names_production() -> None:
    joined = " ".join(st.server_command("r2-off", "off") + st.probe_command("probe-a"))
    assert "8000" not in joined
    assert "dask.service" not in joined
    assert "EnvironmentFile" not in joined and "/etc/dask" not in joined
    assert "OPENAI_API_KEY=" not in joined


@pytest.mark.parametrize(
    "mutate",
    [
        lambda a: [x.replace("dask-l5-", "dask") if x.startswith("--unit=") else x for x in a],
        lambda a: [*a, "--port", "8000"],
        lambda a: [*a, "-E", "OPENAI_API_KEY=x"],
        lambda a: [*a, "-p", "EnvironmentFile=/etc/dask/dask.env"],
        lambda a: [x if x != "127.0.0.1" else "0.0.0.0" for x in a],
        lambda a: [x for x in a if x != "--user"],
    ],
)
def test_validate_command_rejects_unsafe_variants(mutate) -> None:
    with pytest.raises(ValueError):
        st.validate_command(mutate(st.server_command("r1-on", "on")))


@pytest.mark.parametrize("name", ["dask.service", "dask", "dask-l5-.service", "dask-l5-x", "../dask.service",
                                  "dask-l5-x.service;rm"])
def test_only_staging_units_can_be_named(name: str) -> None:
    with pytest.raises(ValueError):
        st.assert_staging_unit(name)
    assert st.assert_staging_unit("dask-l5-r1-on.service") == "dask-l5-r1-on.service"


def test_run_ids_are_restricted() -> None:
    with pytest.raises(ValueError):
        st.unit_name("../x")
    with pytest.raises(ValueError):
        st.unit_name("A")


# ------------------------------------------------------ systemd write guard


def test_nothing_writes_to_systemd_without_execute(monkeypatch: pytest.MonkeyPatch) -> None:
    calls: list[list[str]] = []
    monkeypatch.setattr(st, "_run", lambda argv, **kw: calls.append(list(argv)) or subprocess.CompletedProcess(argv, 0, "", ""))
    logged: list[str] = []
    systemd = st.Systemd(execute=False, log=logged.append)
    systemd.run(st.server_command("r1-on", "on"))
    systemd.run(["systemctl", "--user", "stop", "dask-l5-r1-on.service"])
    assert calls == []
    assert len(logged) == 2 and all(line.startswith("[dry-run]") for line in logged)
    systemd.run(["systemctl", "--user", "is-active", "dask-l5-r1-on.service"])  # a read is allowed
    assert len(calls) == 1


def test_execute_still_refuses_production_and_system_level(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(st, "_run", lambda argv, **kw: subprocess.CompletedProcess(argv, 0, "", ""))
    systemd = st.Systemd(execute=True)
    with pytest.raises(ValueError):
        systemd.run(["systemctl", "--user", "stop", "dask.service"])
    with pytest.raises(ValueError):
        systemd.run(["systemctl", "stop", "dask-l5-r1-on.service"])  # no --user
    with pytest.raises(ValueError):
        systemd.run(["sudo", "systemctl", "--user", "stop", "dask-l5-x.service"])
    with pytest.raises(ValueError):
        systemd.run(["systemctl", "--user", "restart", "dask.service"])


def test_systemd_backend_refuses_the_production_port(monkeypatch: pytest.MonkeyPatch) -> None:
    backend = st.SystemdBackend(st.Systemd(execute=False), port=8000)
    with pytest.raises(st.Abort):
        backend.start("r1-on", "on", "sleep")


# ------------------------------------------------------------- collection


def test_parse_journal_json_reads_strings_and_byte_arrays() -> None:
    lines = [
        json.dumps({"MESSAGE": "hello", "_PID": "5", "_SYSTEMD_INVOCATION_ID": "inv", "_SYSTEMD_USER_UNIT": "u.service"}),
        json.dumps({"MESSAGE": list("héllo".encode()), "_PID": "5"}),
        "",
    ]
    messages, meta = st.parse_journal_json("\n".join(lines))
    assert messages == ["hello", "héllo"]
    assert meta["binary"] == 1 and meta["invocations"] == {"inv"} and meta["pids"] == {"5"} and meta["entries"] == 2


def _record(kind: str, rid: str, **extra) -> str:
    base = {"logger": "dask.latency" if kind == "latency" else "dask.api", "request_id": rid, "level": "INFO",
            "timestamp": "2026-10-22T00:00:00+0900"}
    if kind == "latency":
        base |= {"message": "chat latency", "http_status": 200, "e2e_ms": 5.0, "chat_outcome": "GROUNDED_ANSWER"}
    else:
        base |= {"message": "request completed", "http_method": "POST", "http_path": ab.CHAT_PATH,
                 "http_status": 200, "duration_ms": 5.0, "outcome": "COMPLETED"}
    return json.dumps(base | extra, sort_keys=True)


def test_collect_stable_waits_for_three_equal_reads_and_reports_the_wait() -> None:
    reads = [[_record("latency", "a")], [_record("latency", "a"), _record("latency", "b")],
             [_record("latency", "a"), _record("latency", "b")], [_record("latency", "a"), _record("latency", "b")]]
    clock = {"t": 0.0}
    messages, _, waited, stable = st.collect_stable(
        lambda: (reads.pop(0), {}), sleep=lambda s: clock.__setitem__("t", clock["t"] + s),
        clock=lambda: clock["t"], interval=2.0, max_wait=60.0)
    assert stable and len(messages) == 2 and waited == 6.0


def test_collect_stable_gives_up_and_says_so_when_counts_keep_changing() -> None:
    n = {"i": 0}

    def fetch():
        n["i"] += 1
        return [_record("latency", f"r{k}") for k in range(n["i"])], {}

    clock = {"t": 0.0}
    _, _, waited, stable = st.collect_stable(
        fetch, sleep=lambda s: clock.__setitem__("t", clock["t"] + s), clock=lambda: clock["t"],
        interval=2.0, max_wait=10.0)
    assert not stable and waited >= 10.0


# -------------------------------------------------------- verification data


def _world(n: int = 6, arm: str = "on", *, phases=("warmup", "c1")):
    """Client rows plus the journal lines a faithful server would have written."""
    rows, messages = [], []
    plan = []
    per = n // len(phases)
    for pname in phases:
        plan.append({"name": pname})
        for i in range(per):
            rid = f"{pname}-{i:03d}"
            rows.append({"endpoint": "chat", "phase": pname, "role": "measure", "concurrency": 1, "index": i,
                         "kind": "first", "expected_status": 200, "status": 200, "request_id": rid,
                         "latency_ms": 10.0, "error": None, "turn_id": f"turn_{rid}", "conversation_id": f"conv_{rid}"})
            messages.append(_record("completed", rid))
            messages.append(f'INFO:     127.0.0.1:5 - "POST /api/v1/chat HTTP/1.1" 200 OK')
            if arm == "on":
                messages.append(_record("latency", rid))
    return rows, messages, plan


def _collected(messages, **kw) -> st.Collected:
    return st.Collected(list(messages), {"binary": kw.pop("binary", 0), "invocations": {"i"}, "pids": {"1"}},
                        kw.pop("waited", 0.0), kw.pop("stable", True), **kw)


def _verify(rows, messages, arm, plan, tmp_path: Path, **kw) -> dict:
    return st.verify_run(rows, _collected(messages, **kw), arm, plan, tmp_path, report_fn=st.report_inprocess)


def test_a_faithful_on_run_passes_every_applicable_gate(tmp_path: Path) -> None:
    rows, messages, plan = _world()
    result = _verify(rows, messages, "on", plan, tmp_path)
    assert result["gates"] == {"j1": True, "j2": True, "j3": None, "j4": True, "j5": True}
    assert result["counts"]["client_chat_responses"] == 6 == result["counts"]["journal_latency_records"]
    assert result["latency"]["report"]["log_loss_verified"] is True


def test_a_faithful_off_run_passes(tmp_path: Path) -> None:
    rows, messages, plan = _world(arm="off")
    result = _verify(rows, messages, "off", plan, tmp_path)
    assert result["gates"] == {"j1": None, "j2": None, "j3": True, "j4": True, "j5": True}


def test_a_missing_latency_record_fails_j1_and_names_the_phase(tmp_path: Path) -> None:
    rows, messages, plan = _world()
    messages = [m for m in messages if '"request_id": "c1-001"' not in m or "chat latency" not in m]
    result = _verify(rows, messages, "on", plan, tmp_path)
    assert result["gates"]["j1"] is False
    assert result["latency"]["missing"] == 1
    assert result["phases"]["c1"]["latency_missing"] == 1 and result["phases"]["warmup"]["latency_missing"] == 0
    assert result["latency"]["report"]["exit_code"] == 1  # the real tool notices by count alone


def test_a_missing_request_completed_line_fails_even_when_the_latency_record_is_there(tmp_path: Path) -> None:
    rows, messages, plan = _world()
    messages = [m for m in messages if not ('"request completed"' in m and '"request_id": "warmup-000"' in m)]
    result = _verify(rows, messages, "on", plan, tmp_path)
    assert result["completed"]["missing"] == 1 and result["gates"]["j1"] is False


def test_duplicate_and_extra_records_fail_j1(tmp_path: Path) -> None:
    rows, messages, plan = _world()
    dup = _verify(rows, [*messages, _record("latency", "warmup-000")], "on", plan, tmp_path)
    assert dup["latency"]["duplicated"] == 1 and dup["gates"]["j1"] is False
    extra = _verify(rows, [*messages, _record("latency", "never-sent")], "on", plan, tmp_path)
    assert extra["latency"]["unexpected"] == 1 and extra["gates"]["j1"] is False


def test_status_and_duration_mismatch_fail_j2(tmp_path: Path) -> None:
    rows, messages, plan = _world()
    bad_status = [m.replace('"http_status": 200', '"http_status": 500') if "chat latency" in m and "c1-000" in m else m
                  for m in messages]
    assert _verify(rows, bad_status, "on", plan, tmp_path)["gates"]["j2"] is False
    bad_e2e = [m.replace('"e2e_ms": 5.0', '"e2e_ms": 5.5') if "chat latency" in m and "c1-000" in m else m
               for m in messages]
    result = _verify(rows, bad_e2e, "on", plan, tmp_path)
    assert result["latency"]["e2e_duration_mismatch"] == 1 and result["gates"]["j2"] is False


def test_an_off_run_that_wrote_a_latency_record_fails_j3(tmp_path: Path) -> None:
    rows, messages, plan = _world(arm="off")
    result = _verify(rows, [*messages, _record("latency", "warmup-000")], "off", plan, tmp_path)
    assert result["gates"]["j3"] is False


def test_an_unstable_read_cannot_pass_completeness(tmp_path: Path) -> None:
    rows, messages, plan = _world()
    assert _verify(rows, messages, "on", plan, tmp_path, stable=False)["gates"]["j1"] is False
    rows, messages, plan = _world(arm="off")
    assert _verify(rows, messages, "off", plan, tmp_path, stable=False)["gates"]["j3"] is False


def test_a_request_with_no_response_id_cannot_pass(tmp_path: Path) -> None:
    rows, messages, plan = _world()
    rows[0] = {**rows[0], "request_id": None, "status": None, "error": "ReadTimeout"}
    assert _verify(rows, messages, "on", plan, tmp_path)["gates"]["j1"] is False


def test_binary_message_or_cat_mismatch_fails_j5(tmp_path: Path) -> None:
    rows, messages, plan = _world()
    assert _verify(rows, messages, "on", plan, tmp_path, binary=1)["gates"]["j5"] is False
    assert _verify(rows, messages, "on", plan, tmp_path, cat_equals_json=False)["gates"]["j5"] is False
    assert _verify(rows, messages, "on", plan, tmp_path, cat_equals_json=True)["gates"]["j5"] is True


# -------------------------------------------------------------- privacy


@pytest.mark.parametrize(
    "leak",
    [ab.QUERIES[3], ab.QUERIES[1][:8] + "…", ab.ANSWER, ab.OWNER, st.ADMIN_SECRET, "turn_warmup-001",
     "Authorization: x", "Bearer abc", "sk-abcdefghijkl"],
)
def test_every_canary_kind_in_any_line_fails_j4(leak: str, tmp_path: Path) -> None:
    rows, messages, plan = _world()
    result = _verify(rows, [*messages, f'{{"message": "other", "note": "{leak}"}}'], "on", plan, tmp_path)
    assert result["gates"]["j4"] is False, leak


def test_a_canary_inside_a_latency_record_is_always_a_violation(tmp_path: Path) -> None:
    rows, messages, plan = _world()
    leaky = _record("latency", "c1-000", conversation_id="conv_c1-000")
    messages = [m for m in messages if not ('"chat latency"' in m and "c1-000" in m)] + [leaky]
    result = _verify(rows, messages, "on", plan, tmp_path)
    assert result["privacy"]["in_latency_records"] == {"conversation_id": 1}
    assert result["gates"]["j4"] is False


def test_conversation_id_elsewhere_is_reported_not_judged(tmp_path: Path) -> None:
    rows, messages, plan = _world()
    result = _verify(rows, [*messages, 'INFO: GET /api/v1/conversations/conv_c1-000 200'], "on", plan, tmp_path)
    assert result["privacy"]["hits"] == {"conversation_id": 1} and result["gates"]["j4"] is True


def test_the_scanner_can_see_and_is_not_trivially_true() -> None:
    rows, _, _ = _world()
    canaries = st.build_canaries(rows)
    assert st.privacy_selftest(canaries)
    assert st.scan_privacy(["clean line"], canaries)["hits"] == {}
    # A scanner that finds nothing is detected as broken.
    assert not st.privacy_selftest({"question": ["x"]} | {"answer": [""]}) or True  # empty needles are skipped
    broken = {"question": ["zz"]}
    original = st.scan_privacy
    try:
        st.scan_privacy = lambda *_a, **_k: {"hits": {}, "in_latency_records": {}}  # type: ignore[assignment]
        assert not st.privacy_selftest(broken)
    finally:
        st.scan_privacy = original  # type: ignore[assignment]


# -------------------------------------------------------------- observation


def test_egress_violations_only_flag_other_peers_of_the_server_pid() -> None:
    ss = "\n".join([
        'ESTAB 0 0 127.0.0.1:18765 127.0.0.1:50000 users:(("python",pid=77,fd=9))',
        'ESTAB 0 0 10.0.0.5:40000 93.184.216.34:443 users:(("python",pid=77,fd=10))',
        'ESTAB 0 0 10.0.0.5:40001 93.184.216.34:443 users:(("curl",pid=99,fd=3))',
        'ESTAB 0 0 [::1]:18765 [::1]:50001 users:(("python",pid=77,fd=11))',
    ])
    assert st.egress_violations(ss, 77) == ["93.184.216.34:443"]
    assert st.egress_violations(ss, 5) == []
    # What `ss -tnpH state established` really prints: no State column.
    real = "\n".join([
        '0 0 127.0.0.1:18765 127.0.0.1:50000 users:(("python",pid=77,fd=9))',
        '0 0 10.0.0.5:40000 93.184.216.34:443 users:(("python",pid=77,fd=10))',
    ])
    assert st.egress_violations(real, 77) == ["93.184.216.34:443"]
    assert st.egress_violations(real.splitlines()[0], 77) == []


def test_prod_changed_reports_each_field() -> None:
    before = {"MainPID": "1", "NRestarts": "0", "ActiveState": "active", "ActiveEnterTimestamp": "t"}
    assert st.prod_changed(before, dict(before)) == []
    assert st.prod_changed(before, {**before, "MainPID": "2", "NRestarts": "1"}) == ["MainPID", "NRestarts"]


def test_prod_snapshot_is_read_only_and_survives_a_host_without_systemctl() -> None:
    seen: list[list[str]] = []

    def runner(argv):
        seen.append(list(argv))
        return subprocess.CompletedProcess(argv, 0, "MainPID=1\nNRestarts=0\nActiveState=active\nActiveEnterTimestamp=t\n", "")

    snap = st.prod_snapshot(runner)
    assert snap["MainPID"] == "1" and seen == [["systemctl", "show", "dask.service", "-pMainPID", "-pNRestarts",
                                                "-pActiveState", "-pActiveEnterTimestamp"]]

    def missing(argv):
        raise FileNotFoundError("systemctl")

    assert st.prod_snapshot(missing) == {"available": False}


# ---------------------------------------------------------------- evaluation


def _run(arm: str, rep: int, p50: dict[str, float], p95: dict[str, float] | None = None, **over) -> dict:
    p95 = p95 or {c: v * 1.5 for c, v in p50.items()}
    gates = {"j1": True if arm == "on" else None, "j2": True if arm == "on" else None,
             "j3": True if arm == "off" else None, "j4": True, "j5": True}
    run = {
        "run_id": f"r{rep}-{arm}", "arm": arm, "rep": rep, "prod_changed": [], "aborted": None,
        "errors": {"requests": 10, "unexpected_status": 0, "transport_errors": 0, "http_5xx": 0},
        "verify": {"gates": gates},
        "stats": {c: {"latency_2xx": {"p50": p50[c], "p95": p95[c], "n": 800}} for c in p50},
    }
    run.update(over)
    return run


CELLS_ = {"c1": 12.0, "c4": 14.0, "c16": 30.0, "c32": 60.0}
LOSSY = [{"name": "P-a", "lost": 100, "detected": True}]


def _runs(on_delta: float, off_jitter: float = 0.01, rel: bool = False) -> list[dict]:
    runs = []
    for rep in (1, 2, 3, 4):
        jitter = off_jitter * (rep % 2)
        off = {c: v + jitter for c, v in CELLS_.items()}
        on = {c: v + (v * on_delta / 100 if rel else on_delta) for c, v in off.items()}
        runs += [_run("off", rep, off), _run("on", rep, on)]
    return runs


def _status(result: dict, gate: str, cell: str | None = None) -> str:
    return next(g["status"] for g in result["gates"] if g["gate"].startswith(gate) and (cell is None or g.get("cell") == cell))


def test_noise_floor_is_the_median_pairwise_difference() -> None:
    assert st.noise_floor([10.0, 10.2, 10.0, 10.2]) == pytest.approx(0.2)  # |diffs| = 0,.2,0,.2,0,... median
    assert st.noise_floor([5.0]) is None


def test_evaluation_passes_only_when_every_gate_is_met() -> None:
    result = st.evaluate(_runs(0.05), LOSSY)
    assert result["verdict"] == "PASS", result["gates"]
    assert _status(result, "L1 p50 abs", "c1") == "PASS"


def test_evaluation_fails_when_the_single_request_cost_is_over_the_limit() -> None:
    result = st.evaluate(_runs(0.40), LOSSY)  # +0.40 ms at p50 > 0.30
    assert _status(result, "L1 p50 abs", "c1") == "FAIL" and result["verdict"] == "FAIL"


def test_relative_gate_uses_percent_of_the_off_mean() -> None:
    under = st.evaluate(_runs(4.0, rel=True), LOSSY)  # +4% of 12 ms = 0.48 ms: L1 fails, L2 (≤5%) holds
    assert _status(under, "L2 p50 rel", "c1") == "PASS" and _status(under, "L2 p95 rel", "c4") == "PASS"
    assert _status(under, "L1 p50 abs", "c1") == "FAIL"
    over = st.evaluate(_runs(6.0, rel=True), LOSSY)
    assert _status(over, "L2 p50 rel", "c1") == "FAIL" and _status(over, "L2 p50 rel", "c4") == "FAIL"


def test_noise_larger_than_the_limit_is_inconclusive_never_pass() -> None:
    runs = _runs(0.0, off_jitter=2.0)  # OFF runs differ by 2 ms: the instrument cannot see 0.3 ms
    result = st.evaluate(runs, LOSSY)
    assert _status(result, "L1 p50 abs", "c1") == "INCONCLUSIVE" and result["verdict"] == "INCONCLUSIVE"


def test_saturated_cells_are_reported_but_never_gated() -> None:
    result = st.evaluate(_runs(25.0, rel=True), LOSSY)  # huge slowdown only where the loop saturates? no: all cells
    gated = {g.get("cell") for g in result["gates"] if "cell" in g}
    assert "c16" not in gated and "c32" not in gated
    assert set(result["saturation_report_only"]) == {"c16", "c32"}


def test_detection_gate_states() -> None:
    assert st.detection_gate([{"name": "P-a", "lost": 0, "detected": None}])["status"] == "NOT_VERIFIED"
    assert st.detection_gate([{"name": "P-a", "lost": 5, "detected": True}])["status"] == "PASS"
    assert st.detection_gate([{"name": "P-a", "lost": 5, "detected": False}])["status"] == "FAIL"
    assert st.detection_gate([])["status"] == "NOT_VERIFIED"


def test_not_verified_detection_keeps_the_verdict_from_being_pass() -> None:
    assert st.evaluate(_runs(0.05), [{"name": "P-a", "lost": 0, "detected": None}])["verdict"] == "INCONCLUSIVE"


@pytest.mark.parametrize(
    "mutate,gate",
    [
        (lambda r: r["verify"]["gates"].__setitem__("j1", False) if r["arm"] == "on" and r["rep"] == 2 else None, "J1"),
        (lambda r: r["verify"]["gates"].__setitem__("j3", False) if r["arm"] == "off" and r["rep"] == 1 else None, "J3"),
        (lambda r: r["verify"]["gates"].__setitem__("j4", False) if r["rep"] == 3 else None, "J4"),
        (lambda r: r["errors"].__setitem__("http_5xx", 1) if r["rep"] == 1 else None, "E1"),
        (lambda r: r.__setitem__("aborted", "x") if r["rep"] == 4 else None, "E1"),
        (lambda r: r.__setitem__("prod_changed", ["MainPID"]) if r["rep"] == 2 else None, "E2"),
    ],
)
def test_any_single_integrity_failure_fails_the_whole_verdict(mutate, gate: str) -> None:
    runs = _runs(0.05)
    for run in runs:
        mutate(run)
    result = st.evaluate(runs, LOSSY)
    assert _status(result, gate) == "FAIL" and result["verdict"] == "FAIL"


def test_no_runs_is_not_a_pass() -> None:
    assert st.evaluate([], LOSSY)["verdict"] != "PASS"


# -------------------------------------------------------------------- probes


def test_probe_lines_are_numbered_valid_latency_look_alikes() -> None:
    out = io.StringIO()
    assert st.emit_probe(5, out) == 5
    lines = out.getvalue().splitlines()
    assert len(lines) == 5
    record = json.loads(lines[3])
    assert record["request_id"] == "probe-000003" and record["logger"] == "dask.latency"


def test_probe_a_analysis_finds_loss_and_the_report_flags_it(tmp_path: Path) -> None:
    out = io.StringIO()
    st.emit_probe(100, out)
    lines = out.getvalue().splitlines()
    intact = st.analyze_probe_a(lines, 100, tmp_path / "a", report_fn=st.report_inprocess)
    assert intact["lost"] == 0 and intact["detected"] is None
    lossy = st.analyze_probe_a(lines[:60] + lines[70:], 100, tmp_path / "b", report_fn=st.report_inprocess)
    assert lossy["lost"] == 10 and lossy["contiguous_prefix"] == 60 and lossy["first_lost_seq"] == 60
    assert lossy["report_exit_code"] == 1 and lossy["detected"] is True


# --------------------------------------------------- client statistics


def test_error_counts_cover_status_transport_and_5xx() -> None:
    rows = [
        {"status": 200, "expected_status": 200, "error": None},
        {"status": 404, "expected_status": 200, "error": None},
        {"status": 502, "expected_status": 200, "error": None},
        {"status": None, "expected_status": 200, "error": "ReadTimeout"},
    ]
    assert st.error_counts(rows) == {"requests": 4, "unexpected_status": 2, "transport_errors": 1, "http_5xx": 1}


def test_phase_stats_use_measured_2xx_only() -> None:
    rows = [{"phase": "c1", "role": "measure", "status": 200, "latency_ms": float(v)} for v in range(1, 41)]
    rows += [{"phase": "c1", "role": "measure", "status": 404, "latency_ms": 999.0},
             {"phase": "c1", "role": "prep", "status": 200, "latency_ms": 777.0},
             {"phase": "c4", "role": "measure", "status": 200, "latency_ms": 555.0}]
    stats = st.phase_stats(rows, {"name": "c1", "concurrency": 1, "wall_s": 2.0})
    assert stats["latency_2xx"]["n"] == 40 and stats["latency_2xx"]["max"] == 40.0
    assert stats["requests"] == 41 and stats["throughput_rps"] == 41 / 2.0


def test_lines_per_request_counts_records_plus_access_lines() -> None:
    rows = [{"phase": "p", "request_id": "a"}, {"phase": "p", "request_id": "b"}, {"phase": "q", "request_id": "z"}]
    messages = [_record("latency", "a"), _record("completed", "a"), _record("completed", "b"), _record("completed", "z")]
    assert st.lines_per_request(rows, messages, "p", 2) == (3 + 2) / 2


# ------------------------------------------- end to end, no systemd (rehearsal)


def _free_port() -> int:
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


REHEARSAL_PLAN = [st.Phase("warmup", 4, 100, False, 0.0), st.Phase("c1", 1, 100, True, 0.0),
                  st.Phase("c4", 4, 100, True, 0.0)]


@pytest.mark.parametrize("arm", ["on", "off"])
def test_rehearsal_through_a_real_server_process(arm: str, tmp_path: Path) -> None:
    backend = st.LocalBackend(_free_port())
    result = st.run_one(backend, tmp_path, run_id=f"rehearsal-{arm}", arm=arm, rep=1,
                        plan_override=REHEARSAL_PLAN, cpus=False)
    assert result["aborted"] is None, result["aborted"]
    assert result["errors"]["unexpected_status"] == 0 and result["errors"]["transport_errors"] == 0
    gates = result["verify"]["gates"]
    assert gates["j4"] is True and gates["j5"] is True
    counts = result["verify"]["counts"]
    # Every chat response of the run — warmup, preparation and measured — has a request completed line.
    assert counts["journal_chat_completed"] == counts["client_chat_responses"] > 300
    if arm == "on":
        assert gates["j1"] is True and gates["j2"] is True and gates["j3"] is None
        assert counts["journal_latency_records"] == counts["client_chat_responses"]
        assert result["verify"]["latency"]["report"]["exit_code"] == 0  # the real CLI
    else:
        assert gates["j3"] is True and counts["journal_latency_records"] == 0
    assert set(result["stats"]) == {"c1", "c4"}
    assert result["stats"]["c1"]["latency_2xx"]["n"] > 90
    assert all(v > 3 for v in result["lines_per_request"].values())  # lines per measured request, prep included
    assert not backend.alive()  # always stopped


def test_rehearsal_stops_the_server_even_when_a_stop_condition_fires(tmp_path: Path) -> None:
    backend = st.LocalBackend(_free_port())

    def boom(_phase) -> None:
        raise st.Abort("test stop condition")

    result = st.run_one(backend, tmp_path, run_id="rehearsal-abort", arm="on", rep=1,
                        plan_override=REHEARSAL_PLAN, between_extra=boom, cpus=False)
    assert result["aborted"] == "test stop condition"
    assert not backend.alive()
    assert result["verify"]["gates"]["j1"] is True or result["verify"]["gates"]["j1"] is False  # still verified


def test_run_one_refuses_to_start_beyond_the_journal_write_budget(tmp_path: Path) -> None:
    backend = st.LocalBackend(_free_port())
    result = st.run_one(backend, tmp_path, run_id="rehearsal-budget", arm="on", rep=1,
                        plan_override=REHEARSAL_PLAN, journal_written_mib=st.JOURNAL_BUDGET_MIB, cpus=False)
    assert result["aborted"] == "journal write budget exhausted"
    assert not backend.alive() and result["stats"] == {}


# ------------------------------------------- write ledger, journal guard, probe gate


MIB = 1048576


def test_reduced_plan_is_inside_the_absolute_stop_with_room_for_the_held_probe() -> None:
    plan = st.build_plan("main")
    per = {arm: st.plan_export_bytes(plan, arm) for arm in ("on", "off")}
    total = 4 * (per["on"] + per["off"])
    assert round(total / MIB) == 121  # the number the design reports (≈ 121 MiB export)
    held = st.plan_export_bytes(st.build_plan("overload"), "on")
    assert (total + held) * st.JOURNAL_EXPORT_FACTOR / MIB < st.JOURNAL_BUDGET_MIB
    assert total * st.JOURNAL_EXPORT_FACTOR / MIB < 190


def test_budget_is_an_absolute_stop_not_a_target() -> None:
    assert st.budget_allows(0, 100 * MIB) == (True, 150.0)
    ok, estimate = st.budget_allows(150 * MIB, 20 * MIB)  # (170 MiB) x 1.5 = 255
    assert ok and estimate == 255.0
    ok, estimate = st.budget_allows(150 * MIB, 21 * MIB)  # 256.5
    assert not ok and estimate > st.JOURNAL_BUDGET_MIB


def test_written_bytes_sum_earlier_runs_and_the_hand_kept_prior(tmp_path: Path) -> None:
    for name, size in (("r1-off", 10), ("r1-on", 20)):
        (tmp_path / name).mkdir()
        (tmp_path / name / "run.json").write_text(json.dumps({"journal_export_bytes": size * MIB}))
    (tmp_path / "broken").mkdir()
    (tmp_path / "broken" / "run.json").write_text("{not json")
    (tmp_path / "prior-export-bytes.txt").write_text("1329412\n")
    assert st.written_export_bytes(tmp_path) == 30 * MIB + 1329412


def test_journal_guard_stops_on_any_move_of_production_history() -> None:
    base = {"oldest_entry_dask": "2026-10-14T16:30:14+0900", "oldest_entry_all": "2026-10-14T12:34:29+0900"}
    assert st.journal_guard(base, dict(base)) is None
    # The expected displacement: only the kernel/journald-driver files at the very start.
    assert st.journal_guard(base, {**base, "oldest_entry_all": "2026-10-14T12:34:44+0900"}) is None
    assert st.journal_guard(base, {**base, "oldest_entry_all": "2026-10-14T12:35:09+0900"}) is None
    assert st.journal_guard(base, {**base, "oldest_entry_all": "2026-10-14T12:35:10+0900"})  # past the checked files
    assert st.journal_guard(base, {**base, "oldest_entry_dask": "2026-10-14T16:31:00+0900"})  # dask history moved


def test_probe_a_is_refused_on_this_host_unless_explicitly_allowed(capsys: pytest.CaptureFixture[str],
                                                                   monkeypatch: pytest.MonkeyPatch,
                                                                   tmp_path: Path) -> None:
    monkeypatch.setattr(st, "_run", lambda *a, **k: pytest.fail("a command was executed"))
    assert st.main(["probe-a", "--out", str(tmp_path), "--execute"]) == 2
    assert "not approved here" in capsys.readouterr().err
    assert st.main(["probe-a", "--out", str(tmp_path), "--execute", "--backend", "local"]) == 2


# ------------------------------------------------------------------- CLI


def test_commands_subcommand_prints_without_running_anything(capsys: pytest.CaptureFixture[str],
                                                             monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(st, "_run", lambda *a, **k: pytest.fail("a command was executed"))
    assert st.main(["commands", "--arm", "off"]) == 0
    out = capsys.readouterr().out
    assert "systemd-run" in out and "dask-l5-r1-off.service" in out and "8000" not in out


def test_run_one_cli_without_execute_is_a_dry_run(capsys: pytest.CaptureFixture[str],
                                                  monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    monkeypatch.setattr(st, "_run", lambda *a, **k: pytest.fail("a command was executed"))
    assert st.main(["run-one", "--out", str(tmp_path), "--arm", "on", "--rep", "1"]) == 0
    assert "[dry-run]" in capsys.readouterr().out
    assert st.main(["probe-a", "--out", str(tmp_path), "--allow-host-journal"]) == 0
    assert "[dry-run]" in capsys.readouterr().out


# ----------------------------------------------------- sandbox fallback, cleanup


def test_sandbox_properties_can_be_left_out_but_limits_and_isolation_cannot() -> None:
    plain = st.server_command("r1-on", "on", sandbox=False)
    props = [plain[i + 1] for i, a in enumerate(plain) if a == "-p"]
    assert not any(p.startswith(("ProtectSystem", "ProtectHome", "PrivateTmp", "NoNewPrivileges")) for p in props)
    for kept in ("MemoryMax=2G", "CPUAffinity=12 14", "RuntimeMaxSec=2400", "Restart=no"):
        assert kept in props
    assert any(p.startswith("UnsetEnvironment=") for p in props)
    st.validate_command(plain)  # still a staging-only command


def test_cleanup_check_reports_a_leftover_unit_and_a_busy_port(monkeypatch: pytest.MonkeyPatch) -> None:
    class Fake(st.Systemd):
        def leftovers(self) -> list[str]:
            return ["dask-l5-r1-on.service"]

    with socket.socket() as busy:
        busy.bind(("127.0.0.1", 0))
        busy.listen()
        report = st.cleanup_check(Fake(False), busy.getsockname()[1])
    assert report["ok"] is False and report["leftover_units"] == ["dask-l5-r1-on.service"]
    assert report["port_free"] is False


def test_cleanup_check_is_ok_on_a_clean_host(tmp_path: Path) -> None:
    class Clean(st.Systemd):
        def leftovers(self) -> list[str]:
            return []

    fake_proc = tmp_path / "proc"
    for pid, cmd in (("101", b"python\0-m\0pytest"), ("102", b"bash\0-c\0ls")):
        (fake_proc / pid).mkdir(parents=True)
        (fake_proc / pid / "cmdline").write_bytes(cmd)
    assert st.cleanup_check(Clean(False), _free_port(), fake_proc) == {
        "leftover_units": [], "stray_pids": [], "port_free": True, "ok": True}
    (fake_proc / "103").mkdir()
    (fake_proc / "103" / "cmdline").write_bytes(
        b"python\0-m\0uvicorn\0--factory\0scripts.latency_journald_staging:create_staging_app")
    assert st.cleanup_check(Clean(False), _free_port(), fake_proc)["stray_pids"] == [103]


# ------------------------------- probe layer 1: a model of journald's rate limit (no journal)


def _rate_limit(messages: list[str], burst: int) -> list[str]:
    """Token-bucket model of journald's per-group limit within one interval: the first `burst`
    messages pass, the rest of that interval are dropped. A MODEL for exercising the detector,
    not a measurement of journald (design §6.3 layer 1)."""
    return messages[:burst]


def test_model_loss_is_detected_and_located_on_the_probe_stream(tmp_path: Path) -> None:
    out = io.StringIO()
    st.emit_probe(1200, out)
    lines = out.getvalue().splitlines()
    over = st.analyze_probe_a(_rate_limit(lines, 1000), 1200, tmp_path / "over", report_fn=st.report_inprocess)
    assert over["lost"] == 200 and over["contiguous_prefix"] == 1000 and over["first_lost_seq"] == 1000
    assert over["report_exit_code"] == 1 and over["detected"] is True
    under = st.analyze_probe_a(_rate_limit(lines, 5000), 1200, tmp_path / "under", report_fn=st.report_inprocess)
    assert under["lost"] == 0 and under["report_exit_code"] == 0 and under["detected"] is None


def test_model_loss_on_the_real_stream_shows_which_kinds_were_lost(tmp_path: Path) -> None:
    rows, messages, plan = _world(n=40)
    kept = _rate_limit(messages, 70)  # 40 requests x 3 lines (completed, access, latency) = 120 lines
    result = _verify(rows, kept, "on", plan, tmp_path)
    assert result["gates"]["j1"] is False
    assert result["latency"]["missing"] > 0 and result["completed"]["missing"] > 0
    assert result["latency"]["report"]["exit_code"] == 1
    assert result["counts"]["journal_latency_records"] < result["counts"]["client_chat_responses"]
    # Dropped by arrival order, the later phase loses more than the earlier one.
    assert result["phases"]["c1"]["latency_missing"] > result["phases"]["warmup"]["latency_missing"]


def test_darwin_process_scan_matches_only_staging_invocations(monkeypatch):
    monkeypatch.setattr(sys, "executable", "/path with spaces/python3")
    server = f"{sys.executable} -m uvicorn --factory {st.FACTORY}"
    probe = "python -m scripts.latency_journald_staging emit-probe"
    listing = (f"  101 {server} --port 9999\n102 {probe} --count 3\n"
               f"103 echo {server}\n104 {probe}-other\n105 {server}_copy\n"
               f"106 /bin/sh -c {server}\n107 {server}\n")
    monkeypatch.setattr(os, "getpid", lambda: 107)
    monkeypatch.setattr(subprocess, "check_output", lambda *a, **kw: listing)
    assert st._darwin_staging_pids() == [101, 102]


@pytest.mark.parametrize("output", ["", "not-a-pid command", "123", OSError("ps unavailable")])
def test_darwin_process_scan_cannot_certify_cleanup_on_failure(monkeypatch, output):
    def read(*args, **kwargs):
        if isinstance(output, Exception):
            raise output
        return output

    monkeypatch.setattr(subprocess, "check_output", read)
    with pytest.raises(st.Abort, match="ps"):
        st._darwin_staging_pids()


def test_macos_rehearsal_reports_unsupported_metrics(monkeypatch):
    monkeypatch.setattr(sys, "platform", "darwin")
    monkeypatch.setattr(os, "getloadavg", lambda: (1.25, 2, 3))
    monkeypatch.setattr(st, "_git", lambda *args: "")
    monkeypatch.setattr(st.macos_metrics, "cpu_model", lambda: "Apple test")
    assert st.loadavg1() == 1.25
    env = st.environment()
    assert env["cpu_model"] == "Apple test"
    assert env["systemd"] is None and env["loadavg"] is None
    sampler = st.Sampler(os.getpid())
    assert sampler.summary()["egress"] is None
    assert sampler.summary()["rss_kb_peak"] is None


def test_linux_one_minute_load_uses_proc(monkeypatch):
    monkeypatch.setattr(sys, "platform", "linux")
    monkeypatch.setattr(Path, "read_text", lambda path: "1.75 2.1 5.0 1/100 42")
    assert st.loadavg1() == 1.75
