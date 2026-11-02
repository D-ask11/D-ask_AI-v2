"""`scripts/budget_probe.py` — the M11-4 probe runner (S1), tested with a fake client only.

Nothing here reaches the network: an autouse fixture makes any socket connection and the runner's
only door to the OpenAI SDK (`_build_real_client`) fail the test. The approval files below are
test data; they authorise a fake client, nothing else. Token numbers are invented.
"""

from __future__ import annotations

import dataclasses
import io
import json
import socket
import subprocess
import sys
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace

import pytest

from scripts import budget_probe as bp

REAL_BUILD = bp._build_real_client  # captured before the autouse fixture replaces it

ROOT = Path(__file__).resolve().parent.parent
MODEL = "gpt-5.4-mini"
PRICES = (Decimal("0.75"), Decimal("4.50"))
NOW = datetime(2026, 11, 2, 1, 0, tzinfo=timezone.utc)
SECRET = "sk-test-SENTINEL-must-never-appear"
ENV = {"OPENAI_API_KEY": SECRET, "DASK_ENVIRONMENT": "local"}
PLAN = bp.build_plan(MODEL)
DROP = object()


@pytest.fixture(autouse=True)
def no_network(monkeypatch):
    def boom(*_a, **_k):
        raise AssertionError("a probe test reached the network or the SDK")

    monkeypatch.setattr(socket.socket, "connect", boom)
    monkeypatch.setattr(socket, "create_connection", boom)
    monkeypatch.setattr(bp, "_build_real_client", boom)


# ------------------------------------------------------------------------ fake provider


class ApiError(Exception):
    def __init__(self, status: int, message: str = "provider said no") -> None:
        super().__init__(message)
        self.status_code = status


class Timeout(Exception):
    """No status code: the answer never reached us."""


def make_response(
    kwargs,
    *,
    input_tokens=None,
    output_tokens=None,
    status=None,
    reason="unset",
    tier="unset",
    usage=True,
    cached=0,
    reasoning=0,
    model="gpt-5.4-mini-2026-03-17",
):
    text = kwargs["input"][0]["content"]
    short = len(text.encode("utf-8")) < 400  # the P2 prompts
    cap = kwargs["max_output_tokens"]
    if input_tokens is None:
        input_tokens = max(1, len(text.encode("utf-8")) // 3)
    if output_tokens is None:
        output_tokens = cap if short else 5
    if status is None:
        status = "incomplete" if short else "completed"
    if reason == "unset":
        reason = "max_output_tokens" if status == "incomplete" else None
    if tier == "unset":
        tier = kwargs.get("service_tier") or "default"
    return SimpleNamespace(
        status=status,
        incomplete_details=None if reason is None else SimpleNamespace(reason=reason),
        model=model,
        service_tier=tier,
        usage=None
        if not usage
        else SimpleNamespace(
            input_tokens=input_tokens,
            output_tokens=output_tokens,
            input_tokens_details=None if cached is None else SimpleNamespace(cached_tokens=cached),
            output_tokens_details=SimpleNamespace(reasoning_tokens=reasoning),
        ),
        output=[SimpleNamespace(content=[SimpleNamespace(type="output_text", text="DO-NOT-STORE-THIS-ANSWER")])],
        id="resp_DO_NOT_STORE",
    )


class FakeClient:
    """`script[i]` is what call i+1 does: an exception instance is raised, a dict overrides the
    default response, anything after the script behaves like the default."""

    def __init__(self, *script):
        self.script = list(script)
        self.calls: list[dict] = []
        self.responses = SimpleNamespace(create=self._create)

    def _create(self, **kwargs):
        self.calls.append(kwargs)
        step = self.script[len(self.calls) - 1] if len(self.calls) <= len(self.script) else {}
        if isinstance(step, BaseException):
            raise step
        return make_response(kwargs, **step)


# ----------------------------------------------------------------------- CLI plumbing


def approval_file(tmp_path: Path, block: str, plan=PLAN, **over) -> Path:
    doc = {
        "schema": bp.APPROVAL_SCHEMA,
        "plan_sha256": plan.plan_sha256,
        "block": block,
        "model": plan.model,
        "approved_by": "test-approver",
        "approved_at": (NOW - timedelta(hours=1)).isoformat(),
        "valid_until": (NOW + timedelta(days=2)).isoformat(),
        "max_cost_usd": "0.20",
        "price_input_usd_per_mtok": "0.75",
        "price_output_usd_per_mtok": "4.50",
        "dedicated_probe_key_attested": True,
    }
    for key, value in over.items():
        if value is DROP:
            doc.pop(key, None)
        else:
            doc[key] = value
    path = tmp_path / "approval.json"
    path.write_text(json.dumps(doc), encoding="utf-8")
    return path


def argv(tmp_path: Path, block: str = "day1", *, approval: Path | None | bool = True, prices: bool = True, out=True):
    args = ["--model", MODEL, "--block", block, "--execute"]
    if prices:
        args += ["--price-input", "0.75", "--price-output", "4.50"]
    if approval is True:
        approval = approval_file(tmp_path, block)
    if approval:
        args += ["--approval-file", str(approval)]
    args += ["--out-dir", str(tmp_path / "out" if out is True else out)]
    return args


def cli(args, *, env=ENV, client=None, now=NOW):
    out, err, made = io.StringIO(), io.StringIO(), []

    def factory(timeout):
        made.append(timeout)
        return client if client is not None else FakeClient()

    code = bp.main(args, env=env, now=lambda: now, stdout=out, stderr=err, client_factory=factory)
    return code, out.getvalue(), err.getvalue(), made


def read_records(tmp_path: Path, block: str = "day1"):
    path = tmp_path / "out" / f"results-{block}.jsonl"
    return [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines()]


def read_summary(tmp_path: Path, block: str = "day1"):
    return json.loads((tmp_path / "out" / f"summary-{block}.json").read_text(encoding="utf-8"))


# ------------------------------------------------------------------------------- the plan


def test_the_plan_matches_the_approved_probe_plan():
    reqs = PLAN.requests
    groups = {g: [r for r in reqs if r.group == g] for g in ("P1", "P2", "P3")}
    assert (len(reqs), len(groups["P1"]), len(groups["P2"]), len(groups["P3"])) == (24, 12, 9, 3)
    assert len(PLAN.block_requests("day1")) == 15 and len(PLAN.block_requests("day2")) == 9
    assert {r.block for r in groups["P2"]} == {"day2"}
    assert len({r.request_id for r in reqs}) == 24
    assert sum(r.prompt_bytes for r in groups["P1"]) == 144_384
    assert sum(r.max_output_tokens for r in groups["P2"]) == 9_376
    assert {r.max_output_tokens for r in groups["P1"] + groups["P3"]} == {64}
    assert sum(r.prompt_bytes for r in reqs) <= bp.MAX_PROMPT_BYTES == 152_000
    assert sum(r.max_output_tokens for r in reqs) <= bp.MAX_OUTPUT_TOKENS == 11_000
    assert [r.request_id for r in reqs if r.service_tier is None] == ["P3-03"]
    assert {r.service_tier for r in reqs if r.request_id != "P3-03"} == {"default"}
    by_id = {r.request_id: r for r in reqs}
    assert by_id["P1-05"].prompt_bytes == 64 * 1024
    assert by_id["P1-03"].text == by_id["P1-04"].text  # the pair that may show cached tokens
    assert [by_id[f"P2-0{n}"].max_output_tokens for n in range(1, 7)] == [16, 16, 64, 64, 256, 256]
    assert by_id["P2-09"].max_output_tokens == 8192
    assert all(r.prompt_bytes <= 300 for r in groups["P2"])


def test_prompt_sizes_are_exact_and_the_adversarial_kinds_are_present():
    by_id = {r.request_id: r for r in PLAN.requests}
    for request_id, size in {
        "P1-01": 1024, "P1-02": 1024, "P1-03": 10240, "P1-05": 65536, "P1-06": 10240, "P1-07": 10240,
        "P1-08": 10240, "P1-09": 4096, "P1-10": 1024, "P1-11": 10240, "P1-12": 10240, "P3-01": 1024,
    }.items():
        assert by_id[request_id].prompt_bytes == size, request_id
    assert "<|endoftext|>" in by_id["P1-10"].text
    assert any(ch in by_id["P1-09"].text for ch in ("😀", "𠮷", "龘"))
    assert "\\u" in by_id["P1-11"].text
    assert all(r.text.endswith(bp._SUFFIX) for r in PLAN.requests if r.group in ("P1", "P3"))
    body = by_id["P1-08"].text[: -len(bp._SUFFIX)].replace(" ", "").replace(".", "")
    assert body.isascii() and body.isalnum()  # the adversarial random-alphanumeric prompt


def test_the_plan_is_deterministic_and_its_hash_binds_model_and_every_prompt():
    assert bp.build_plan(MODEL).plan_sha256 == PLAN.plan_sha256
    assert bp.build_plan("gpt-5.4").plan_sha256 != PLAN.plan_sha256
    changed = list(PLAN.requests)
    changed[3] = dataclasses.replace(changed[3], text=changed[3].text[:-1] + "!")
    assert bp.Plan(MODEL, tuple(changed)).plan_sha256 != PLAN.plan_sha256
    capped = list(PLAN.requests)
    capped[0] = dataclasses.replace(capped[0], max_output_tokens=65)
    assert bp.Plan(MODEL, tuple(capped)).plan_sha256 != PLAN.plan_sha256


def test_a_plan_that_breaks_its_own_limits_is_refused():
    fat = dataclasses.replace(PLAN.requests[0], text="x" * 70_000)
    with pytest.raises(AssertionError):
        bp._check_plan(bp.Plan(MODEL, (fat, *PLAN.requests[1:])))
    with pytest.raises(AssertionError):
        bp._check_plan(bp.Plan(MODEL, PLAN.requests[:-1]))
    with pytest.raises(ValueError):
        bp.build_plan("not a model name")


def test_the_worst_case_cost_counts_bytes_as_input_tokens_and_every_output_cap():
    day1 = bp.worst_case_cost_usd(PLAN.block_requests("day1"), *PRICES)
    day2 = bp.worst_case_cost_usd(PLAN.block_requests("day2"), *PRICES)
    assert day1 == (Decimal(147_456) * PRICES[0] + Decimal(960) * PRICES[1]) / 1_000_000
    assert day2 == (Decimal(1_408) * PRICES[0] + Decimal(9_376) * PRICES[1]) / 1_000_000
    assert day1 + day2 < bp.COST_CEILING_USD == Decimal("0.20")


# ------------------------------------------------------------------------------ dry-run


def test_a_dry_run_is_the_default_and_touches_nothing(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    out, err, made = io.StringIO(), io.StringIO(), []
    code = bp.main(
        ["--model", MODEL], env={}, stdout=out, stderr=err,
        client_factory=lambda t: made.append(t),  # must never be called
    )
    assert code == bp.EXIT_OK and made == [] and err.getvalue() == ""
    assert "DRY RUN - no API call was made" in out.getvalue()
    assert PLAN.plan_sha256 in out.getvalue()
    assert list(tmp_path.iterdir()) == []  # not even the output directory


def test_a_dry_run_does_not_read_an_approval_or_a_key(tmp_path):
    out = io.StringIO()
    code = bp.main(
        ["--model", MODEL, "--block", "day1", "--approval-file", str(tmp_path / "missing.json")],
        env={}, stdout=out, stderr=io.StringIO(),
    )
    assert code == bp.EXIT_OK and "DRY RUN" in out.getvalue()


def test_the_dry_run_json_states_that_no_call_was_made_and_prices_the_worst_case():
    out = io.StringIO()
    bp.main(["--model", MODEL, "--block", "day2", "--json", "--price-input", "0.75", "--price-output", "4.50"],
            stdout=out)
    view = json.loads(out.getvalue())
    assert view["dry_run"] is True and view["api_calls_made"] == 0
    assert (view["requests"], view["block"]) == (9, "day2")
    assert Decimal(view["worst_case_cost_usd"]) == bp.worst_case_cost_usd(PLAN.block_requests("day2"), *PRICES)
    bare = io.StringIO()
    bp.main(["--model", MODEL, "--json"], stdout=bare)
    assert json.loads(bare.getvalue())["worst_case_cost_usd"] is None  # no price is built in


def test_the_dry_run_never_prints_a_prompt():
    out = io.StringIO()
    bp.main(["--model", MODEL], stdout=out)
    text = out.getvalue()
    for request in PLAN.requests:
        assert request.text[:30] not in text and request.text[:30].strip() not in text


# --------------------------------------------------------------------- the approval gate

def _later(**delta):
    return (NOW + timedelta(**delta)).isoformat()


# (case id, the refusal code it must produce, how the command line / approval is broken)
REFUSALS = [
    ("no approval file", "APPROVAL_MISSING", lambda p: dict(approval=False)),
    ("unreadable approval", "APPROVAL_UNREADABLE", lambda p: dict(approval=p / "nope.json")),
    ("other schema", "APPROVAL_SCHEMA", lambda p: dict(approval=approval_file(p, "day1", schema="other"))),
    ("blank approver", "APPROVAL_SCHEMA", lambda p: dict(approval=approval_file(p, "day1", approved_by="  "))),
    ("float cost", "APPROVAL_SCHEMA", lambda p: dict(approval=approval_file(p, "day1", max_cost_usd=0.2))),
    ("other plan", "PLAN_HASH_MISMATCH", lambda p: dict(approval=approval_file(p, "day1", plan_sha256="0" * 64))),
    ("other block", "BLOCK_MISMATCH", lambda p: dict(approval=approval_file(p, "day2"))),
    ("other model", "MODEL_MISMATCH", lambda p: dict(approval=approval_file(p, "day1", model="gpt-5.4"))),
    ("expired", "EXPIRED", lambda p: dict(approval=approval_file(p, "day1", valid_until=_later(seconds=-1)))),
    ("dated in the future", "NOT_YET_VALID", lambda p: dict(approval=approval_file(p, "day1", approved_at=_later(hours=1)))),
    ("valid for over 7 days", "VALIDITY_TOO_LONG", lambda p: dict(approval=approval_file(p, "day1", valid_until=_later(days=7)))),
    ("key not attested", "KEY_NOT_ATTESTED", lambda p: dict(approval=approval_file(p, "day1", dedicated_probe_key_attested=False))),
    ("attestation absent", "KEY_NOT_ATTESTED", lambda p: dict(approval=approval_file(p, "day1", dedicated_probe_key_attested=DROP))),
    ("other price", "PRICE_MISMATCH", lambda p: dict(approval=approval_file(p, "day1", price_output_usd_per_mtok="5.00"))),
    ("cost not covered", "COST_NOT_COVERED", lambda p: dict(approval=approval_file(p, "day1", max_cost_usd="0.05"))),
    ("no prices on the command line", "PRICES_REQUIRED", lambda p: dict(prices=False)),
]


@pytest.mark.parametrize(("code_word", "broken"), [c[1:] for c in REFUSALS], ids=[c[0] for c in REFUSALS])
def test_every_missing_or_wrong_approval_condition_refuses_before_a_client_exists(tmp_path, code_word, broken):
    code, out, err, made = cli(argv(tmp_path, **broken(tmp_path)))
    assert code == bp.EXIT_REFUSED and f"[{code_word}]" in err
    assert made == [] and out == "" and not (tmp_path / "out").exists()


@pytest.mark.parametrize(
    ("what", "args", "env", "code_word"),
    [
        ("block all", lambda p: argv(p, "day1") + ["--block", "all"], ENV, "BLOCK_REQUIRED"),
        ("production", lambda p: argv(p), {**ENV, "DASK_ENVIRONMENT": "Production"}, "ENV_PRODUCTION"),
        ("no key", lambda p: argv(p), {"DASK_ENVIRONMENT": "local"}, "API_KEY_MISSING"),
        ("empty key", lambda p: argv(p), {"OPENAI_API_KEY": "", "DASK_ENVIRONMENT": "local"}, "API_KEY_MISSING"),
    ],
)
def test_the_environment_and_block_gates(tmp_path, what, args, env, code_word):
    code, _, err, made = cli(args(tmp_path), env=env)
    assert (code, made) == (bp.EXIT_REFUSED, []) and f"[{code_word}]" in err and not (tmp_path / "out").exists()


def test_a_block_that_already_has_results_is_not_run_again(tmp_path):
    first = FakeClient()
    assert cli(argv(tmp_path), client=first)[0] == bp.EXIT_OK
    again = FakeClient()
    code, _, err, made = cli(argv(tmp_path), client=again)
    assert (code, made, again.calls) == (bp.EXIT_REFUSED, [], []) and "[ALREADY_RUN]" in err


def test_the_real_sdk_door_opens_only_after_every_gate_and_is_asked_for_no_retries(tmp_path, monkeypatch):
    built = []
    monkeypatch.setattr(bp, "_build_real_client", lambda timeout: built.append(timeout) or FakeClient())
    # refused: the door stays shut
    out, err = io.StringIO(), io.StringIO()
    bp.main(argv(tmp_path, approval=False), env=ENV, now=lambda: NOW, stdout=out, stderr=err)
    assert built == []
    # approved: the door opens exactly once, with the documented timeout
    bp.main(argv(tmp_path), env=ENV, now=lambda: NOW, stdout=out, stderr=err)
    assert built == [60.0]

    fake_openai = SimpleNamespace(OpenAI=lambda **kwargs: SimpleNamespace(kwargs=kwargs))
    monkeypatch.setitem(sys.modules, "openai", fake_openai)
    client = REAL_BUILD(60.0)
    assert client.kwargs == {"timeout": 60.0, "max_retries": 0}  # no retries; the key is not passed in


def test_importing_the_runner_does_not_import_the_sdk():
    code = "import sys, scripts.budget_probe; sys.exit(1 if 'openai' in sys.modules else 0)"
    result = subprocess.run([sys.executable, "-c", code], cwd=ROOT, capture_output=True, text=True)
    assert result.returncode == 0, result.stderr


# -------------------------------------------------------------------- an approved block


def test_an_approved_day1_block_sends_exactly_its_requests_in_the_service_shape(tmp_path):
    client = FakeClient()
    code, out, err, made = cli(argv(tmp_path), client=client)
    assert (code, err, made) == (bp.EXIT_OK, "", [60.0])
    assert len(client.calls) == 15
    expected = PLAN.block_requests("day1")
    for call, request in zip(client.calls, expected, strict=True):
        assert call["model"] == MODEL and call["store"] is False
        assert call["input"] == [{"role": "user", "content": request.text}]
        assert call["max_output_tokens"] == request.max_output_tokens
        assert set(call) <= {"model", "input", "max_output_tokens", "store", "service_tier"}
        if request.request_id == "P3-03":
            assert "service_tier" not in call
        else:
            assert call["service_tier"] == "default"
    records = read_records(tmp_path)
    assert [r["request_id"] for r in records] == [r.request_id for r in expected]
    summary = read_summary(tmp_path)
    assert (summary["status"], summary["stop_reason"], summary["requests_sent"]) == ("COMPLETED", None, 15)
    assert summary["plan_sha256"] == PLAN.plan_sha256 and summary["requests_unsent"] == []
    crit = summary["criteria"]
    assert [crit[k]["status"] for k in ("SC-1", "SC-2", "SC-3", "SC-4", "SC-10")] == [
        "PASS", "N/A", "PASS", "PASS", "PASS",
    ]
    assert all(crit[k]["status"] == "PENDING_MANUAL" for k in ("SC-5", "SC-6", "SC-7", "SC-8"))
    assert crit["SC-9"]["response_models"] == ["gpt-5.4-mini-2026-03-17"]
    assert crit["SC-3"]["unspecified_tier_observed"] == "default"
    assert Decimal(crit["SC-1"]["min_bytes_per_token"]) > 2
    assert sorted(p.name for p in (tmp_path / "out").iterdir()) == ["results-day1.jsonl", "summary-day1.json"]


def test_day2_exercises_the_output_cap_and_the_blocks_share_one_budget(tmp_path):
    assert cli(argv(tmp_path, "day1"), client=FakeClient())[0] == bp.EXIT_OK
    day2 = FakeClient()
    code, out, _, _ = cli(argv(tmp_path, "day2"), client=day2)
    assert code == bp.EXIT_OK and len(day2.calls) == 9
    crit = read_summary(tmp_path, "day2")["criteria"]
    assert crit["SC-2"] == {"status": "PASS", "cap_exercised": 6}
    assert crit["SC-1"]["status"] == "N/A"
    summary = read_summary(tmp_path, "day2")
    assert summary["requested_output_tokens_all_blocks"] == 10_336  # both blocks counted
    assert summary["prompt_bytes_sent_all_blocks"] == 148_864
    assert Decimal(summary["cost_bound_usd"]) < bp.COST_CEILING_USD


def test_a_stopped_run_exits_nonzero_and_says_why(tmp_path):
    # after the twelve P1 requests, the provider answers P3-01 on the "priority" tier
    bad = FakeClient(*([{}] * 12), {"tier": "priority"})
    code, out, _, _ = cli(argv(tmp_path), client=bad)
    assert code == bp.EXIT_STOPPED and "STOPPED (SC3_TIER_NOT_DEFAULT)" in out
    summary = read_summary(tmp_path)
    assert summary["status"] == "STOPPED" and summary["requests_unsent"] == ["P3-02", "P3-03"]
    assert summary["criteria"]["SC-3"]["status"] == "FAIL"


def test_a_completed_run_with_a_failed_criterion_still_exits_nonzero(tmp_path):
    no_cached_field = FakeClient(*([{"cached": None}] * 15))
    code, out, _, _ = cli(argv(tmp_path), client=no_cached_field)
    assert code == bp.EXIT_STOPPED and "COMPLETED" in out and "criteria failed: SC-4" in out
    assert read_summary(tmp_path)["criteria"]["SC-4"]["status"] == "FAIL"


# ---------------------------------------------------------------- limits and stop reasons


def run_direct(client, requests=None, *, prior=None, ceiling=Decimal("0.20"), tmp_path, prices=PRICES):
    plan = PLAN if requests is None else bp.Plan(MODEL, tuple(requests))
    block = "day1"
    return bp.run_block(
        plan, block, client, prices=prices, cost_ceiling=ceiling,
        results_path=tmp_path / "r.jsonl", prior=prior or bp.Spent(), now=lambda: NOW,
    )


P3_ONLY = tuple(r for r in PLAN.requests if r.group == "P3")


def test_the_request_cap_counts_what_the_other_block_already_sent(tmp_path):
    client = FakeClient()
    result = run_direct(client, tmp_path=tmp_path, prior=bp.Spent(requests=bp.MAX_REQUESTS - 1))
    assert (result.status, result.stop_reason, len(client.calls)) == ("STOPPED", "PRESEND_REQUEST_CAP", 1)
    assert len(result.unsent) == 14


def test_the_byte_cap_stops_before_a_request_that_would_break_it(tmp_path):
    client = FakeClient()
    result = run_direct(client, tmp_path=tmp_path, prior=bp.Spent(prompt_bytes=bp.MAX_PROMPT_BYTES - 500))
    assert (result.stop_reason, client.calls) == ("PRESEND_BYTES_CAP", [])
    assert len(result.unsent) == 15


def test_the_requested_output_cap_stops_before_a_request_that_would_break_it(tmp_path):
    client = FakeClient()
    result = run_direct(client, tmp_path=tmp_path, prior=bp.Spent(requested_output=bp.MAX_OUTPUT_TOKENS - 10))
    assert (result.stop_reason, client.calls) == ("PRESEND_OUTPUT_CAP", [])


def test_the_cost_ceiling_is_checked_at_the_worst_case_before_sending(tmp_path):
    client = FakeClient()
    result = run_direct(client, tmp_path=tmp_path, ceiling=Decimal("0.001"))
    assert (result.stop_reason, client.calls) == ("PRESEND_COST_CAP", [])


def test_measured_tokens_past_the_token_cap_stop_the_run(tmp_path):
    client = FakeClient({"input_tokens": 160_000})
    result = run_direct(client, P3_ONLY, tmp_path=tmp_path)
    assert (result.stop_reason, len(client.calls)) == ("TOKEN_CAP", 1)
    assert result.unsent == ["P3-02", "P3-03"]


def test_measured_cost_past_the_ceiling_stops_the_run(tmp_path):
    client = FakeClient({"input_tokens": 50_000})  # far above the 1 KiB prompt: the assumption is broken
    result = run_direct(client, P3_ONLY, tmp_path=tmp_path, ceiling=Decimal("0.03"))
    assert (result.stop_reason, len(client.calls)) == ("COST_CAP", 1)


@pytest.mark.parametrize("status", [400, 401, 403, 404, 429])
def test_any_4xx_and_a_429_stop_the_run_after_one_request(tmp_path, status):
    client = FakeClient(ApiError(status))
    result = run_direct(client, tmp_path=tmp_path)
    assert result.stop_reason == f"HTTP_{status}" and len(client.calls) == 1
    record = result.records[0]
    assert (record["outcome"], record["http_status"], record["error_class"]) == ("error", status, "ApiError")
    assert len(result.unsent) == 14


def test_one_transient_error_is_survived_two_in_a_row_are_not(tmp_path):
    survived = run_direct(FakeClient(ApiError(500), {}, ApiError(503), {}), tmp_path=tmp_path)
    assert survived.status == "COMPLETED" and len(survived.records) == 15
    (tmp_path / "r.jsonl").unlink()
    stopped = run_direct(FakeClient(ApiError(500), Timeout()), tmp_path=tmp_path)
    assert (stopped.stop_reason, len(stopped.records)) == ("CONSECUTIVE_TRANSIENT_ERRORS", 2)
    (tmp_path / "r.jsonl").unlink()
    timeouts = run_direct(FakeClient(Timeout(), Timeout()), tmp_path=tmp_path)
    assert timeouts.stop_reason == "CONSECUTIVE_TRANSIENT_ERRORS"
    assert timeouts.records[0]["http_status"] is None and timeouts.records[0]["error_class"] == "Timeout"


@pytest.mark.parametrize(
    ("override", "reason", "request_group"),
    [
        ({"input_tokens": 10_240 + 257}, "SC1_INPUT_ABOVE_BYTES", "P1-03"),
        ({"output_tokens": 65}, "SC2_OUTPUT_ABOVE_CAP", "P1-01"),
        ({"output_tokens": 5, "reasoning": 9}, "SC2_REASONING_ABOVE_OUTPUT", "P1-01"),
        ({"tier": "priority"}, "SC3_TIER_NOT_DEFAULT", "P1-01"),
        ({"tier": None}, "SC3_TIER_NOT_DEFAULT", "P1-01"),
        ({"tier": "flex"}, "SC3_TIER_NOT_DEFAULT", "P1-01"),
    ],
)
def test_an_observed_violation_of_a_tested_assumption_stops_the_rest_of_the_block(
    tmp_path, override, reason, request_group
):
    index = [r.request_id for r in PLAN.block_requests("day1")].index(request_group)
    client = FakeClient(*([{}] * index), override)
    result = run_direct(client, tmp_path=tmp_path)
    assert result.stop_reason == reason
    assert len(client.calls) == index + 1 and len(result.unsent) == 15 - index - 1


def test_a_response_without_usage_is_counted_at_its_worst_case_never_at_zero(tmp_path):
    client = FakeClient({"usage": False}, ApiError(500))
    result = run_direct(client, P3_ONLY[:2], tmp_path=tmp_path)
    assert result.records[0]["input_tokens"] is None and result.spent.unmeasured == 2
    worst = bp._request_worst_case(P3_ONLY[0], *PRICES)
    assert result.spent.cost_bound == worst * 2 and result.spent.measured_cost == 0
    assert result.spent.input_bound == 2 * 1024


def test_a_response_with_a_forged_shape_leaks_nothing_free_form(tmp_path):
    weird = SimpleNamespace(
        status="completed; see https://example.invalid/?k=sk-x", model="a model name with spaces",
        service_tier="DEFAULT", incomplete_details=SimpleNamespace(reason="secret reason!"),
        usage=SimpleNamespace(input_tokens=True, output_tokens=5, input_tokens_details=None, output_tokens_details=None),
    )
    assert bp.extract_observation(weird) == {
        "response_status": None, "incomplete_reason": None, "response_model": None, "response_service_tier": None,
        "input_tokens": None, "output_tokens": None, "cached_tokens": None, "reasoning_tokens": None,
    }


# ---------------------------------------------------------------------- what is recorded


def test_nothing_sensitive_reaches_stdout_stderr_or_a_file(tmp_path):
    leak = SECRET + " " + PLAN.requests[1].text[:60]
    client = FakeClient({}, ApiError(500, message=leak), {})
    code, out, err, _ = cli(argv(tmp_path), client=client)
    text = out + err + "".join(
        p.read_text(encoding="utf-8") for p in (tmp_path / "out").iterdir()
    )
    for needle in (SECRET, "sk-", "DO-NOT-STORE", "resp_DO_NOT_STORE", "provider said no", leak):
        assert needle not in text, needle
    for request in PLAN.requests:
        assert request.text[:40] not in text
    assert "ApiError" in text  # the class name and the status are what is kept


def test_a_result_line_has_only_the_documented_fields(tmp_path):
    cli(argv(tmp_path), client=FakeClient({}, ApiError(500), {}))
    allowed = {
        "plan_sha256", "block", "request_id", "group", "prompt_sha256", "prompt_bytes", "requested_model",
        "requested_service_tier", "max_output_tokens", "started_at", "outcome", "http_status", "error_class",
        "response_status", "incomplete_reason", "response_model", "response_service_tier", "input_tokens",
        "output_tokens", "cached_tokens", "reasoning_tokens", "elapsed_ms",
    }
    for record in read_records(tmp_path):
        assert set(record) <= allowed
        assert isinstance(record["prompt_sha256"], str) and len(record["prompt_sha256"]) == 64


def test_a_failure_inside_the_run_prints_only_a_class_name(tmp_path):
    def broken(_timeout):
        raise RuntimeError(f"cannot build a client for {SECRET}")

    out, err = io.StringIO(), io.StringIO()
    code = bp.main(argv(tmp_path), env=ENV, now=lambda: NOW, stdout=out, stderr=err, client_factory=broken)
    assert code == bp.EXIT_REFUSED and err.getvalue() == "failed: RuntimeError\n"
    assert SECRET not in out.getvalue() + err.getvalue() and not (tmp_path / "out").exists()


def test_the_tool_never_writes_an_approval(tmp_path):
    cli(argv(tmp_path), client=FakeClient())
    names = {p.name for p in tmp_path.rglob("*") if p.is_file()}
    assert names == {"approval.json", "results-day1.jsonl", "summary-day1.json"}  # approval.json is the test's own


# -------------------------------------------------------------------- the criteria judge


def record_for(request_id: str, **over):
    request = {r.request_id: r for r in PLAN.requests}[request_id]
    base = {
        "request_id": request_id, "outcome": "response", "http_status": 200, "prompt_bytes": request.prompt_bytes,
        "max_output_tokens": request.max_output_tokens, "input_tokens": request.prompt_bytes // 3,
        "output_tokens": 5, "cached_tokens": 0, "reasoning_tokens": 0, "response_status": "completed",
        "incomplete_reason": None, "response_model": "m", "response_service_tier": "default",
    }
    return {**base, **over}


def test_the_judge_marks_missing_data_incomplete_not_passing():
    some = [record_for("P1-01"), record_for("P1-02")]
    crit = bp.evaluate(PLAN, "day1", some)
    assert crit["SC-1"]["status"] == "INCOMPLETE" and crit["SC-4"]["status"] == "INCOMPLETE"


def test_the_judge_fails_each_criterion_it_can_see_broken():
    broken = [record_for("P1-01", input_tokens=2000)]
    assert bp.evaluate(PLAN, "day1", broken)["SC-1"]["status"] == "FAIL"
    no_cache = [record_for("P1-01", cached_tokens=None)]
    assert bp.evaluate(PLAN, "day1", no_cache)["SC-4"]["status"] == "FAIL"
    rejected = [record_for("P3-01", outcome="error", http_status=400, response_service_tier=None)]
    assert bp.evaluate(PLAN, "day1", rejected)["SC-3"]["status"] == "FAIL"
    two_capped = [
        record_for(f"P2-0{n}", output_tokens=PLAN.requests[11 + n].max_output_tokens,
                   response_status="incomplete" if n <= 2 else "completed",
                   incomplete_reason="max_output_tokens" if n <= 2 else None)
        for n in range(1, 10)
    ]
    assert bp.evaluate(PLAN, "day2", two_capped)["SC-2"]["status"] == "FAIL"  # the cap never really bit
    foreign = [record_for("P2-01")]
    assert bp.evaluate(PLAN, "day1", foreign)["SC-10"]["status"] == "FAIL"  # a request outside the block
