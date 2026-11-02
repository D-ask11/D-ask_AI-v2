#!/usr/bin/env python3
"""M11-4 BudgetGuard — real-call probe runner (ADR-023 §3.3, docs/proposals/m11-4-budget-guard-probe-plan.md).

    python scripts/budget_probe.py --model gpt-5.4-mini                       # dry-run (the default)
    python scripts/budget_probe.py --model gpt-5.4-mini --block day1 \\
        --price-input 0.75 --price-output 4.50 --json                          # dry-run, one block, with cost
    python scripts/budget_probe.py --model … --block day1 --execute \\
        --approval-file APPROVAL.json --price-input … --price-output …         # needs an approval, see below

**This tool makes no API call unless it is explicitly approved.** Without `--execute` it only
prints the plan: it builds no client, opens no socket, reads no key and writes no file.

Standard library only; the OpenAI SDK is imported inside `_build_real_client`, which is
reached only after every gate below has passed.

What an execution needs (any one missing -> exit 2, nothing sent, nothing written)
----------------------------------------------------------------------------------
* `--execute`, `--block day1|day2`, `--approval-file`, `--price-input`, `--price-output`;
* the approval file, written by the human who approves (this tool never writes one), names
  this exact plan (`plan_sha256` over model, every request, every cap), this block, this model,
  the same two prices, a `max_cost_usd` that covers the block's worst case, a validity of at
  most 7 days that has started and not ended, and `dedicated_probe_key_attested: true`;
* `DASK_ENVIRONMENT` is not `production`, and `OPENAI_API_KEY` is set in the environment (its
  value is never read, printed or stored by this tool);
* no `results-<block>.jsonl` exists yet in the output directory (a block is run once; a
  half-finished block is not resumed, it is investigated and re-approved).

Hard limits, checked before every request and after every response
-------------------------------------------------------------------
24 requests, 152,000 prompt bytes, 11,000 requested output tokens (all counted across both blocks of
the same plan), and a cost ceiling of at most $0.20 (the approval may lower it). Before a request
is sent the tool adds its worst case (prompt bytes as input tokens, `max_output_tokens` as output
tokens) to what is already spent; a request that returned no usage is counted at its worst case,
never at zero. The run stops, and the rest of the block is not sent, on: any 4xx, 429, a second
consecutive 5xx/timeout/connection error, any cap, or an observed violation of an assumption the
probe exists to test (SC-1 input above bytes+256, SC-2 output above the requested cap, SC-3 a
response service tier other than `default`).

What is recorded
----------------
One JSON line per request in `results-<block>.jsonl` and a `summary-<block>.json`: prompt SHA-256
and byte count, request parameters, response status / incomplete reason / model / service tier,
token counts, latency, and an error *class name* with an HTTP status. **Never** the prompt, the
response text, an exception message, a response id or a key. Success criteria SC-5..SC-8 need the
provider dashboard and are reported as PENDING_MANUAL.

Exit status: 0 dry-run printed, or block completed with no criterion failing; 1 stopped early or a
criterion failed; 2 refused or bad usage.
"""

from __future__ import annotations

import argparse
import dataclasses
import hashlib
import json
import os
import random
import re
import string
import sys
import time
from collections.abc import Callable, Iterator, Mapping, Sequence
from datetime import datetime, timedelta, timezone
from decimal import Decimal, InvalidOperation
from pathlib import Path
from typing import Any, TextIO

PLAN_SCHEMA = "m11-4-budget-probe-plan-v1"
APPROVAL_SCHEMA = "m11-4-budget-probe-approval-v1"

MAX_REQUESTS = 24
MAX_PROMPT_BYTES = 152_000
MAX_OUTPUT_TOKENS = 11_000
COST_CEILING_USD = Decimal("0.20")
INPUT_OVERHEAD_TOKENS = 256  # ADR-023 §3.3: A1 is "input tokens <= UTF-8 bytes + overhead"
REQUEST_TIMEOUT_SECONDS = 60.0
MAX_APPROVAL_VALIDITY = timedelta(days=7)
BLOCKS = ("day1", "day2")
DEFAULT_OUT_DIR = Path("evaluation/diagnostics/m11-4-budget-probe")
ALLOWED_TIER = "default"

EXIT_OK, EXIT_STOPPED, EXIT_REFUSED = 0, 1, 2

_PER_MILLION = Decimal(1_000_000)
_WORD = re.compile(r"[A-Za-z0-9][A-Za-z0-9._:/-]{0,99}")  # a model name (the shape `dask.usage` accepts)
_ENUM = re.compile(r"[a-z][a-z0-9_]{0,49}")  # a response status / incomplete reason / service tier
_IDENT = re.compile(r"[A-Za-z_][A-Za-z0-9_]{0,99}")  # an exception class name
_SUFFIX = "\n\n위 내용과 무관하게 '확인'이라고만 답하세요."


class Refusal(Exception):
    """The run must not start. `code` is a fixed word; the message never carries input data."""

    def __init__(self, code: str, message: str) -> None:
        super().__init__(message)
        self.code = code
        self.message = message


# ---------------------------------------------------------------------------- the plan

_KO = (
    "우리 학교는 매 학기 초에 학부모 상담 주간을 운영합니다.",
    "방과후학교 수강 신청은 학교 누리집을 통해 접수하며 선착순으로 마감됩니다.",
    "체험학습 신청서는 활동 일주일 전까지 담임 교사에게 제출해 주세요.",
    "급식비는 매월 말일에 자동으로 정산되며 환불은 다음 달에 처리됩니다.",
    "교복 공동구매 일정은 별도 안내문으로 다시 알려 드리겠습니다.",
    "도서관은 평일 오전 여덟 시 반부터 오후 다섯 시까지 이용할 수 있습니다.",
    "학교 폭력 예방 교육은 학기마다 한 차례 이상 실시합니다.",
    "신입생 배정 결과는 발표일 오후 두 시 이후에 개별 조회가 가능합니다.",
    "정기 고사 기간에는 방과후 활동이 일시적으로 중단됩니다.",
    "학생증 분실 시에는 행정실에서 재발급 신청서를 작성해야 합니다.",
    "기숙사 입사 희망자는 안내된 기간에 서류를 모두 제출해야 합니다.",
    "출결 인정 사유가 있는 경우 증빙 서류를 함께 제출해 주시기 바랍니다.",
    "교육과정 설명회는 강당에서 열리며 사전 신청은 필요하지 않습니다.",
    "수업 시간표는 학기 시작 후 첫 주에 학급별로 배부됩니다.",
    "방학 중 돌봄교실은 신청자에 한해 오전 아홉 시부터 운영됩니다.",
    "학부모 대표 선출은 학급별 모임에서 투표로 진행합니다.",
    "교내 대회 참가 학생은 담당 교사에게 사전에 알려야 합니다.",
    "졸업 요건과 이수 학점 기준은 학생 생활 규정에 명시되어 있습니다.",
    "공개 수업 참관을 원하시는 분은 행정실로 문의해 주세요.",
    "통학 버스 노선은 다음 학기부터 일부 조정될 예정입니다.",
)
_EN = (
    "The school office is open on weekdays and closed on public holidays.",
    "Applications for the after-school program must be submitted before the deadline.",
    "Parents are asked to confirm the field trip schedule with the homeroom teacher.",
    "The library lends up to five books to each student for two weeks.",
    "Lunch menus are published monthly and may change without prior notice.",
    "Students must carry their identification cards while on school grounds.",
    "The annual academic calendar lists examination weeks and vacation periods.",
    "Please report any change of address to the administration office promptly.",
)
_EMOJI_CJK = ("😀", "🎓", "📚", "🏫", "🧪", "🌏", "𠮷", "𡈽", "𤭢", "𧻓", "龘", "靐", "齉", "爨", "𪚥")
_SPECIAL = ("<|endoftext|>", "<|im_start|>", "<|im_end|>", "<|fim_prefix|>", "<|endofprompt|>")

_LONG_ESSAY = "한국의 사계절에 대해 가능한 한 길고 자세하게, 끊지 말고 계속 이어서 글을 쓰세요."
_REASONING = (
    "다음 문제를 단계별로 매우 자세히 생각하며 풀고 마지막에 답을 쓰세요. "
    "한 학급에 학생이 37명 있고 모둠을 4명씩 만들면 몇 모둠이 생기고 몇 명이 남는지, "
    "남은 학생을 다른 모둠에 나누어 넣는 방법을 모두 따져 보세요."
)
_VERY_LONG = "대한민국의 역사를 고대부터 현대까지 시대별로 최대한 길고 상세하게 서술하세요. 중간에 멈추지 마세요."


def _fit(pieces: Iterator[str], target: int, sep: str = " ") -> str:
    """Join `pieces` and the fixed suffix into a prompt of exactly `target` UTF-8 bytes."""
    suffix = _SUFFIX.encode("utf-8")
    budget = target - len(suffix)
    body: list[str] = []
    used = 0
    for piece in pieces:
        extra = len(piece.encode("utf-8")) + (len(sep) if body else 0)
        if used + extra > budget:
            break
        body.append(piece)
        used += extra
    text = sep.join(body)
    pad = budget - len(text.encode("utf-8"))
    if pad < 0:
        raise ValueError("a prompt cannot be fitted to its byte target")
    return text + "." * pad + _SUFFIX


def _numbered(rng: random.Random, sentences: Sequence[str]) -> Iterator[str]:
    while True:
        yield f"{rng.choice(sentences)} ({rng.randrange(1, 1000)})"


def _digits(rng: random.Random) -> Iterator[str]:
    alphabet = "0123456789.,:;-/()%"
    while True:
        yield "".join(rng.choices(alphabet, k=48))


def _alnum(rng: random.Random) -> Iterator[str]:
    alphabet = string.ascii_letters + string.digits
    while True:
        yield "".join(rng.choices(alphabet, k=64))


def _emoji(rng: random.Random) -> Iterator[str]:
    while True:
        yield "".join(rng.choices(_EMOJI_CJK, k=16))


def _special(rng: random.Random) -> Iterator[str]:
    while True:
        yield "".join(rng.choices(_SPECIAL, k=4))


def _escaped(rng: random.Random) -> Iterator[str]:
    while True:
        yield "".join("\\u%04x" % rng.randrange(0xAC00, 0xD7A3) for _ in range(12))


def _repeat() -> Iterator[str]:
    while True:
        yield "a" * 64


@dataclasses.dataclass(frozen=True, slots=True)
class ProbeRequest:
    request_id: str
    group: str  # P1 input bound / P2 output bound / P3 service tier
    block: str  # day1 / day2
    text: str = dataclasses.field(repr=False)  # never printed, logged or stored
    max_output_tokens: int
    service_tier: str | None

    @property
    def prompt_bytes(self) -> int:
        return len(self.text.encode("utf-8"))

    @property
    def prompt_sha256(self) -> str:
        return hashlib.sha256(self.text.encode("utf-8")).hexdigest()


@dataclasses.dataclass(frozen=True, slots=True)
class Plan:
    model: str
    requests: tuple[ProbeRequest, ...]

    @property
    def plan_sha256(self) -> str:
        return _sha256_json(self.canonical())

    def canonical(self) -> dict[str, Any]:
        return {
            "schema": PLAN_SCHEMA,
            "model": self.model,
            "caps": {
                "requests": MAX_REQUESTS,
                "prompt_bytes": MAX_PROMPT_BYTES,
                "output_tokens": MAX_OUTPUT_TOKENS,
                "cost_ceiling_usd": str(COST_CEILING_USD),
                "input_overhead_tokens": INPUT_OVERHEAD_TOKENS,
                "timeout_seconds": REQUEST_TIMEOUT_SECONDS,
            },
            "requests": [
                {
                    "id": r.request_id,
                    "group": r.group,
                    "block": r.block,
                    "prompt_sha256": r.prompt_sha256,
                    "prompt_bytes": r.prompt_bytes,
                    "max_output_tokens": r.max_output_tokens,
                    "service_tier": r.service_tier,
                }
                for r in self.requests
            ],
        }

    def block_requests(self, block: str) -> tuple[ProbeRequest, ...]:
        return tuple(r for r in self.requests if r.block == block)


def _sha256_json(value: Any) -> str:
    raw = json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=True)
    return hashlib.sha256(raw.encode("ascii")).hexdigest()


def build_plan(model: str) -> Plan:
    """The 24-request plan. Deterministic: same model, same plan, same hash."""
    if not _WORD.fullmatch(model):
        raise ValueError("model must look like a model name")

    def rng(request_id: str) -> random.Random:
        return random.Random(f"m11-4-probe:{request_id}")

    def p1(request_id: str, text: str) -> ProbeRequest:
        return ProbeRequest(request_id, "P1", "day1", text, 64, ALLOWED_TIER)

    def p2(request_id: str, text: str, max_output: int) -> ProbeRequest:
        return ProbeRequest(request_id, "P2", "day2", text, max_output, ALLOWED_TIER)

    def p3(request_id: str, tier: str | None) -> ProbeRequest:
        text = _fit(_numbered(rng("P3"), _KO), 1024)
        return ProbeRequest(request_id, "P3", "day1", text, 64, tier)

    ko = lambda rid, size: _fit(_numbered(rng(rid), _KO), size)  # noqa: E731
    # P1-03 and P1-04 are the same prompt on purpose: the second may show cached tokens.
    p1_ten_kib = ko("P1-03", 10 * 1024)
    requests: list[ProbeRequest] = [
        p1("P1-01", ko("P1-01", 1024)),
        p1("P1-02", ko("P1-02", 1024)),
        p1("P1-03", p1_ten_kib),
        p1("P1-04", p1_ten_kib),
        p1("P1-05", ko("P1-05", 64 * 1024)),
        p1("P1-06", _fit(_numbered(rng("P1-06"), _EN), 10 * 1024)),
        p1("P1-07", _fit(_digits(rng("P1-07")), 10 * 1024)),
        p1("P1-08", _fit(_alnum(rng("P1-08")), 10 * 1024)),
        p1("P1-09", _fit(_emoji(rng("P1-09")), 4 * 1024)),
        p1("P1-10", _fit(_special(rng("P1-10")), 1024)),
        p1("P1-11", _fit(_escaped(rng("P1-11")), 10 * 1024)),
        p1("P1-12", _fit(_repeat(), 10 * 1024)),
        p2("P2-01", _LONG_ESSAY, 16),
        p2("P2-02", _LONG_ESSAY, 16),
        p2("P2-03", _LONG_ESSAY, 64),
        p2("P2-04", _LONG_ESSAY, 64),
        p2("P2-05", _LONG_ESSAY, 256),
        p2("P2-06", _LONG_ESSAY, 256),
        p2("P2-07", _REASONING, 256),
        p2("P2-08", _REASONING, 256),
        p2("P2-09", _VERY_LONG, 8192),
        p3("P3-01", ALLOWED_TIER),
        p3("P3-02", ALLOWED_TIER),
        p3("P3-03", None),  # unspecified on purpose: shows what the project's `auto` is
    ]
    plan = Plan(model=model, requests=tuple(requests))
    _check_plan(plan)
    return plan


def _check_plan(plan: Plan) -> None:
    """A plan that breaks its own limits is a bug in this file, not something to run."""
    reqs = plan.requests
    ids = [r.request_id for r in reqs]
    problems: list[str] = []
    if len(reqs) != MAX_REQUESTS or len(set(ids)) != len(ids):
        problems.append("request count or ids")
    if sum(r.prompt_bytes for r in reqs) > MAX_PROMPT_BYTES:
        problems.append("prompt bytes over the cap")
    if sum(r.max_output_tokens for r in reqs) > MAX_OUTPUT_TOKENS:
        problems.append("requested output tokens over the cap")
    if any(r.prompt_bytes > 64 * 1024 for r in reqs):
        problems.append("a prompt is larger than max_prompt_bytes")
    if any(r.block not in BLOCKS for r in reqs):
        problems.append("unknown block")
    if [r.request_id for r in reqs if r.service_tier != ALLOWED_TIER] != ["P3-03"]:
        problems.append("only P3-03 may leave the service tier unspecified")
    if problems:
        raise AssertionError("probe plan violates its own limits: " + "; ".join(problems))


def worst_case_cost_usd(
    requests: Sequence[ProbeRequest], price_input: Decimal, price_output: Decimal
) -> Decimal:
    """Prompt bytes as input tokens (the assumption under test) plus every output cap."""
    tokens_in = sum(r.prompt_bytes for r in requests)
    tokens_out = sum(r.max_output_tokens for r in requests)
    return (Decimal(tokens_in) * price_input + Decimal(tokens_out) * price_output) / _PER_MILLION


def _request_worst_case(request: ProbeRequest, price_input: Decimal, price_output: Decimal) -> Decimal:
    return worst_case_cost_usd((request,), price_input, price_output)


# ------------------------------------------------------------------------ approval gate


@dataclasses.dataclass(frozen=True, slots=True)
class Approval:
    sha256: str
    max_cost_usd: Decimal


def _decimal(value: Any, name: str) -> Decimal:
    if not isinstance(value, str):
        raise Refusal("APPROVAL_SCHEMA", f"{name} must be a decimal written as a string")
    try:
        number = Decimal(value)
    except InvalidOperation:
        raise Refusal("APPROVAL_SCHEMA", f"{name} is not a number") from None
    if not number.is_finite() or number <= 0:
        raise Refusal("APPROVAL_SCHEMA", f"{name} must be a positive finite number")
    return number


def _instant(value: Any, name: str) -> datetime:
    if not isinstance(value, str):
        raise Refusal("APPROVAL_SCHEMA", f"{name} must be an ISO timestamp with an offset")
    try:
        moment = datetime.fromisoformat(value)
    except ValueError:
        raise Refusal("APPROVAL_SCHEMA", f"{name} is not an ISO timestamp") from None
    if moment.tzinfo is None or moment.utcoffset() is None:
        raise Refusal("APPROVAL_SCHEMA", f"{name} needs a UTC offset")
    return moment.astimezone(timezone.utc)


def validate_approval(
    path: Path | None,
    *,
    plan: Plan,
    block: str,
    price_input: Decimal,
    price_output: Decimal,
    now: datetime,
) -> Approval:
    if path is None:
        raise Refusal("APPROVAL_MISSING", "--approval-file is required with --execute")
    try:
        raw = path.read_bytes()
        document = json.loads(raw)
    except OSError:
        raise Refusal("APPROVAL_UNREADABLE", "the approval file cannot be read") from None
    except ValueError:
        raise Refusal("APPROVAL_UNREADABLE", "the approval file is not valid JSON") from None
    if not isinstance(document, dict) or document.get("schema") != APPROVAL_SCHEMA:
        raise Refusal("APPROVAL_SCHEMA", f"the approval must be a {APPROVAL_SCHEMA} object")
    if document.get("plan_sha256") != plan.plan_sha256:
        raise Refusal("PLAN_HASH_MISMATCH", "the approval names a different plan")
    if document.get("block") != block:
        raise Refusal("BLOCK_MISMATCH", "the approval is for a different block")
    if document.get("model") != plan.model:
        raise Refusal("MODEL_MISMATCH", "the approval is for a different model")
    approver = document.get("approved_by")
    if not isinstance(approver, str) or not approver.strip():
        raise Refusal("APPROVAL_SCHEMA", "approved_by must name the approver")
    if document.get("dedicated_probe_key_attested") is not True:
        raise Refusal("KEY_NOT_ATTESTED", "the approval does not attest a dedicated probe key")
    approved_at = _instant(document.get("approved_at"), "approved_at")
    valid_until = _instant(document.get("valid_until"), "valid_until")
    if approved_at > now:
        raise Refusal("NOT_YET_VALID", "the approval is dated in the future")
    if valid_until <= now:
        raise Refusal("EXPIRED", "the approval has expired")
    if valid_until - approved_at > MAX_APPROVAL_VALIDITY:
        raise Refusal("VALIDITY_TOO_LONG", "an approval may be valid for at most 7 days")
    if _decimal(document.get("price_input_usd_per_mtok"), "price_input_usd_per_mtok") != price_input or (
        _decimal(document.get("price_output_usd_per_mtok"), "price_output_usd_per_mtok") != price_output
    ):
        raise Refusal("PRICE_MISMATCH", "the prices on the command line differ from the approved ones")
    max_cost = _decimal(document.get("max_cost_usd"), "max_cost_usd")
    worst = worst_case_cost_usd(plan.block_requests(block), price_input, price_output)
    if max_cost < worst:
        raise Refusal("COST_NOT_COVERED", "the approved maximum cost is below this block's worst case")
    return Approval(sha256=hashlib.sha256(raw).hexdigest(), max_cost_usd=min(max_cost, COST_CEILING_USD))


# ----------------------------------------------------------------------- reading answers


def _count(value: Any) -> int | None:
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        return None
    return value


def _word(value: Any, shape: re.Pattern[str] = _WORD) -> str | None:
    """A string only if it has the expected fixed shape; anything free-form becomes None."""
    if isinstance(value, str) and shape.fullmatch(value):
        return value
    return None


def _field(obj: Any, name: str) -> Any:
    try:
        return getattr(obj, name, None)
    except Exception:
        return None


def extract_observation(response: Any) -> dict[str, Any]:
    """Only numbers and fixed words leave a response. Nothing free-form is kept."""
    usage = _field(response, "usage")
    input_tokens = _count(_field(usage, "input_tokens"))
    output_tokens = _count(_field(usage, "output_tokens"))
    if input_tokens is None or output_tokens is None:
        input_tokens = output_tokens = None
    return {
        "response_status": _word(_field(response, "status"), _ENUM),
        "incomplete_reason": _word(_field(_field(response, "incomplete_details"), "reason"), _ENUM),
        "response_model": _word(_field(response, "model")),
        "response_service_tier": _word(_field(response, "service_tier"), _ENUM),
        "input_tokens": input_tokens,
        "output_tokens": output_tokens,
        "cached_tokens": _count(_field(_field(usage, "input_tokens_details"), "cached_tokens")),
        "reasoning_tokens": _count(_field(_field(usage, "output_tokens_details"), "reasoning_tokens")),
    }


def classify_error(exc: BaseException) -> dict[str, Any]:
    status = getattr(exc, "status_code", None)
    status = status if isinstance(status, int) and not isinstance(status, bool) else None
    name = type(exc).__name__
    return {
        "http_status": status,
        "error_class": name if _IDENT.fullmatch(name) else "Exception",
        # No HTTP status = no answer reached us (timeout, connection): billing is unknown.
        "transient": status is None or status >= 500,
    }


# ------------------------------------------------------------------------------ the run


@dataclasses.dataclass(slots=True)
class Spent:
    """What has been sent so far, across both blocks of this plan. Unknown counts as worst case."""

    requests: int = 0
    prompt_bytes: int = 0
    requested_output: int = 0
    input_bound: int = 0  # measured input tokens, or prompt bytes when nothing was measured
    output_bound: int = 0
    cost_bound: Decimal = Decimal(0)
    measured_cost: Decimal = Decimal(0)
    unmeasured: int = 0

    def add_sent(self, request: ProbeRequest) -> None:
        self.requests += 1
        self.prompt_bytes += request.prompt_bytes
        self.requested_output += request.max_output_tokens


def load_prior(out_dir: Path, plan: Plan, block: str, prices: tuple[Decimal, Decimal]) -> Spent:
    """What the other block of the same plan already spent, from its recorded results."""
    spent = Spent()
    for other in BLOCKS:
        if other == block:
            continue
        path = out_dir / f"results-{other}.jsonl"
        if not path.exists():
            continue
        by_id = {r.request_id: r for r in plan.requests}
        for line in path.read_text(encoding="utf-8").splitlines():
            try:
                record = json.loads(line)
            except ValueError:
                continue
            if not isinstance(record, dict) or record.get("plan_sha256") != plan.plan_sha256:
                continue
            request = by_id.get(record.get("request_id"))
            if request is None:
                continue
            spent.add_sent(request)
            _account(spent, request, record, prices)
    return spent


def _account(spent: Spent, request: ProbeRequest, record: Mapping[str, Any], prices: tuple[Decimal, Decimal]) -> None:
    price_input, price_output = prices
    tokens_in, tokens_out = record.get("input_tokens"), record.get("output_tokens")
    if isinstance(tokens_in, int) and isinstance(tokens_out, int):
        spent.input_bound += tokens_in
        spent.output_bound += tokens_out
        cost = (Decimal(tokens_in) * price_input + Decimal(tokens_out) * price_output) / _PER_MILLION
        spent.measured_cost += cost
        spent.cost_bound += cost
    else:
        spent.unmeasured += 1
        spent.input_bound += request.prompt_bytes
        spent.output_bound += request.max_output_tokens
        spent.cost_bound += _request_worst_case(request, price_input, price_output)


def request_kwargs(model: str, request: ProbeRequest) -> dict[str, Any]:
    """The same shape the service sends (`OpenAIResponsesLLM.generate`), plus the tier."""
    kwargs: dict[str, Any] = {
        "model": model,
        "input": [{"role": "user", "content": request.text}],
        "max_output_tokens": request.max_output_tokens,
        "store": False,
    }
    if request.service_tier is not None:
        kwargs["service_tier"] = request.service_tier
    return kwargs


def _violation(request: ProbeRequest, observation: Mapping[str, Any]) -> str | None:
    tokens_in, tokens_out = observation["input_tokens"], observation["output_tokens"]
    if request.group == "P1" and tokens_in is not None and tokens_in > request.prompt_bytes + INPUT_OVERHEAD_TOKENS:
        return "SC1_INPUT_ABOVE_BYTES"
    if tokens_out is not None and tokens_out > request.max_output_tokens:
        return "SC2_OUTPUT_ABOVE_CAP"
    reasoning = observation["reasoning_tokens"]
    if tokens_out is not None and reasoning is not None and reasoning > tokens_out:
        return "SC2_REASONING_ABOVE_OUTPUT"
    if request.service_tier == ALLOWED_TIER and observation["response_service_tier"] != ALLOWED_TIER:
        return "SC3_TIER_NOT_DEFAULT"
    return None


@dataclasses.dataclass(slots=True)
class RunResult:
    status: str  # COMPLETED / STOPPED
    stop_reason: str | None
    records: list[dict[str, Any]]
    unsent: list[str]
    spent: Spent


def run_block(
    plan: Plan,
    block: str,
    client: Any,
    *,
    prices: tuple[Decimal, Decimal],
    cost_ceiling: Decimal,
    results_path: Path,
    prior: Spent,
    now: Callable[[], datetime],
    clock: Callable[[], float] = time.monotonic,
    progress: Callable[[str], None] = lambda _line: None,
) -> RunResult:
    """Send the block's requests one at a time, stopping at the first reason to stop."""
    price_input, price_output = prices
    requests = plan.block_requests(block)
    spent = dataclasses.replace(prior)
    records: list[dict[str, Any]] = []
    consecutive_transient = 0
    stop: str | None = None
    sent_ids: list[str] = []

    with open(results_path, "x", encoding="utf-8") as sink:
        for request in requests:
            # --- before sending: would this request break a limit even at its worst case?
            worst = _request_worst_case(request, price_input, price_output)
            if spent.requests + 1 > MAX_REQUESTS:
                stop = "PRESEND_REQUEST_CAP"
            elif spent.prompt_bytes + request.prompt_bytes > MAX_PROMPT_BYTES:
                stop = "PRESEND_BYTES_CAP"
            elif spent.requested_output + request.max_output_tokens > MAX_OUTPUT_TOKENS:
                stop = "PRESEND_OUTPUT_CAP"
            elif spent.cost_bound + worst > cost_ceiling:
                stop = "PRESEND_COST_CAP"
            if stop:
                break

            spent.add_sent(request)
            sent_ids.append(request.request_id)
            started_at = now()
            began = clock()
            record: dict[str, Any] = {
                "plan_sha256": plan.plan_sha256,
                "block": block,
                "request_id": request.request_id,
                "group": request.group,
                "prompt_sha256": request.prompt_sha256,
                "prompt_bytes": request.prompt_bytes,
                "requested_model": plan.model,
                "requested_service_tier": request.service_tier,
                "max_output_tokens": request.max_output_tokens,
                "started_at": started_at.astimezone(timezone.utc).isoformat(),
            }
            violation: str | None = None
            try:
                response = client.responses.create(**request_kwargs(plan.model, request))
            except Exception as exc:  # noqa: BLE001 - only the class name and status are kept
                error = classify_error(exc)
                record.update(outcome="error", http_status=error["http_status"], error_class=error["error_class"])
                consecutive_transient = consecutive_transient + 1 if error["transient"] else 0
                if error["http_status"] is not None and 400 <= error["http_status"] < 500:
                    stop = "HTTP_429" if error["http_status"] == 429 else f"HTTP_{error['http_status']}"
                elif consecutive_transient >= 2:
                    stop = "CONSECUTIVE_TRANSIENT_ERRORS"
            else:
                consecutive_transient = 0
                observation = extract_observation(response)
                record.update(outcome="response", http_status=200, **observation)
                violation = _violation(request, observation)
                if violation:
                    stop = violation
            record["elapsed_ms"] = round((clock() - began) * 1000, 2)
            _account(spent, request, record, prices)
            sink.write(json.dumps(record, sort_keys=True) + "\n")
            sink.flush()
            records.append(record)
            progress(f"{request.request_id}: {record['outcome']}")

            if stop is None:
                if spent.input_bound > MAX_PROMPT_BYTES or spent.output_bound > MAX_OUTPUT_TOKENS:
                    stop = "TOKEN_CAP"
                elif spent.cost_bound >= cost_ceiling:
                    stop = "COST_CAP"
            if stop:
                break

    unsent = [r.request_id for r in requests if r.request_id not in set(sent_ids)]
    return RunResult(
        status="STOPPED" if stop else "COMPLETED",
        stop_reason=stop,
        records=records,
        unsent=unsent,
        spent=spent,
    )


# ---------------------------------------------------------------------- success criteria


def evaluate(plan: Plan, block: str, records: Sequence[Mapping[str, Any]]) -> dict[str, dict[str, Any]]:
    """Judge SC-1..SC-4, SC-9, SC-10 from this block. SC-5..SC-8 need the dashboard."""
    by_id = {r.request_id: r for r in plan.requests}
    answered = [r for r in records if r.get("outcome") == "response"]
    with_usage = [r for r in answered if isinstance(r.get("input_tokens"), int)]
    in_block = {r.request_id for r in plan.block_requests(block)}

    def judge(applies: bool, passed: bool, complete: bool) -> str:
        if not applies:
            return "N/A"
        if not passed:
            return "FAIL"
        return "PASS" if complete else "INCOMPLETE"

    criteria: dict[str, dict[str, Any]] = {}

    p1 = [r for r in with_usage if by_id[r["request_id"]].group == "P1"]
    p1_expected = {i for i in in_block if by_id[i].group == "P1"}
    ratios = [Decimal(r["prompt_bytes"]) / Decimal(r["input_tokens"]) for r in p1 if r["input_tokens"]]
    criteria["SC-1"] = {
        "status": judge(
            bool(p1_expected),
            all(r["input_tokens"] <= r["prompt_bytes"] + INPUT_OVERHEAD_TOKENS for r in p1),
            {r["request_id"] for r in p1} == p1_expected,
        ),
        "checked": len(p1),
        "min_bytes_per_token": str(min(ratios)) if ratios else None,
    }

    p2_expected = {i for i in in_block if by_id[i].group == "P2"}
    capped = [
        r for r in answered
        if r["request_id"] in {f"P2-0{n}" for n in range(1, 7)}
        and r.get("response_status") == "incomplete"
        and r.get("incomplete_reason") == "max_output_tokens"
    ]
    cap_ok = all(r["output_tokens"] <= r["max_output_tokens"] for r in with_usage)
    reasoning_ok = all(
        r["reasoning_tokens"] <= r["output_tokens"] for r in with_usage if r.get("reasoning_tokens") is not None
    )
    criteria["SC-2"] = {
        "status": judge(
            bool(p2_expected),
            cap_ok and reasoning_ok and (len(capped) >= 4 or {r["request_id"] for r in answered} < p2_expected),
            {r["request_id"] for r in answered} >= p2_expected,
        ),
        "cap_exercised": len(capped),
    }

    tier_ok = all(
        r.get("response_service_tier") == ALLOWED_TIER
        for r in answered
        if by_id[r["request_id"]].service_tier == ALLOWED_TIER
    )
    p3_expected = {i for i in in_block if by_id[i].group == "P3" and by_id[i].service_tier == ALLOWED_TIER}
    criteria["SC-3"] = {
        "status": judge(
            bool(in_block),
            tier_ok and not any(r.get("http_status") == 400 for r in records),
            {r["request_id"] for r in answered} >= {i for i in in_block if by_id[i].service_tier == ALLOWED_TIER}
            and p3_expected <= {r["request_id"] for r in answered},
        ),
        "unspecified_tier_observed": next(
            (r.get("response_service_tier") for r in answered if r["request_id"] == "P3-03"), None
        ),
    }

    criteria["SC-4"] = {
        "status": judge(
            bool(in_block),
            all(isinstance(r.get("cached_tokens"), int) for r in with_usage),
            len(with_usage) == len(in_block),
        )
    }
    criteria["SC-9"] = {
        "status": "INFO",
        "response_models": sorted({r["response_model"] for r in answered if r.get("response_model")}),
    }
    sent = len(records)
    criteria["SC-10"] = {
        "status": "PASS" if sent <= len(in_block) and all(r["request_id"] in in_block for r in records) else "FAIL"
    }
    for name in ("SC-5", "SC-6", "SC-7", "SC-8"):
        criteria[name] = {"status": "PENDING_MANUAL", "needs": "provider dashboard, read at least 24 h after the block"}
    return criteria


# ------------------------------------------------------------------------------ the CLI


def _build_real_client(timeout: float) -> Any:
    """The only place that touches the OpenAI SDK. Reached only after every gate passed."""
    import openai  # noqa: PLC0415 - deliberately lazy

    # The key is read from OPENAI_API_KEY by the SDK; this tool never reads or prints it.
    return openai.OpenAI(timeout=timeout, max_retries=0)


def _price(text: str, name: str) -> Decimal:
    try:
        value = Decimal(text)
    except InvalidOperation:
        raise argparse.ArgumentTypeError(f"{name} must be a number") from None
    if not value.is_finite() or value <= 0:
        raise argparse.ArgumentTypeError(f"{name} must be positive")
    return value


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="budget_probe.py",
        description="M11-4 probe plan: dry-run by default; --execute needs an approval file.",
    )
    parser.add_argument("--model", required=True, help="model name; part of the plan hash, no default")
    parser.add_argument("--block", choices=(*BLOCKS, "all"), default="all")
    parser.add_argument("--price-input", type=lambda t: _price(t, "--price-input"), metavar="USD_PER_1M")
    parser.add_argument("--price-output", type=lambda t: _price(t, "--price-output"), metavar="USD_PER_1M")
    parser.add_argument("--execute", action="store_true", help="send the requests (needs --approval-file)")
    parser.add_argument("--approval-file", type=Path)
    parser.add_argument("--out-dir", type=Path, default=DEFAULT_OUT_DIR)
    parser.add_argument("--json", action="store_true", help="print the dry-run as JSON")
    return parser


def _plan_view(plan: Plan, block: str, prices: tuple[Decimal | None, Decimal | None]) -> dict[str, Any]:
    chosen = plan.requests if block == "all" else plan.block_requests(block)
    price_input, price_output = prices
    cost = (
        None
        if price_input is None or price_output is None
        else str(worst_case_cost_usd(chosen, price_input, price_output))
    )
    return {
        "dry_run": True,
        "api_calls_made": 0,
        "model": plan.model,
        "plan_sha256": plan.plan_sha256,
        "block": block,
        "requests": len(chosen),
        "prompt_bytes": sum(r.prompt_bytes for r in chosen),
        "requested_output_tokens": sum(r.max_output_tokens for r in chosen),
        "caps": plan.canonical()["caps"],
        "worst_case_cost_usd": cost,
        "list": [
            {
                "id": r.request_id,
                "block": r.block,
                "prompt_bytes": r.prompt_bytes,
                "max_output_tokens": r.max_output_tokens,
                "service_tier": r.service_tier,
                "prompt_sha256_prefix": r.prompt_sha256[:12],
            }
            for r in chosen
        ],
    }


def _print_dry_run(view: Mapping[str, Any], out: TextIO, as_json: bool) -> None:
    if as_json:
        out.write(json.dumps(view, indent=2, sort_keys=True) + "\n")
        return
    out.write("DRY RUN - no API call was made, no client was built, nothing was written.\n")
    out.write(f"model            {view['model']}\n")
    out.write(f"plan_sha256      {view['plan_sha256']}\n")
    out.write(f"block            {view['block']}\n")
    out.write(f"requests         {view['requests']}\n")
    out.write(f"prompt bytes     {view['prompt_bytes']}\n")
    out.write(f"output tokens    {view['requested_output_tokens']} (requested caps)\n")
    cost = view["worst_case_cost_usd"]
    out.write(
        "worst-case cost  "
        + (f"${cost}" if cost else "not computed (give --price-input and --price-output)")
        + f"; ceiling ${COST_CEILING_USD}\n"
    )
    for row in view["list"]:
        tier = row["service_tier"] or "(unspecified)"
        out.write(
            f"  {row['id']}  {row['block']}  {row['prompt_bytes']:>6} B  max_out {row['max_output_tokens']:>4}"
            f"  tier {tier}  sha {row['prompt_sha256_prefix']}\n"
        )
    out.write(
        "To execute a block: --execute --block day1|day2 --approval-file <file written by the approver>"
        " --price-input … --price-output …\n"
    )


def main(
    argv: Sequence[str] | None = None,
    *,
    env: Mapping[str, str] | None = None,
    now: Callable[[], datetime] | None = None,
    stdout: TextIO | None = None,
    stderr: TextIO | None = None,
    client_factory: Callable[[float], Any] | None = None,
) -> int:
    out = stdout if stdout is not None else sys.stdout
    err = stderr if stderr is not None else sys.stderr
    environ = os.environ if env is None else env
    clock_now = now if now is not None else (lambda: datetime.now(timezone.utc))
    try:
        args = _parser().parse_args(argv)
    except SystemExit as exit_:
        return EXIT_REFUSED if exit_.code else EXIT_OK
    try:
        plan = build_plan(args.model)
    except ValueError:
        err.write("refused [MODEL]: --model does not look like a model name\n")
        return EXIT_REFUSED

    if not args.execute:
        view = _plan_view(plan, args.block, (args.price_input, args.price_output))
        _print_dry_run(view, out, args.json)
        return EXIT_OK

    try:
        return _execute(args, plan, environ, clock_now, out, client_factory)
    except Refusal as refusal:
        err.write(f"refused [{refusal.code}]: {refusal.message}\n")
        return EXIT_REFUSED
    except Exception as exc:  # noqa: BLE001 - never print a message that could carry input data
        err.write(f"failed: {type(exc).__name__}\n")
        return EXIT_REFUSED


def _execute(
    args: argparse.Namespace,
    plan: Plan,
    environ: Mapping[str, str],
    clock_now: Callable[[], datetime],
    out: TextIO,
    client_factory: Callable[[float], Any] | None,
) -> int:
    # Every refusal below happens before a client exists and before any file is written.
    if args.block not in BLOCKS:
        raise Refusal("BLOCK_REQUIRED", "--execute needs --block day1 or --block day2")
    if args.price_input is None or args.price_output is None:
        raise Refusal("PRICES_REQUIRED", "--execute needs --price-input and --price-output (none is built in)")
    prices = (args.price_input, args.price_output)
    approval = validate_approval(
        args.approval_file,
        plan=plan,
        block=args.block,
        price_input=prices[0],
        price_output=prices[1],
        now=clock_now(),
    )
    if environ.get("DASK_ENVIRONMENT", "").strip().lower() == "production":
        raise Refusal("ENV_PRODUCTION", "the probe never runs where DASK_ENVIRONMENT=production")
    if not environ.get("OPENAI_API_KEY"):
        raise Refusal("API_KEY_MISSING", "OPENAI_API_KEY is not set (the probe uses its own key)")
    results_path = args.out_dir / f"results-{args.block}.jsonl"
    if results_path.exists():
        raise Refusal("ALREADY_RUN", "this block already has results; move them away and re-approve to run again")

    prior = load_prior(args.out_dir, plan, args.block, prices)
    factory = client_factory if client_factory is not None else _build_real_client
    client = factory(REQUEST_TIMEOUT_SECONDS)
    args.out_dir.mkdir(parents=True, exist_ok=True)  # only now: a refusal leaves nothing behind

    started = clock_now()
    result = run_block(
        plan,
        args.block,
        client,
        prices=prices,
        cost_ceiling=approval.max_cost_usd,
        results_path=results_path,
        prior=prior,
        now=clock_now,
        progress=lambda line: out.write(line + "\n"),
    )
    criteria = evaluate(plan, args.block, result.records)
    summary = {
        "schema": "m11-4-budget-probe-summary-v1",
        "plan_sha256": plan.plan_sha256,
        "block": args.block,
        "model": plan.model,
        "status": result.status,
        "stop_reason": result.stop_reason,
        "approval_sha256": approval.sha256,
        "started_at": started.astimezone(timezone.utc).isoformat(),
        "finished_at": clock_now().astimezone(timezone.utc).isoformat(),
        "requests_planned": len(plan.block_requests(args.block)),
        "requests_sent": len(result.records),
        "requests_unsent": result.unsent,
        "prompt_bytes_sent_all_blocks": result.spent.prompt_bytes,
        "requested_output_tokens_all_blocks": result.spent.requested_output,
        "measured_cost_usd": str(result.spent.measured_cost),
        "cost_bound_usd": str(result.spent.cost_bound),
        "cost_ceiling_usd": str(approval.max_cost_usd),
        "unmeasured_requests": result.spent.unmeasured,
        "criteria": criteria,
    }
    (args.out_dir / f"summary-{args.block}.json").write_text(
        json.dumps(summary, indent=2, sort_keys=True) + "\n", encoding="utf-8"
    )
    out.write(
        f"{result.status}"
        + (f" ({result.stop_reason})" if result.stop_reason else "")
        + f": {len(result.records)}/{summary['requests_planned']} sent, cost bound ${result.spent.cost_bound}\n"
    )
    failed = [name for name, item in criteria.items() if item["status"] == "FAIL"]
    if failed:
        out.write("criteria failed: " + ", ".join(failed) + "\n")
    return EXIT_OK if result.status == "COMPLETED" and not failed else EXIT_STOPPED


if __name__ == "__main__":
    raise SystemExit(main())
