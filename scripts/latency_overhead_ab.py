#!/usr/bin/env python3
"""A/B harness: what does `DASK_LATENCY_LOG_ENABLED` cost a chat request? (M10-L4)

    python -m scripts.latency_overhead_ab run     --out DIR [--matrix main|sink]
    python -m scripts.latency_overhead_ab analyze --in DIR --json OUT.json --markdown OUT.md
    python -m scripts.latency_overhead_ab microbench

Run it from the repository root with the project's virtualenv. The protocol, the
populations, the measurement boundaries and the acceptance criteria are owned by
`docs/proposals/m10-latency-overhead-ab-design.md` (fixed before any comparison was
looked at); this module implements them and does not restate their reasoning.

What it is: an **in-process ASGI** benchmark. One run is one fresh Python process that
builds the production application (`create_app` over the production wiring) with a
deterministic fake embedding and fake LLM, sends a fixed request sequence through
`httpx.ASGITransport` and records what the client saw. Nothing listens on a port, no
external API is called (sockets cannot connect: see `block_network`), and the
operational `dask.service` is never contacted.

What it is not: a measurement of real users, real providers, a real network or
journald. See the design's §1 and §5 and the generated report's limitations.

Standard library plus what the repository already depends on (`httpx` is the
`TestClient` backend). No new dependency.
"""

from __future__ import annotations

import argparse
import asyncio
import dataclasses
import gc
import hashlib
import importlib.metadata
import io
import itertools
import json
import logging
import math
import os
import platform
import random
import resource
import socket
import statistics
import subprocess
import sys
import threading
import time
from collections import Counter
from pathlib import Path
from typing import Any

try:  # run as `python -m scripts.latency_overhead_ab`
    from scripts import latency_report as lr
except ImportError:  # pragma: no cover - run as a plain script from scripts/
    import latency_report as lr  # type: ignore[no-redef]

__all__ = [
    "ARMS",
    "CRITERIA",
    "RequestSpec",
    "analyze_runs",
    "build_schedule",
    "build_sequence",
    "evaluate_gates",
    "normalize_response",
    "summarize",
]

REPO_ROOT = Path(__file__).resolve().parent.parent
DESIGN_DOC = REPO_ROOT / "docs" / "proposals" / "m10-latency-overhead-ab-design.md"
CHAT_PATH = "/api/v1/chat"
CONVERSATIONS_PATH = "/api/v1/conversations"
OWNER = "owner_ab"
SEED = 20261022

# ------------------------------------------------------------------ protocol
# These numbers are the design document's. `tests_app/test_latency_overhead_ab.py` fails if
# the document and this table disagree.

CONCURRENCIES = (1, 4, 16, 32)
PROFILES = {
    "cpu": {"embedding_delay_ms": 0.0, "llm_delay_ms": 0.0},
    "sleep": {"embedding_delay_ms": 2.0, "llm_delay_ms": 5.0},
}
REQUESTS = {
    "sleep": {1: 1000, 4: 2400, 16: 6000, 32: 8000},
    "cpu": {1: 4000, 4: 8000, 16: 8000, 32: 8000},
}
WARMUP_REQUESTS = 400
MAIN_REPS = 6
SINK_REPS = 3
MIX = (("first", 70), ("followup", 18), ("replay", 8), ("reject", 4))
EXPECTED_STATUS = {"first": 200, "followup": 200, "replay": 200, "reject": 404}
INDEX_CHUNKS = 201
ARMS = ("off_a", "off_b", "on")
SINKS = ("file", "memory", "null", "pipe")
SINK_CELLS = (("sleep", 1), ("sleep", 16))
PINNED_CPUS = (12, 14)
QUIET_BUSY_MAX = 0.15
QUIET_WAIT_MAX_S = 30.0
COOLDOWN_S = 2.0

CRITERIA = {
    "g3a_p50_abs_ms": 0.30,
    "g3a_p95_abs_ms": 0.50,
    "g3b_cpu_per_request_abs_ms": 0.30,
    "g3c_p50_rel_pct": 5.0,
    "g3c_p95_rel_pct": 10.0,
    "g3c_concurrencies": (1, 4),
}

# Cells where a closed loop saturates the process: reported, never gated (design §6.1).
def is_saturation_cell(profile: str, concurrency: int) -> bool:
    return concurrency >= 16 or (profile == "cpu" and concurrency >= 4)


QUERIES = (
    "귀사 시간", "생활관 귀사 시간은 언제인가요", "학교 안내 문서 3번 규정", "항목 12 학교 안내",
    "방과후 수강료 납부 기한", "규정 제45조 내용", "학교 안내 문서 7번 사항", "항목 88 문서",
    "급식 신청 방법", "학교 안내 문서 11번 규정은", "제120조 사항 알려줘", "항목 150 규정",
    "전학 절차 안내", "학교 안내 문서 5번", "항목 33 내용", "규정 제9조",
    "학사일정 확인", "학교 안내 문서 2번 규정 제7조", "항목 199 사항", "귀사 규정",
    "상담 신청", "학교 안내 문서 12번 사항", "항목 64 안내", "제77조 규정",
)
ANSWER = "귀사 시간은 오후 10시입니다."
CONTEXTUALIZED = "생활관 귀사 시간 안내"


# ----------------------------------------------------------------- sequences


@dataclasses.dataclass(frozen=True)
class RequestSpec:
    index: int
    kind: str  # first | followup | replay | reject
    query: str
    turn_id: str
    setup_query: str | None = None  # the earlier turn of a followup / replay
    setup_turn_id: str | None = None
    conversation_ref: str | None = None  # reject only: a conversation that does not exist

    @property
    def expected_status(self) -> int:
        return EXPECTED_STATUS[self.kind]

    @property
    def needs_conversation(self) -> bool:
        return self.kind != "reject"


def _turn_id(seed: int, tag: str, index: int, part: str) -> str:
    return "turn_" + hashlib.sha256(f"{seed}:{tag}:{index}:{part}".encode()).hexdigest()[:32]


def build_sequence(n: int, seed: int, tag: str) -> list[RequestSpec]:
    """The request list of one cell: same `(n, seed, tag)` gives byte-identical specs."""
    rng = random.Random(f"{seed}:{tag}")
    weights = [w for _, w in MIX]
    counts = [n * w // sum(weights) for w in weights]
    counts[0] += n - sum(counts)
    kinds = [k for (k, _), c in zip(MIX, counts, strict=True) for _ in range(c)]
    rng.shuffle(kinds)
    specs = []
    for index, kind in enumerate(kinds):
        query = rng.choice(QUERIES)
        if kind == "first":
            specs.append(RequestSpec(index, kind, query, _turn_id(seed, tag, index, "t")))
        elif kind == "followup":
            specs.append(
                RequestSpec(
                    index, kind, rng.choice(QUERIES), _turn_id(seed, tag, index, "t"),
                    setup_query=query, setup_turn_id=_turn_id(seed, tag, index, "s"),
                )
            )
        elif kind == "replay":
            turn = _turn_id(seed, tag, index, "s")
            specs.append(
                RequestSpec(index, kind, query, turn, setup_query=query, setup_turn_id=turn)
            )
        else:
            specs.append(
                RequestSpec(
                    index, kind, query, _turn_id(seed, tag, index, "t"),
                    conversation_ref=f"conv_missing_{tag}_{index}",
                )
            )
    return specs


def sequence_digest(specs: list[RequestSpec]) -> str:
    payload = json.dumps([dataclasses.asdict(s) for s in specs], sort_keys=True, ensure_ascii=False)
    return hashlib.sha256(payload.encode()).hexdigest()


def normalize_response(status: int, body: bytes, slots: dict[str, int]) -> str:
    """A digest of a response that ignores what differs by design between runs.

    The conversation id is server-generated, so it is replaced by the slot the harness
    created it for; `request_id` is random per request. Everything else — status, answer,
    citations, error code and message — must be identical in every run of a cell.
    """
    try:
        data: Any = json.loads(body)
    except ValueError:
        data = {"__raw__": hashlib.sha256(body).hexdigest()}

    def walk(node: Any) -> Any:
        if isinstance(node, dict):
            out = {}
            for key, value in node.items():
                if key == "request_id":
                    continue
                if key == "conversation_id" and isinstance(value, str):
                    out[key] = f"slot:{slots[value]}" if value in slots else value
                else:
                    out[key] = walk(value)
            return out
        if isinstance(node, list):
            return [walk(v) for v in node]
        return node

    canonical = json.dumps([status, walk(data)], sort_keys=True, ensure_ascii=False)
    return hashlib.sha256(canonical.encode()).hexdigest()[:16]


# ----------------------------------------------------------------- statistics


def summarize(values: list[float]) -> dict:
    """n / mean / p50 / p95 / max with the latency tool's nearest-rank definition."""
    ordered = sorted(values)
    n = len(ordered)
    if not n:
        return {"n": 0, "mean": None, "p50": None, "p95": None, "max": None}
    return {
        "n": n,
        "mean": statistics.fmean(ordered),
        "p50": lr.nearest_rank(ordered, 50),
        "p95": lr.nearest_rank(ordered, 95) if n >= lr.MIN_P95_SAMPLES else None,
        "max": ordered[-1],
    }


# ----------------------------------------------------------------------- sinks


class _MemoryHandler(logging.Handler):
    def __init__(self) -> None:
        super().__init__(logging.DEBUG)
        self.lines: list[str] = []

    def emit(self, record: logging.LogRecord) -> None:
        self.lines.append(self.format(record))


class Sink:
    """One log destination for a phase. `kind` is the vocabulary of design §5."""

    def __init__(self, kind: str, path: Path) -> None:
        from dask.log import JsonFormatter

        self.kind, self.path = kind, path
        self._proc: subprocess.Popen | None = None
        self._stream: io.TextIOWrapper | None = None
        self._out: Any = None
        if kind == "file":
            self.handler: logging.Handler = logging.FileHandler(path, encoding="utf-8")
        elif kind == "memory":
            self.handler = _MemoryHandler()
        elif kind == "null":
            self.handler = logging.NullHandler()
        elif kind == "pipe":
            self._out = open(path, "wb")  # noqa: SIM115 - closed in close()
            self._proc = subprocess.Popen(["cat"], stdin=subprocess.PIPE, stdout=self._out)
            assert self._proc.stdin is not None
            self._stream = io.TextIOWrapper(
                self._proc.stdin, encoding="utf-8", line_buffering=True
            )
            self.handler = logging.StreamHandler(self._stream)
        else:
            raise ValueError(f"unknown sink {kind!r}")
        if kind != "null":
            self.handler.setFormatter(JsonFormatter())

    @property
    def counts_lines(self) -> bool:
        return self.kind != "null"

    def install(self) -> None:
        root = logging.getLogger()
        for existing in list(root.handlers):
            root.removeHandler(existing)
        root.addHandler(self.handler)

    def close(self) -> None:
        root = logging.getLogger()
        root.removeHandler(self.handler)
        if self.kind == "memory":
            self.path.write_text("".join(f"{line}\n" for line in self.handler.lines), "utf-8")
        elif self.kind == "pipe":
            assert self._stream is not None and self._proc is not None
            self._stream.close()  # flushes and closes the pipe: `cat` sees EOF
            self._proc.wait(timeout=30)
            self._out.close()
        self.handler.close()


# ---------------------------------------------------------------------- world


def block_network() -> None:
    """Refuse every outbound connect in this process (no external call can happen)."""

    def refuse(self, *args, **kwargs):  # noqa: ANN001
        raise OSError("latency_overhead_ab: outbound connections are blocked")

    socket.socket.connect = refuse  # type: ignore[method-assign]
    socket.socket.connect_ex = refuse  # type: ignore[method-assign]


def _make_world(arm_on: bool, profile: str):
    """The production application over deterministic fakes. Only the flag differs by arm."""
    from collections.abc import Sequence

    from dask.ai.input import AIInput
    from dask.ai.retrieval.contextualization import build_contextualization_prompt
    from dask.ai.retrieval.evidence import SourceRef
    from dask.ai.retrieval.locations import CharSpan, PageLocation
    from dask.api.app import create_app
    from dask.composition_root import Settings
    from dask.composition_root.wiring import (
        build_chat_use_case,
        build_conversation_service,
        build_stack,
    )
    from dask.infrastructure.search.in_memory_exact import InMemoryExactSearchIndex

    cfg = PROFILES[profile]
    prefix = build_contextualization_prompt(AIInput(original_query="-")).split("\n", 1)[0]

    class FakeEmbedding:
        """Deterministic hashing encoder; the query call can be made to wait."""

        dimension = 64

        def _vector(self, text: str) -> list[float]:
            counts = [0.0] * self.dimension
            for token in text.split():
                counts[hashlib.sha256(token.encode()).digest()[0] % self.dimension] += 1.0
            if not any(counts):
                counts[0] = 1.0
            return counts

        def embed_documents(self, texts: Sequence[str]) -> Sequence[Sequence[float]]:
            return [self._vector(t) for t in texts]

        def embed_query(self, text: str) -> Sequence[float]:
            if cfg["embedding_delay_ms"]:
                time.sleep(cfg["embedding_delay_ms"] / 1000)
            return self._vector(text)

    class FakeLLM:
        """Cites every evidence id the prompt offered; answers contextualization fixedly."""

        def generate(self, prompt: str) -> str:
            if cfg["llm_delay_ms"]:
                time.sleep(cfg["llm_delay_ms"] / 1000)
            if prompt.startswith(prefix):
                return json.dumps(
                    {"uses_context": True, "contextualized_query": CONTEXTUALIZED},
                    ensure_ascii=False,
                )
            ids = [
                line.split("id=", 1)[1].split(" ", 1)[0].rstrip(">")
                for line in prompt.splitlines()
                if line.startswith("<<<EVIDENCE id=")
            ]
            return json.dumps({"answer": ANSWER, "evidence_ids": ids}, ensure_ascii=False)

    @dataclasses.dataclass(frozen=True)
    class Chunk:
        chunk_id: str
        document_id: str
        content: str

    settings = Settings(
        app_name="latency-ab",
        environment="test",
        log_level="INFO",
        log_format="json",
        admin_bearer_secret="A" * 43,
        public_rate_limit_requests=10**9,
        latency_log_enabled=arm_on,
    )
    embedding = FakeEmbedding()
    index = InMemoryExactSearchIndex()
    stack = build_stack(settings, embedding=embedding, search_index=index, llm=FakeLLM())
    chunks, metadata = [], []
    for i in range(INDEX_CHUNKS):
        chunks.append(
            Chunk(f"c{i}", f"doc{i // 4}", f"항목{i} 학교 안내 문서 {i % 13}번 규정 제{i}조 내용 {i * 7 % 31} 사항")
        )
        metadata.append(
            {
                "source": SourceRef(
                    source_type="PDF", title=f"문서 {i // 4}", source_name=f"d{i // 4}.pdf",
                    source_uri=None,
                ),
                "source_location": PageLocation(page=1, span=CharSpan(0, 20)),
            }
        )
    index.index(chunks, embedding.embed_documents([c.content for c in chunks]), metadata)
    index.mark_ready()
    conversations = build_conversation_service()
    chat = build_chat_use_case(conversations, stack.pipeline, settings=settings)
    return create_app(settings, conversations=conversations, chat=chat)


# ---------------------------------------------------------------------- phases


async def _closed_loop(count: int, concurrency: int, make_call):
    """`concurrency` coroutines take the next index until `count` have been served."""
    results: list[Any] = [None] * count
    cursor = iter(range(count))

    async def worker() -> None:
        for i in cursor:
            results[i] = await make_call(i)

    await asyncio.gather(*(worker() for _ in range(concurrency)))
    return results


async def _prepare(client, headers: dict, specs: list[RequestSpec]) -> dict[int, str]:
    """Untimed setup: one conversation per request, plus the earlier turn of follow-ups
    and replays. Returns `{request index: conversation_id}`."""
    ids: dict[int, str] = {}

    async def make(i: int) -> None:
        spec = specs[i]
        if not spec.needs_conversation:
            return
        response = await client.post(CONVERSATIONS_PATH, headers=headers)
        assert response.status_code == 201, response.text
        conversation_id = response.json()["conversation_id"]
        ids[i] = conversation_id
        if spec.setup_turn_id is not None:
            first = await client.post(
                CHAT_PATH,
                headers=headers,
                json={
                    "conversation_id": conversation_id,
                    "turn_id": spec.setup_turn_id,
                    "query": spec.setup_query,
                },
            )
            assert first.status_code == 200, first.text

    await _closed_loop(len(specs), 8, make)
    return ids


async def _timed(client, headers, specs, ids, concurrency):
    """The measured window. Returns raw rows plus the window's wall and CPU time."""

    async def call(i: int):
        spec = specs[i]
        body = {
            "conversation_id": ids.get(i, spec.conversation_ref),
            "turn_id": spec.turn_id,
            "query": spec.query,
        }
        started = time.perf_counter()
        response = await client.post(CHAT_PATH, headers=headers, json=body)
        elapsed = time.perf_counter() - started
        return elapsed, response.status_code, response.headers.get("x-request-id"), response.content

    cpu0, t0 = time.process_time(), time.perf_counter()
    rows = await _closed_loop(len(specs), concurrency, call)
    t1, cpu1 = time.perf_counter(), time.process_time()
    return rows, t1 - t0, cpu1 - cpu0


def inspect_log(path: Path, rows: list, specs: list[RequestSpec], arm_on: bool) -> dict:
    """Join the log with what the client saw. Runs after the window, never inside it."""
    statuses = [r[1] for r in rows]
    rids = [r[2] for r in rows]
    latency_records: dict[str, list[dict]] = {}
    completed: dict[str, list[dict]] = {}
    totals = Counter()
    canary_hits = 0
    canaries = set(QUERIES) | {ANSWER, CONTEXTUALIZED}
    for raw in path.read_text("utf-8").splitlines():
        totals["lines"] += 1
        if any(c in raw for c in canaries):
            canary_hits += 1
        try:
            record = json.loads(raw)
        except ValueError:
            totals["non_json"] += 1
            continue
        if not isinstance(record, dict):
            continue
        if record.get("logger") == "dask.latency":
            totals["latency_logger"] += 1
        if record.get("message") == "chat latency":
            latency_records.setdefault(record.get("request_id"), []).append(record)
        elif record.get("message") == "request completed" and record.get("http_path") == CHAT_PATH:
            completed.setdefault(record.get("request_id"), []).append(record)
    n = len(rows)
    out: dict[str, Any] = {
        "log_lines": totals["lines"],
        "non_json_lines": totals["non_json"],
        "dask_latency_logger_lines": totals["latency_logger"],
        "chat_latency_records": sum(len(v) for v in latency_records.values()),
        "request_completed_chat": sum(len(v) for v in completed.values()),
        "completed_missing": sum(1 for r in rids if r not in completed),
        "completed_duplicate": sum(1 for v in completed.values() if len(v) > 1),
        "completed_status_mismatch": sum(
            1 for r, s in zip(rids, statuses, strict=True)
            if r in completed and completed[r][0].get("http_status") != s
        ),
        "text_canary_hits": canary_hits,
        "expected_records": n if arm_on else 0,
    }
    server_duration, server_e2e, gap = [], [], []
    if arm_on:
        out["latency_missing"] = sum(1 for r in rids if r not in latency_records)
        out["latency_duplicate"] = sum(1 for v in latency_records.values() if len(v) > 1)
        sent = set(rids)
        out["latency_unmatched"] = sum(1 for k in latency_records if k not in sent)
        out["e2e_duration_mismatch"] = sum(
            1 for r in rids
            if r in latency_records and r in completed
            and latency_records[r][0].get("e2e_ms") != completed[r][0].get("duration_ms")
        )
        out["latency_status_mismatch"] = sum(
            1 for r, s in zip(rids, statuses, strict=True)
            if r in latency_records and latency_records[r][0].get("http_status") != s
        )
        stage_counts = Counter()
        expected_stage = Counter()
        outcomes = Counter()
        for spec, r in zip(specs, rids, strict=True):
            record = latency_records.get(r, [None])[0]
            if record is None:
                continue
            outcomes[record.get("chat_outcome", "(none)")] += 1
            for stage in lr.STAGES:
                if stage in record:
                    stage_counts[stage] += 1
            if spec.kind in ("first", "followup"):
                expected_stage["retrieval_ms"] += 1
                expected_stage["sufficiency_ms"] += 1
                expected_stage["generation_ms"] += 1
            if spec.kind == "followup":
                expected_stage["contextualize_ms"] += 1
        out["stage_counts"] = dict(stage_counts)
        out["expected_stage_counts"] = dict(expected_stage)
        out["stage_coverage_ok"] = all(
            stage_counts.get(s, 0) == expected_stage.get(s, 0) for s in lr.STAGES
        )
        out["chat_outcomes"] = dict(outcomes)
    for (elapsed, status, rid, _), r in zip(rows, rids, strict=True):
        if status != 200 or r not in completed:
            continue
        duration = completed[r][0].get("duration_ms")
        if isinstance(duration, (int, float)):
            server_duration.append(float(duration))
            gap.append(elapsed * 1000 - float(duration))
        if arm_on and r in latency_records and "e2e_ms" in latency_records[r][0]:
            server_e2e.append(float(latency_records[r][0]["e2e_ms"]))
    out["server_duration_ms"] = summarize(server_duration)
    out["server_e2e_ms"] = summarize(server_e2e) if arm_on else None
    out["client_minus_server_ms"] = summarize(gap)
    return out


def _busy_fraction(cpus: tuple[int, ...], window_s: float) -> float:
    if not cpus:  # not pinned: there is no quiet core to wait for
        return 0.0

    def read() -> tuple[int, int]:
        busy = total = 0
        with open("/proc/stat") as handle:
            for line in handle:
                parts = line.split()
                if parts[0].startswith("cpu") and parts[0] != "cpu" and int(parts[0][3:]) in cpus:
                    values = [int(v) for v in parts[1:9]]
                    idle = values[3] + values[4]
                    busy += sum(values) - idle
                    total += sum(values)
        return busy, total

    b0, t0 = read()
    time.sleep(window_s)
    b1, t1 = read()
    return (b1 - b0) / (t1 - t0) if t1 > t0 else 0.0


def _mhz(cpus: tuple[int, ...]) -> dict[str, float | None]:
    out: dict[str, float | None] = {}
    for cpu in cpus:
        try:
            out[str(cpu)] = int(
                Path(f"/sys/devices/system/cpu/cpu{cpu}/cpufreq/scaling_cur_freq").read_text()
            ) / 1000
        except (OSError, ValueError):
            out[str(cpu)] = None
    return out


def run_worker(spec: dict) -> dict:
    """One run in this process. The orchestrator starts a fresh process for each."""
    import httpx

    block_network()
    cpus = tuple(spec["cpus"])
    if cpus and hasattr(os, "sched_setaffinity"):
        os.sched_setaffinity(0, set(cpus))
    out_dir = Path(spec["out_dir"])
    run_id = spec["run_id"]
    arm_on = spec["arm"] == "on"
    profile, concurrency, n = spec["profile"], spec["concurrency"], spec["n"]
    from dask.api.v1.router import OWNER_ID_HEADER

    headers = {OWNER_ID_HEADER: OWNER}

    app = _make_world(arm_on, profile)  # create_app also configures logging
    # The *client* library logs every request at INFO. That is the harness, not the
    # service: left on it would add a line per request to every sink in both arms.
    for noisy in ("httpx", "httpcore"):
        logging.getLogger(noisy).setLevel(logging.WARNING)
    Sink("null", out_dir / f"{run_id}.null").install()  # setup output goes nowhere

    measure_specs = build_sequence(n, spec["seed"], spec["cell"])
    warm_specs = build_sequence(WARMUP_REQUESTS, spec["seed"] + 1, spec["cell"] + ":warmup")

    async def main() -> dict:
        transport = httpx.ASGITransport(app=app, raise_app_exceptions=False)
        async with httpx.AsyncClient(transport=transport, base_url="http://latency-ab") as client:
            # --- warmup: same mix, same concurrency, its own sink; discarded -------------
            warm_ids = await _prepare(client, headers, warm_specs)
            warm_sink = Sink(spec["sink"], out_dir / f"{run_id}.warmup.log")
            warm_sink.install()
            await _timed(client, headers, warm_specs, warm_ids, concurrency)
            warm_sink.close()
            Sink("null", out_dir / f"{run_id}.null").install()
            # --- measured run -----------------------------------------------------------
            ids = await _prepare(client, headers, measure_specs)
            slots = {cid: i for i, cid in ids.items()}
            gc.collect()
            sink = Sink(spec["sink"], out_dir / f"{run_id}.log")
            sink.install()
            load_before = os.getloadavg()
            rows, wall, cpu = await _timed(client, headers, measure_specs, ids, concurrency)
            sink.close()
            load_after = os.getloadavg()
        digests = [normalize_response(r[1], r[3], slots) for r in rows]
        return {
            "rows": rows, "wall": wall, "cpu": cpu, "digests": digests,
            "load": [list(load_before), list(load_after)], "sink": sink,
        }

    result = asyncio.run(main())
    rows = result["rows"]
    statuses = [r[1] for r in rows]
    ok = [r[0] * 1000 for r in rows if r[1] == 200]
    expected = [s.expected_status for s in measure_specs]
    mismatches = [i for i, (a, b) in enumerate(zip(statuses, expected, strict=True)) if a != b]
    integrity = None
    if result["sink"].counts_lines:
        integrity = inspect_log(out_dir / f"{run_id}.log", rows, measure_specs, arm_on)
    samples = {
        "client_ms": [round(r[0] * 1000, 4) for r in rows],
        "status": statuses,
        "digest": result["digests"],
        "kind": [s.kind for s in measure_specs],
    }
    (out_dir / f"{run_id}.samples.json").write_text(json.dumps(samples))
    log_path = out_dir / f"{run_id}.log"
    summary = {
        "schema_version": 1,
        "spec": spec,
        "sequence_sha256": sequence_digest(measure_specs),
        "responses_sha256": hashlib.sha256("".join(result["digests"]).encode()).hexdigest(),
        "requests": len(rows),
        "wall_s": result["wall"],
        "throughput_rps": len(rows) / result["wall"],
        "cpu_per_request_ms": result["cpu"] / len(rows) * 1000,
        "client_ms_2xx": summarize(ok),
        "status_counts": dict(sorted(Counter(statuses).items())),
        "unexpected_status": len(mismatches),
        "error_rate": len(mismatches) / len(rows),
        "first_mismatch_indices": mismatches[:5],
        "integrity": integrity,
        "log_sha256": hashlib.sha256(log_path.read_bytes()).hexdigest() if log_path.exists() else None,
        "log_bytes": log_path.stat().st_size if log_path.exists() else None,
        "maxrss_kb": resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
        "loadavg_before_after": result["load"],
        "pinned_cpu_mhz_after": _mhz(cpus),
        "affinity": sorted(os.sched_getaffinity(0)) if hasattr(os, "sched_getaffinity") else None,
        "threads_at_exit": threading.active_count(),
        "gc_counts": list(gc.get_count()),
    }
    return summary


# --------------------------------------------------------------- orchestration


def build_schedule(matrix: str, reps: int | None = None, seed: int = SEED) -> list[dict]:
    """The ordered list of runs. Each cell uses every arm order the same number of times."""
    rng = random.Random(f"{seed}:order")
    if matrix == "main":
        cells = [(p, c, "file") for p in PROFILES for c in CONCURRENCIES]
        arms = ARMS
        reps = reps or MAIN_REPS
    elif matrix == "sink":
        cells = [(p, c, s) for (p, c) in SINK_CELLS for s in SINKS]
        arms = ("off", "on")
        reps = reps or SINK_REPS
    else:
        raise ValueError(matrix)
    perms = {}
    for cell in cells:
        options = list(itertools.permutations(arms))
        rng.shuffle(options)
        perms[cell] = [options[b % len(options)] for b in range(reps)]
    schedule = []
    for block in range(reps):
        order = list(cells)
        rng.shuffle(order)
        for cell in order:
            profile, concurrency, sink = cell
            for position, arm in enumerate(perms[cell][block]):
                cell_id = f"{profile}-c{concurrency}" + ("" if matrix == "main" else f"-{sink}")
                schedule.append(
                    {
                        "run_id": f"{matrix}-b{block + 1}-{cell_id}-{arm}",
                        "matrix": matrix, "block": block + 1, "cell": cell_id,
                        "profile": profile, "concurrency": concurrency, "sink": sink,
                        "arm": arm if matrix == "main" else ("on" if arm == "on" else "off"),
                        "arm_label": arm, "position": position + 1,
                        "n": REQUESTS[profile][concurrency],
                    }
                )
    return schedule


def _git(*args: str) -> str | None:
    try:
        return subprocess.run(
            ["git", *args], cwd=REPO_ROOT, capture_output=True, text=True, timeout=30, check=True
        ).stdout.strip()
    except (OSError, subprocess.SubprocessError):
        return None


def _read_first(path: str, key: str) -> str | None:
    try:
        with open(path) as handle:
            for line in handle:
                if line.startswith(key):
                    return line.split(":", 1)[1].strip()
    except OSError:
        return None
    return None


def _capture(command: list[str]) -> str | None:
    """stdout of a read-only helper command, or `None` where the host does not have it."""
    try:
        return subprocess.run(command, capture_output=True, text=True, timeout=30).stdout
    except (OSError, subprocess.SubprocessError):
        return None


def collect_environment(cpus: tuple[int, ...]) -> dict:
    versions = {}
    for name in ("fastapi", "starlette", "httpx", "anyio", "uvicorn", "pydantic", "numpy"):
        try:
            versions[name] = importlib.metadata.version(name)
        except importlib.metadata.PackageNotFoundError:
            versions[name] = None
    ps = (_capture(["ps", "-eo", "pid,pcpu,rss,comm", "--sort=-pcpu"]) or "").splitlines()[:7]
    # Read-only status query; the service is never contacted over the network. A host
    # without systemd (a CI container) simply has no answer: the field is `None`.
    service = (_capture(["systemctl", "is-active", "dask"]) or "").strip() or None

    def governor(cpu: int) -> str | None:
        try:
            return Path(f"/sys/devices/system/cpu/cpu{cpu}/cpufreq/scaling_governor").read_text().strip()
        except OSError:
            return None

    meminfo = _read_first("/proc/meminfo", "MemTotal")
    return {
        "python": sys.version,
        "implementation": platform.python_implementation(),
        "platform": platform.platform(),
        "kernel": platform.release(),
        "cpu_model": _read_first("/proc/cpuinfo", "model name"),
        "logical_cpus": os.cpu_count(),
        "pinned_cpus": list(cpus),
        "pinned_governor": {str(c): governor(c) for c in cpus},
        "pinned_mhz": _mhz(cpus),
        "scaling_driver": _read_scaling_driver(cpus[0]) if cpus else None,
        "mem_total": meminfo,
        "loadavg": list(os.getloadavg()),
        "top_processes": ps,
        "pinned_busy_fraction_1s": _busy_fraction(cpus, 1.0) if cpus else None,
        "dask_service_active": service,
        "libraries": versions,
        "git_head": _git("rev-parse", "HEAD"),
        "git_branch": _git("rev-parse", "--abbrev-ref", "HEAD"),
        "git_status_porcelain": (_git("status", "--porcelain") or "").splitlines()[:30],
        "design_sha256": hashlib.sha256(DESIGN_DOC.read_bytes()).hexdigest(),
        "tool_sha256": hashlib.sha256(Path(__file__).read_bytes()).hexdigest(),
        "latency_report_sha256": hashlib.sha256(
            (REPO_ROOT / "scripts" / "latency_report.py").read_bytes()
        ).hexdigest(),
        "timestamp_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
    }


def _read_scaling_driver(cpu: int) -> str | None:
    try:
        return Path(f"/sys/devices/system/cpu/cpu{cpu}/cpufreq/scaling_driver").read_text().strip()
    except OSError:
        return None


def _scrubbed_env() -> dict[str, str]:
    """No `DASK_*`, provider key or proxy variable reaches the worker."""
    keep = {k: v for k, v in os.environ.items() if k in ("PATH", "HOME", "LANG", "LC_ALL", "TMPDIR")}
    keep["PYTHONHASHSEED"] = "0"
    keep["PYTHONDONTWRITEBYTECODE"] = "1"
    return keep


def _report_cli(log: Path, expected: int) -> dict:
    """The real `scripts/latency_report.py` CLI with `--expected-count`."""
    proc = subprocess.run(
        [sys.executable, str(REPO_ROOT / "scripts" / "latency_report.py"), str(log),
         "--expected-count", str(expected), "--format", "json"],
        capture_output=True, text=True, timeout=120,
    )
    try:
        report = json.loads(proc.stdout)
    except ValueError:
        return {"exit_code": proc.returncode, "parsed": False, "stderr": proc.stderr[-300:]}
    checks = report["validation"]["checks"]
    pop = report["populations"]["http_2xx"]
    return {
        "exit_code": proc.returncode,
        "parsed": True,
        "passed": report["validation"]["passed"],
        "log_loss_verified": report["validation"]["log_loss_verified"],
        "valid": report["records"]["valid"],
        "invalid": report["records"]["invalid"],
        "duplicated_ids": checks["duplicate_request_ids"]["duplicated_ids"],
        "stage_sum_violations": checks["stage_sum_within_e2e"]["violations"],
        "expected_count": checks["expected_count"],
        "http": report["requests"]["http"],
        "chat_outcome": report["requests"]["chat_outcome"],
        "e2e_ms_2xx": pop["metrics"]["e2e_ms"],
    }


def run_one(entry: dict, out: Path, cpus: tuple[int, ...], seed: int) -> dict:
    run_dir = out / "runs"
    raw_dir = out / "raw"
    spec = {**entry, "cpus": list(cpus), "seed": seed, "out_dir": str(raw_dir)}
    spec_path = raw_dir / f"{entry['run_id']}.spec.json"
    spec_path.write_text(json.dumps(spec))
    # Quiet start: wait for the pinned cores to be idle; flag the run if they never are.
    waited, busy = 0.0, _busy_fraction(cpus, 1.0)
    while busy > QUIET_BUSY_MAX and waited < QUIET_WAIT_MAX_S:
        waited += 1.0
        busy = _busy_fraction(cpus, 1.0)
    started = time.time()
    proc = subprocess.run(
        [sys.executable, "-m", "scripts.latency_overhead_ab", "worker", "--spec", str(spec_path)],
        cwd=REPO_ROOT, env=_scrubbed_env(), capture_output=True, text=True, timeout=600,
    )
    record: dict[str, Any] = {
        "entry": entry,
        "worker_exit_code": proc.returncode,
        "worker_stderr_tail": proc.stderr[-500:],
        "quiet_start": {"busy_fraction": busy, "waited_s": waited, "noisy_start": busy > QUIET_BUSY_MAX},
        "started_epoch": started,
        "duration_s": time.time() - started,
    }
    if proc.returncode == 0:
        record["result"] = json.loads(proc.stdout.strip().splitlines()[-1])
        if entry["arm"] == "on" and record["result"]["integrity"] is not None:
            record["report_cli"] = _report_cli(raw_dir / f"{entry['run_id']}.log", entry["n"])
    (run_dir / f"{entry['run_id']}.json").write_text(json.dumps(record, indent=1))
    return record


def cmd_run(args: argparse.Namespace) -> int:
    out = Path(args.out)
    (out / "runs").mkdir(parents=True, exist_ok=True)
    (out / "raw").mkdir(parents=True, exist_ok=True)
    cpus = tuple(args.cpus)
    schedule = build_schedule(args.matrix, args.reps, args.seed)
    if args.limit:
        schedule = schedule[: args.limit]
    if args.n:
        schedule = [{**entry, "n": args.n} for entry in schedule]
    env_path = out / f"environment-{args.matrix}.json"
    if not env_path.exists():
        env_path.write_text(json.dumps(collect_environment(cpus), indent=1))
    (out / f"schedule-{args.matrix}.json").write_text(json.dumps(schedule, indent=1))
    failures = 0
    for number, entry in enumerate(schedule, start=1):
        done = out / "runs" / f"{entry['run_id']}.json"
        if done.exists():
            continue
        record = run_one(entry, out, cpus, args.seed)
        status = "ok" if record["worker_exit_code"] == 0 else f"FAILED({record['worker_exit_code']})"
        failures += record["worker_exit_code"] != 0
        print(f"[{number}/{len(schedule)}] {entry['run_id']} {status} {record['duration_s']:.1f}s", flush=True)
        if record["worker_exit_code"] != 0:
            print(record["worker_stderr_tail"], file=sys.stderr)
        time.sleep(args.cooldown)
    return 1 if failures else 0


def cmd_worker(args: argparse.Namespace) -> int:
    spec = json.loads(Path(args.spec).read_text())
    summary = run_worker(spec)
    sys.stdout.write(json.dumps(summary) + "\n")
    sys.stdout.flush()
    return 0


# ------------------------------------------------------------------ microbench


def cmd_microbench(args: argparse.Namespace) -> int:
    """µs per `chat latency` record, per sink, in one process (the logging call alone)."""
    import tempfile

    from dask.latency import LOGGER_NAME, RequestLatency
    from dask.log import configure_logging

    configure_logging(level="INFO", fmt="json", latency_enabled=True)
    rows = {}
    with tempfile.TemporaryDirectory() as tmp:
        for kind in SINKS:
            sink = Sink(kind, Path(tmp) / f"{kind}.log")
            sink.install()
            samples = []
            for _ in range(args.repeats):
                started = time.perf_counter()
                for _ in range(args.iterations):
                    record = RequestLatency.start()
                    record.chat_outcome = "GROUNDED_ANSWER"
                    for stage in lr.STAGES:
                        record.add_stage(stage, 1.234)
                    record.emit(http_status=200, e2e_ms=12.345)
                    record.close()
                samples.append((time.perf_counter() - started) / args.iterations * 1e6)
            sink.close()
            rows[kind] = {"us_per_record_median": statistics.median(samples), "samples_us": samples}
        # The same loop with the logger below INFO: what a disabled record would cost
        # if the code still ran (it does not run when the flag is off).
        logging.getLogger(LOGGER_NAME).setLevel(logging.WARNING)
        Sink("null", Path(tmp) / "x").install()
        samples = []
        for _ in range(args.repeats):
            started = time.perf_counter()
            for _ in range(args.iterations):
                record = RequestLatency.start()
                for stage in lr.STAGES:
                    record.add_stage(stage, 1.234)
                record.emit(http_status=200, e2e_ms=12.345)
                record.close()
            samples.append((time.perf_counter() - started) / args.iterations * 1e6)
        rows["emit_below_logger_level"] = {"us_per_record_median": statistics.median(samples), "samples_us": samples}
    print(json.dumps({"iterations": args.iterations, "repeats": args.repeats, "sinks": rows}, indent=1))
    return 0


# -------------------------------------------------------------------- analysis


def _median(values: list[float]) -> float | None:
    return statistics.median(values) if values else None


def _metric(run: dict, name: str) -> float | None:
    r = run["result"]
    if name == "client_p50":
        return r["client_ms_2xx"]["p50"]
    if name == "client_p95":
        return r["client_ms_2xx"]["p95"]
    if name == "client_mean":
        return r["client_ms_2xx"]["mean"]
    if name == "throughput":
        return r["throughput_rps"]
    if name == "cpu_per_request":
        return r["cpu_per_request_ms"]
    integrity = r.get("integrity")
    if integrity is None:
        return None
    if name == "server_duration_p50":
        return integrity["server_duration_ms"]["p50"]
    if name == "server_duration_p95":
        return integrity["server_duration_ms"]["p95"]
    if name == "server_e2e_p50":
        return (integrity["server_e2e_ms"] or {}).get("p50")
    if name == "server_e2e_p95":
        return (integrity["server_e2e_ms"] or {}).get("p95")
    if name == "gap_p50":
        return integrity["client_minus_server_ms"]["p50"]
    if name == "gap_p95":
        return integrity["client_minus_server_ms"]["p95"]
    raise KeyError(name)


METRICS = (
    "client_p50", "client_p95", "client_mean", "throughput", "cpu_per_request",
    "server_duration_p50", "server_duration_p95", "gap_p50", "gap_p95",
)


def load_runs(directory: Path) -> list[dict]:
    return [json.loads(p.read_text()) for p in sorted((directory / "runs").glob("*.json"))]


def _pair_stats(pairs: list[tuple[float, float, float]]) -> dict:
    """`pairs` are (ON, OFF mean, |OFF-A − OFF-B|) for one metric across blocks."""
    deltas = [on - off for on, off, _ in pairs]
    rels = [(on - off) / off * 100 for on, off, _ in pairs if off]
    noise = [n for _, _, n in pairs]
    noise_rel = [n / off * 100 for _, off, n in pairs if off]
    return {
        "blocks": len(pairs),
        "off_mean": statistics.fmean(off for _, off, _ in pairs),
        "on_mean": statistics.fmean(on for on, _, _ in pairs),
        "delta_median": _median(deltas),
        "delta_min": min(deltas),
        "delta_max": max(deltas),
        "delta_rel_pct_median": _median(rels),
        "noise_median": _median(noise),
        "noise_rel_pct_median": _median(noise_rel),
        "indistinguishable_from_noise": abs(_median(deltas)) <= _median(noise),
    }


def analyze_runs(runs: list[dict]) -> dict:
    """Cell-level paired statistics, run-level integrity and the design's gates."""
    good = [r for r in runs if r.get("worker_exit_code") == 0 and "result" in r]
    failed = [r["entry"]["run_id"] for r in runs if r not in good]
    main = [r for r in good if r["entry"]["matrix"] == "main"]
    sink = [r for r in good if r["entry"]["matrix"] == "sink"]
    cells: dict[str, dict] = {}
    for cell in sorted({r["entry"]["cell"] for r in main}):
        mine = [r for r in main if r["entry"]["cell"] == cell]
        head = mine[0]["entry"]
        by_block: dict[int, dict[str, dict]] = {}
        for r in mine:
            by_block.setdefault(r["entry"]["block"], {})[r["entry"]["arm"]] = r
        complete = {b: arms for b, arms in by_block.items() if set(arms) == set(ARMS)}
        stats: dict[str, dict] = {}
        for metric in METRICS:
            pairs = []
            for arms in complete.values():
                a, b, c = (_metric(arms[k], metric) for k in ("off_a", "off_b", "on"))
                if a is None or b is None or c is None:
                    continue
                pairs.append((c, (a + b) / 2, abs(a - b)))
            if pairs:
                stats[metric] = _pair_stats(pairs)
        implied = []
        for arms in complete.values():
            xs = [arms[k]["result"]["throughput_rps"] for k in ("off_a", "off_b", "on")]
            implied.append(1000 / xs[2] - 1000 / ((xs[0] + xs[1]) / 2))
        ratios = [
            arms["on"]["result"]["throughput_rps"]
            / ((arms["off_a"]["result"]["throughput_rps"] + arms["off_b"]["result"]["throughput_rps"]) / 2)
            for arms in complete.values()
        ]
        e2e_on = [_metric(arms["on"], "server_e2e_p50") for arms in complete.values()]
        e2e_on95 = [_metric(arms["on"], "server_e2e_p95") for arms in complete.values()]
        cells[cell] = {
            "profile": head["profile"],
            "concurrency": head["concurrency"],
            "requests_per_run": head["n"],
            "saturation_cell": is_saturation_cell(head["profile"], head["concurrency"]),
            "blocks_complete": len(complete),
            "stats": stats,
            "implied_service_delta_ms_median": _median(implied),
            "throughput_ratio_median": _median(ratios),
            "server_e2e_ms_on": {
                "p50_median": _median([v for v in e2e_on if v is not None]),
                "p95_median": _median([v for v in e2e_on95 if v is not None]),
            },
            "noisy_start_runs": [
                r["entry"]["run_id"] for r in mine if r["quiet_start"]["noisy_start"]
            ],
        }
    sink_cells = _analyze_sinks(sink)
    integrity = _integrity(good, cells)
    gates = evaluate_gates(cells, integrity)
    return {
        "schema_version": 1,
        "cells": cells,
        "sink_sensitivity": sink_cells,
        "integrity": integrity,
        "gates": gates,
        "failed_runs": failed,
        "runs": len(runs),
    }


def _analyze_sinks(runs: list[dict]) -> dict:
    out: dict[str, dict] = {}
    for cell in sorted({r["entry"]["cell"] for r in runs}):
        mine = [r for r in runs if r["entry"]["cell"] == cell]
        head = mine[0]["entry"]
        by_block: dict[int, dict[str, dict]] = {}
        for r in mine:
            by_block.setdefault(r["entry"]["block"], {})[r["entry"]["arm"]] = r
        complete = [a for a in by_block.values() if set(a) == {"off", "on"}]
        stats = {}
        for metric in ("client_p50", "client_p95", "cpu_per_request", "throughput"):
            pairs = [(_metric(a["on"], metric), _metric(a["off"], metric), 0.0) for a in complete]
            if pairs and all(v is not None for p in pairs for v in p[:2]):
                stats[metric] = _pair_stats(pairs)
        out[cell] = {
            "sink": head["sink"], "profile": head["profile"], "concurrency": head["concurrency"],
            "blocks_complete": len(complete), "stats": stats,
            "counts_verifiable": head["sink"] != "null",
        }
    return out


def _integrity(runs: list[dict], cells: dict) -> dict:
    """G1 and G2 over every run of the main matrix and the sink matrix."""
    problems: list[str] = []
    per_cell_digests: dict[str, set] = {}
    cell_seq: dict[str, set] = {}
    on_runs = off_runs = 0
    for r in runs:
        entry, res = r["entry"], r["result"]
        run_id = entry["run_id"]
        if res["unexpected_status"]:
            problems.append(f"G1 {run_id}: {res['unexpected_status']} unexpected status")
        if res["error_rate"]:
            problems.append(f"G1 {run_id}: error_rate {res['error_rate']}")
        key = f"{entry['matrix']}:{entry['cell']}"
        per_cell_digests.setdefault(key, set()).add(res["responses_sha256"])
        cell_seq.setdefault(key, set()).add(res["sequence_sha256"])
        integ = res.get("integrity")
        if entry["arm"] == "on":
            on_runs += 1
            if integ is None:
                continue  # null sink: counts not verifiable (reported, not gated)
            cli = r.get("report_cli", {})
            checks = {
                "report_cli_exit_0": cli.get("exit_code") == 0,
                "valid_equals_requests": cli.get("valid") == entry["n"],
                "invalid_0": cli.get("invalid") == 0,
                "duplicates_0": cli.get("duplicated_ids") == 0,
                "log_loss_verified": cli.get("log_loss_verified") is True,
                "completed_equals_requests": integ["request_completed_chat"] == entry["n"],
                "latency_missing_0": integ["latency_missing"] == 0,
                "latency_duplicate_0": integ["latency_duplicate"] == 0,
                "latency_unmatched_0": integ["latency_unmatched"] == 0,
                "completed_missing_0": integ["completed_missing"] == 0,
                "e2e_equals_duration": integ["e2e_duration_mismatch"] == 0,
                "status_matches": integ["latency_status_mismatch"] == 0,
                "no_text_canary": integ["text_canary_hits"] == 0,
            }
            for name, ok in checks.items():
                if not ok:
                    problems.append(f"G2 {run_id}: {name}")
        else:
            off_runs += 1
            if integ is not None and (
                integ["dask_latency_logger_lines"] != 0 or integ["chat_latency_records"] != 0
            ):
                problems.append(f"G2 {run_id}: OFF run has latency records")
            if integ is not None and integ["request_completed_chat"] != entry["n"]:
                problems.append(f"G2 {run_id}: OFF request completed != N")
            if integ is not None and integ["text_canary_hits"] != 0:
                problems.append(f"G2 {run_id}: text canary in OFF log")
    for key, digests in per_cell_digests.items():
        if len(digests) != 1:
            problems.append(f"G1 {key}: {len(digests)} distinct response digests across runs")
    for key, seqs in cell_seq.items():
        if len(seqs) != 1:
            problems.append(f"G1 {key}: request sequence differs between runs")
    stage_bad = [
        r["entry"]["run_id"] for r in runs
        if r["entry"]["arm"] == "on" and r["result"].get("integrity")
        and not r["result"]["integrity"]["stage_coverage_ok"]
    ]
    return {
        "runs_checked": len(runs),
        "on_runs": on_runs,
        "off_runs": off_runs,
        "problems": problems,
        "g1_ok": not any(p.startswith("G1") for p in problems),
        "g2_ok": not any(p.startswith("G2") for p in problems),
        "stage_coverage_mismatch_runs": stage_bad,
    }


def _gate_cell(name: str, stat: dict | None, limit: float, key: str, noise_key: str) -> dict:
    if stat is None:
        return {"gate": name, "status": "INCONCLUSIVE", "reason": "no paired blocks"}
    delta, noise = stat[key], stat[noise_key]
    if noise > limit:
        status = "INCONCLUSIVE"
    else:
        status = "PASS" if delta <= limit else "FAIL"
    return {
        "gate": name, "status": status, "delta": delta, "limit": limit, "noise": noise,
        "range": [stat["delta_min"], stat["delta_max"]] if key == "delta_median" else None,
        "indistinguishable_from_noise": stat["indistinguishable_from_noise"],
    }


def evaluate_gates(cells: dict, integrity: dict) -> dict:
    """The design's §6 gates. Thresholds are `CRITERIA`; INCONCLUSIVE counts as not met."""
    rows: list[dict] = []
    for cell, data in sorted(cells.items()):
        profile, conc, stats = data["profile"], data["concurrency"], data["stats"]
        if conc == 1:
            rows.append({"cell": cell, **_gate_cell(
                "G3a p50 abs", stats.get("client_p50"), CRITERIA["g3a_p50_abs_ms"],
                "delta_median", "noise_median")})
            rows.append({"cell": cell, **_gate_cell(
                "G3a p95 abs", stats.get("client_p95"), CRITERIA["g3a_p95_abs_ms"],
                "delta_median", "noise_median")})
        rows.append({"cell": cell, **_gate_cell(
            "G3b cpu/request abs", stats.get("cpu_per_request"),
            CRITERIA["g3b_cpu_per_request_abs_ms"], "delta_median", "noise_median")})
        if profile == "sleep" and conc in CRITERIA["g3c_concurrencies"]:
            rows.append({"cell": cell, **_gate_cell(
                "G3c p50 rel %", stats.get("client_p50"), CRITERIA["g3c_p50_rel_pct"],
                "delta_rel_pct_median", "noise_rel_pct_median")})
            rows.append({"cell": cell, **_gate_cell(
                "G3c p95 rel %", stats.get("client_p95"), CRITERIA["g3c_p95_rel_pct"],
                "delta_rel_pct_median", "noise_rel_pct_median")})
    statuses = [r["status"] for r in rows]
    functional = integrity["g1_ok"] and integrity["g2_ok"]
    if not functional or "FAIL" in statuses:
        verdict = "FAIL"
    elif "INCONCLUSIVE" in statuses or not rows:
        verdict = "INCONCLUSIVE"
    else:
        verdict = "PASS"
    return {
        "verdict": verdict,
        "g1_ok": integrity["g1_ok"],
        "g2_ok": integrity["g2_ok"],
        "performance_gates": rows,
        "criteria": {k: list(v) if isinstance(v, tuple) else v for k, v in CRITERIA.items()},
    }


# ---------------------------------------------------------------------- report


def _f(value: float | None, digits: int = 3) -> str:
    return "n/a" if value is None else f"{value:.{digits}f}"


def _signed(value: float | None, digits: int = 3) -> str:
    return "n/a" if value is None else f"{value:+.{digits}f}"


def render_markdown(result: dict, environment: dict, notes: str, microbench: dict | None) -> str:
    cells = result["cells"]
    gates = result["gates"]
    out = [
        "# M10-L4 — Latency 계측 오버헤드 A/B 결과",
        "",
        "- 생성: `scripts/latency_overhead_ab.py analyze`가 원시 실행 기록에서 만든 표와, 사람이 쓴 해석(§7–§9)으로 이루어진다.",
        "- 프로토콜·합격 기준: [설계](m10-latency-overhead-ab-design.md) (결과 확인 전 확정; 아래 환경 절의 SHA-256이 실행 시점 문서와 같은지 확인할 것).",
        "- **이 결과는 인프로세스 ASGI + 결정적 Fake 제공자 + 로컬 파일 sink 조건의 계측 비용이다. 실사용자 환경의 지연이 아니다.**",
        "",
        f"## 1. 판정: **{gates['verdict']}**",
        "",
        f"- G1 기능(응답 동일성·오류율): {'충족' if gates['g1_ok'] else '미충족'}",
        f"- G2 로그(ON 건수·중복·`e2e_ms`=`duration_ms`, OFF 0건): {'충족' if gates['g2_ok'] else '미충족'}",
        f"- 실행 {result['runs']}회 중 실패한 worker {len(result['failed_runs'])}회",
    ]
    for problem in result["integrity"]["problems"][:20]:
        out.append(f"  - {problem}")
    out += ["", "### 성능 게이트", "",
            "| 셀 | 게이트 | Δ(중앙값) | 기준 | 잡음 바닥 | 판정 | 블록 범위 | 잡음과 구분 불가 |",
            "|---|---|---:|---:|---:|---|---|---|"]
    for row in gates["performance_gates"]:
        rng = row.get("range")
        out.append(
            f"| {row['cell']} | {row['gate']} | {_signed(row.get('delta'))} | ≤ {row.get('limit')} "
            f"| {_f(row.get('noise'))} | **{row['status']}** "
            f"| {'' if not rng else f'{_signed(rng[0])} … {_signed(rng[1])}'} "
            f"| {'예' if row.get('indistinguishable_from_noise') else '아니오'} |"
        )
    for profile in PROFILES:
        out += ["", f"## 2. OFF/ON 비교 — 프로파일 `{profile}`",
                "", "클라이언트 관측 E2E(HTTP 2xx), 블록 6회의 짝 차이 중앙값. OFF = OFF-A·OFF-B 평균. "
                "Δ%는 블록별 Δ/OFF의 중앙값. 포화 셀은 판정하지 않는다(설계 §6.1).", "",
                "| 동시성 | 지표 | OFF | ON | Δ ms | Δ % | 잡음 바닥 ms | 범위(블록) | 구분 불가 |",
                "|---:|---|---:|---:|---:|---:|---:|---|---|"]
        for name, data in sorted(cells.items(), key=lambda kv: kv[1]["concurrency"]):
            if data["profile"] != profile:
                continue
            tag = " (포화)" if data["saturation_cell"] else ""
            for metric, label in (("client_p50", "p50"), ("client_p95", "p95"), ("client_mean", "mean")):
                s = data["stats"].get(metric)
                if not s:
                    continue
                out.append(
                    f"| {data['concurrency']}{tag} | {label} | {_f(s['off_mean'])} | {_f(s['on_mean'])} "
                    f"| {_signed(s['delta_median'])} | {_signed(s['delta_rel_pct_median'], 2)} "
                    f"| {_f(s['noise_median'])} | {_signed(s['delta_min'])} … {_signed(s['delta_max'])} "
                    f"| {'예' if s['indistinguishable_from_noise'] else '아니오'} |"
                )
        out += ["", f"### 처리량·CPU·오류 — `{profile}`", "",
                "| 동시성 | 처리량 OFF rps | ON rps | ON/OFF | 요청당 추가 처리 시간 ms | CPU/요청 OFF ms | ON ms | Δ ms | 오류율 |",
                "|---:|---:|---:|---:|---:|---:|---:|---:|---|"]
        for name, data in sorted(cells.items(), key=lambda kv: kv[1]["concurrency"]):
            if data["profile"] != profile:
                continue
            t, c = data["stats"].get("throughput"), data["stats"].get("cpu_per_request")
            if not t or not c:
                continue
            out.append(
                f"| {data['concurrency']} | {_f(t['off_mean'], 1)} | {_f(t['on_mean'], 1)} "
                f"| {_f(data['throughput_ratio_median'], 4)} | {_signed(data['implied_service_delta_ms_median'], 4)} "
                f"| {_f(c['off_mean'], 4)} | {_f(c['on_mean'], 4)} | {_signed(c['delta_median'], 4)} "
                f"| {'0 (OFF·ON)' if result['integrity']['g1_ok'] else '확인 필요'} |"
            )
    out += ["", "## 3. 서버 지표 (클라이언트 E2E와 다른 지표)", "",
            "`duration_ms`는 두 arm 모두의 `request completed` 레코드(미들웨어 안쪽 구간). `e2e_ms`는 ON에서만 존재하는 `chat latency` 레코드. "
            "둘은 요청별로 같은 값이다(G2). 클라이언트 E2E − `duration_ms`는 이벤트 루프 큐잉·스레드 전환·직렬화.", "",
            "| 셀 | 서버 duration p50 OFF | ON | 서버 e2e_ms p50 (ON) | p95 (ON) | 클라−서버 p50 OFF | ON |",
            "|---|---:|---:|---:|---:|---:|---:|"]
    for name, data in sorted(cells.items()):
        s = data["stats"]
        d, g = s.get("server_duration_p50"), s.get("gap_p50")
        if not d or not g:
            continue
        out.append(
            f"| {name} | {_f(d['off_mean'])} | {_f(d['on_mean'])} | {_f(data['server_e2e_ms_on']['p50_median'])} "
            f"| {_f(data['server_e2e_ms_on']['p95_median'])} | {_f(g['off_mean'])} | {_f(g['on_mean'])} |"
        )
    out += ["", "## 4. 로그 sink 민감도 (판정 대상 아님)", "",
            "ON−OFF, 3블록 중앙값. `null`은 포맷하지 않아 하한, `pipe`는 `cat` 프로세스로 흘리는 systemd stdout의 대리이며 **journald가 아니다**.", "",
            "| 셀 | sink | Δp50 ms | Δp95 ms | ΔCPU/요청 ms | Δ처리량 rps | 건수 검증 |",
            "|---|---|---:|---:|---:|---:|---|"]
    for name, data in sorted(result["sink_sensitivity"].items()):
        s = data["stats"]
        if not s:
            continue
        out.append(
            f"| {data['profile']} c={data['concurrency']} | {data['sink']} "
            f"| {_signed(s['client_p50']['delta_median'])} | {_signed(s['client_p95']['delta_median'])} "
            f"| {_signed(s['cpu_per_request']['delta_median'], 4)} | {_signed(s['throughput']['delta_median'], 1)} "
            f"| {'가능' if data['counts_verifiable'] else '불가(NullHandler)'} |"
        )
    if microbench:
        out += ["", "### 로깅 호출 마이크로 벤치 (한 프로세스, 요청 컨텍스트 없음)", "",
                "| sink | µs/레코드 (중앙값) |", "|---|---:|"]
        for kind, row in microbench["sinks"].items():
            out.append(f"| {kind} | {_f(row['us_per_record_median'], 2)} |")
    integ = result["integrity"]
    out += ["", "## 5. 로그 누락·중복 검증", "",
            f"- 검사한 실행: {integ['runs_checked']}회 (ON {integ['on_runs']}, OFF {integ['off_runs']}).",
            "- ON: 각 실행에서 `scripts/latency_report.py <log> --expected-count N --format json`을 실제 CLI로 호출해 종료 코드 0, "
            "유효 레코드 = N, 무효 0, 중복 `request_id` 0, 단계 합 ≤ `e2e_ms` 위반 0을 확인했다. 추가로 하네스가 `request completed`(chat) 건수 = N, "
            "클라이언트가 받은 `X-Request-ID`가 모두 로그에 존재, 요청별 `e2e_ms == duration_ms`, 상태 일치, 질의·답변 문자열 미노출을 확인했다.",
            "- OFF: `dask.latency` 로거 레코드 0건, `chat latency` 레코드 0건.",
            f"- 문제 목록: {len(integ['problems'])}건.",
            f"- 보조 관찰(판정 외): 단계 필드 개수가 요청 종류별 기대와 다른 ON 실행 {len(integ['stage_coverage_mismatch_runs'])}회.",
            ]
    out += ["", "## 6. 환경", "", "```json", json.dumps(environment, ensure_ascii=False, indent=1), "```"]
    if notes:
        out += ["", notes]
    return "\n".join(out) + "\n"


def cmd_analyze(args: argparse.Namespace) -> int:
    directory = Path(args.input)
    runs = load_runs(directory)
    result = analyze_runs(runs)
    env_files = sorted(directory.glob("environment-*.json"))
    environment = {p.stem.removeprefix("environment-"): json.loads(p.read_text()) for p in env_files}
    microbench = None
    mb_path = directory / "microbench.json"
    if mb_path.exists():
        microbench = json.loads(mb_path.read_text())
    notes = Path(args.notes).read_text("utf-8") if args.notes else ""
    run_summaries = []
    for r in runs:
        res = r.get("result")
        entry = r["entry"]
        run_summaries.append(
            {
                "run_id": entry["run_id"], "matrix": entry["matrix"], "block": entry["block"],
                "cell": entry["cell"], "arm": entry["arm"], "arm_label": entry["arm_label"],
                "position": entry["position"], "sink": entry["sink"],
                "worker_exit_code": r["worker_exit_code"],
                "noisy_start": r["quiet_start"]["noisy_start"],
                "busy_fraction_at_start": r["quiet_start"]["busy_fraction"],
                "client_ms_2xx": res and res["client_ms_2xx"],
                "throughput_rps": res and res["throughput_rps"],
                "cpu_per_request_ms": res and res["cpu_per_request_ms"],
                "responses_sha256": res and res["responses_sha256"],
                "sequence_sha256": res and res["sequence_sha256"],
                "log_sha256": res and res["log_sha256"],
                "log_bytes": res and res["log_bytes"],
                "maxrss_kb": res and res["maxrss_kb"],
                "status_counts": res and res["status_counts"],
                "loadavg_before_after": res and res["loadavg_before_after"],
                "integrity": res and res["integrity"],
                "report_cli": r.get("report_cli"),
            }
        )
    document = {
        "schema_version": 1,
        "tool": "latency_overhead_ab",
        "design": "docs/proposals/m10-latency-overhead-ab-design.md",
        "scope_note": (
            "In-process ASGI, deterministic fake embedding/LLM, local-file/pipe/memory/null log "
            "sinks. Not a measurement of real users, real providers, a network, or journald."
        ),
        "environment": environment,
        "analysis": result,
        "microbench": microbench,
        "runs": run_summaries,
    }
    Path(args.json).write_text(json.dumps(document, ensure_ascii=False, indent=1, allow_nan=False) + "\n")
    Path(args.markdown).write_text(render_markdown(result, environment.get("main", {}), notes, microbench))
    print(f"verdict: {result['gates']['verdict']}  runs: {result['runs']}  failed: {len(result['failed_runs'])}")
    return 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    sub = parser.add_subparsers(dest="command", required=True)
    run = sub.add_parser("run", help="execute the schedule, one fresh process per run")
    run.add_argument("--out", required=True)
    run.add_argument("--matrix", choices=("main", "sink"), default="main")
    run.add_argument("--reps", type=int)
    run.add_argument("--seed", type=int, default=SEED)
    run.add_argument("--limit", type=int, help="run only the first N scheduled runs (smoke test)")
    run.add_argument("--n", type=int, help="override requests per run (smoke test only)")
    run.add_argument("--cpus", type=int, nargs="*", default=list(PINNED_CPUS))
    run.add_argument("--cooldown", type=float, default=COOLDOWN_S)
    run.set_defaults(func=cmd_run)
    worker = sub.add_parser("worker", help="internal: one run in this process")
    worker.add_argument("--spec", required=True)
    worker.set_defaults(func=cmd_worker)
    analyze = sub.add_parser("analyze", help="build the JSON and Markdown report")
    analyze.add_argument("--in", dest="input", required=True)
    analyze.add_argument("--json", required=True)
    analyze.add_argument("--markdown", required=True)
    analyze.add_argument("--notes", help="Markdown appended as the interpretation section")
    analyze.set_defaults(func=cmd_analyze)
    micro = sub.add_parser("microbench", help="µs per chat-latency record for each sink")
    micro.add_argument("--iterations", type=int, default=20000)
    micro.add_argument("--repeats", type=int, default=5)
    micro.set_defaults(func=cmd_microbench)
    args = parser.parse_args(argv)
    return args.func(args)


if __name__ == "__main__":
    raise SystemExit(main())
