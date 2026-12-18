#!/usr/bin/env python3
"""M10-L5 harness: is the latency record intact and cheap on the real systemd → journald path?

    python -m scripts.latency_journald_staging snapshot --out FILE
    python -m scripts.latency_journald_staging commands --arm on
    python -m scripts.latency_journald_staging run-one   --out DIR --arm on --rep 1 --backend systemd --execute
    python -m scripts.latency_journald_staging probe-a   --out DIR --backend systemd --execute
    python -m scripts.latency_journald_staging verify    --run-dir DIR
    python -m scripts.latency_journald_staging evaluate  --in DIR --json OUT.json

The protocol, the populations, the stop conditions and the acceptance criteria are owned by
`docs/proposals/m10-journald-validation-design.md` (fixed before any result was looked at). This
module implements them and does not restate their reasoning; `tests_app/test_latency_journald_staging.py`
fails if the document and the constants below disagree.

What it does: starts the production application assembly (`create_app` over the production wiring)
with deterministic fake embedding and LLM as a **user-level transient systemd service** under
`uvicorn` — the same command shape as `dask.service`, on `127.0.0.1:18765` — sends real HTTP
requests to it from a separate client process, reads the service log back out of journald and
compares it with what the client saw. The operational `dask.service` is only ever *read*.

Nothing here changes a system setting. The only systemd writes are `systemd-run --user` / `systemctl
--user stop` on units named `dask-l5-*`, and only with `--execute`; without it the commands are
printed. `--backend local` runs the same server as an ordinary subprocess and uses its output as the
"journal": it rehearses the harness (and runs in the test suite) but proves nothing about journald.
"""

from __future__ import annotations

import argparse
import asyncio
import dataclasses
import glob
import hashlib
import json
import os
import platform
import re
import socket
import statistics
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.request
from collections import Counter
from collections.abc import Callable, Iterable, Sequence
from pathlib import Path
from typing import Any

try:  # run as `python -m scripts.latency_journald_staging`
    from scripts import macos_metrics
    from scripts import latency_overhead_ab as ab
    from scripts import latency_report as lr
except ImportError:  # pragma: no cover - run as a plain script from scripts/
    import macos_metrics
    import latency_overhead_ab as ab  # type: ignore[no-redef]
    import latency_report as lr  # type: ignore[no-redef]

REPO_ROOT = Path(__file__).resolve().parent.parent
DESIGN_DOC = REPO_ROOT / "docs" / "proposals" / "m10-journald-validation-design.md"
CHAT_PATH = ab.CHAT_PATH
CONVERSATIONS_PATH = ab.CONVERSATIONS_PATH
OWNER = ab.OWNER
OWNER_HEADER = "X-Owner-Id"
SEED = ab.SEED

# ------------------------------------------------------------------ protocol
# These numbers are the design document's. The tests fail if the document and this table disagree.

HOST = "127.0.0.1"
PORT = 18765
PROD_PORT = 8000
PROD_UNIT = "dask.service"
UNIT_PREFIX = "dask-l5-"
FACTORY = "scripts.latency_journald_staging:create_staging_app"
SERVER_CPUS = (12, 14)
CLIENT_CPUS = (8, 10)
MEMORY_HIGH = "1536M"
MEMORY_MAX = "2G"
MEMORY_HIGH_BYTES = 1536 * 1024 * 1024
TASKS_MAX = 256
NOFILE = 4096
NICE = 5
RUNTIME_MAX_SEC = 2400

CELLS = ((1, 600), (4, 400), (16, 100), (32, 100))
WARMUP = (4, 100)
PAUSE_S = 35.0
REPS = (("off", "on"), ("on", "off"), ("off", "on"), ("on", "off"))
LINE_BUDGET = 6000
OVERLOAD = (32, 1000)
PROBE_LINES = 12000
SMOKE = (4, 100)

# Absolute stop, not a target (design §9.2): the estimate is export bytes x the factor, and a run
# that could take the total past it is not started.
JOURNAL_BUDGET_MIB = 256
JOURNAL_EXPORT_FACTOR = 1.5
# Measured by S1 on the real path: 1,329,412 export bytes for 938 lines; lines per measured request
# (preparation included) 9.24 ON from S1, 7.98 OFF from the local rehearsal.
BYTES_PER_LINE = 1417
LINES_PER_REQUEST = {"on": 9.24, "off": 7.98}
STARTUP_LINES = 20
# The oldest journal files the read-only check (design §9.3) found to hold nothing but kernel and
# journald-driver messages. Eviction up to the end of these is the expected, accepted displacement;
# any other change to the oldest entries stops the run.
ALLOWED_OLDEST_UNTIL = "2026-10-14T12:35:09+0900"
LOAD_START_MAX = 12.0
LOAD_WAIT_MAX_S = 120.0
MEMORY_ABORT_FRACTION = 0.9
STABLE_POLLS = 3
POLL_INTERVAL_S = 2.0
POLL_MAX_S = 60.0

CRITERIA = {
    "l1_p50_abs_ms": 0.30,
    "l1_p95_abs_ms": 0.50,
    "l2_p50_rel_pct": 5.0,
    "l2_p95_rel_pct": 10.0,
    "l2_concurrencies": (1, 4),
}
GATE_CONCURRENCY = 1

PROFILE = "sleep"

# Everything the isolation guard refuses to find in the server's environment. Names only: a value
# is never read into a message.
FORBIDDEN_ENV = (
    "OPENAI_API_KEY",
    "DASK_DATABASE_URL",
    "DASK_SENTRY_DSN",
    "DASK_CORPUS_MANIFEST_PATH",
    "DASK_ADMIN_BEARER_SECRET",
    "DASK_GENERATION_MODEL",
    "DASK_CORS_ALLOW_ORIGINS",
)
UNSET_ENV = (*FORBIDDEN_ENV, "DASK_CONVERSATION_STORE", "HF_HOME", "HF_HUB_CACHE", "HF_DATASETS_CACHE")
PROD_KEYS = ("MainPID", "NRestarts", "ActiveState", "ActiveEnterTimestamp")
PROD_CGROUP = Path("/sys/fs/cgroup/system.slice") / PROD_UNIT
JOURNAL_DIR_GLOB = "/var/log/journal/*"

AUTH_PATTERNS = (
    re.compile(r"Authorization", re.I),
    re.compile(r"Bearer\s"),
    re.compile(r"OPENAI_API_KEY"),
    re.compile(r"\bsk-[A-Za-z0-9]{8,}"),
)
ADMIN_SECRET = "A" * 43  # `latency_overhead_ab._make_world` builds the settings with this value
ACCESS_LINE = re.compile(r'HTTP/1\.[01]"\s+\d{3}')


class Abort(Exception):
    """A pre-registered stop condition (design §7.2) fired."""


# ------------------------------------------------------------ isolation guard


def check_isolation(environ: dict[str, str]) -> list[str]:
    """Reasons the server must refuse to start. Never contains a value."""
    problems: list[str] = []
    if environ.get("DASK_L5_STAGING") != "1":
        problems.append("DASK_L5_STAGING=1 is required")
    for name in FORBIDDEN_ENV:
        if environ.get(name):
            problems.append(f"{name} must not be set")
    if environ.get("DASK_CONVERSATION_STORE", "memory") not in ("", "memory"):
        problems.append("DASK_CONVERSATION_STORE must be memory")
    if environ.get("DASK_ENVIRONMENT") != "test":
        problems.append("DASK_ENVIRONMENT must be test")
    if environ.get("DASK_L5_ARM") not in ("on", "off"):
        problems.append("DASK_L5_ARM must be on or off")
    if environ.get("DASK_L5_PROFILE") not in ab.PROFILES:
        problems.append("DASK_L5_PROFILE must be a known profile")
    return problems


def create_staging_app():
    """The production assembly over deterministic fakes, refused unless fully isolated.

    The arm comes from `DASK_L5_ARM`, not `DASK_LATENCY_LOG_ENABLED`: the settings are built
    directly (as in the in-process A/B), so no `DASK_*` variable is read by the application.
    """
    problems = check_isolation(dict(os.environ))
    if problems:
        raise RuntimeError("staging isolation check failed: " + "; ".join(problems))
    ab.block_network()
    return ab._make_world(os.environ["DASK_L5_ARM"] == "on", os.environ["DASK_L5_PROFILE"])


def emit_probe(count: int, stream=None) -> int:
    """Write `count` numbered `chat latency` look-alike lines as fast as possible (probe P-a)."""
    out = stream or sys.stderr
    for seq in range(count):
        record = {
            "chat_outcome": "GROUNDED_ANSWER", "e2e_ms": 1.0, "http_status": 200, "level": "INFO",
            "logger": "dask.latency", "message": "chat latency", "request_id": f"probe-{seq:06d}",
            "timestamp": "2026-10-22T00:00:00+0900",
        }
        out.write(json.dumps(record, sort_keys=True) + "\n")
        out.flush()
    return count


# ------------------------------------------------------------ unit commands


_RUN_ID = re.compile(r"[a-z0-9][a-z0-9-]{0,40}")
_UNIT = re.compile(r"dask-l5-[a-z0-9][a-z0-9-]*\.service")


def unit_name(run_id: str) -> str:
    if not _RUN_ID.fullmatch(run_id):
        raise ValueError(f"bad run id {run_id!r}")
    return f"{UNIT_PREFIX}{run_id}.service"


def assert_staging_unit(name: str) -> str:
    """Refuse any unit that is not one of ours — most of all `dask.service`."""
    if not _UNIT.fullmatch(name):
        raise ValueError(f"refusing to touch unit {name!r}: only dask-l5-*.service")
    return name


SANDBOX_PROPERTIES = ("NoNewPrivileges=yes", "PrivateTmp=yes", "ProtectSystem=strict", "ProtectHome=read-only")


def _properties(cpus: Sequence[int], sandbox: bool = True) -> list[str]:
    """Resource limits always; the sandbox set only when asked (design §3.1: best effort)."""
    return [
        f"MemoryHigh={MEMORY_HIGH}", f"MemoryMax={MEMORY_MAX}", f"TasksMax={TASKS_MAX}",
        f"LimitNOFILE={NOFILE}", "LimitCORE=0", f"CPUAffinity={' '.join(map(str, cpus))}",
        f"Nice={NICE}", f"RuntimeMaxSec={RUNTIME_MAX_SEC}", "Restart=no",
        *(SANDBOX_PROPERTIES if sandbox else ()),
        f"WorkingDirectory={REPO_ROOT}", "StandardOutput=journal", "StandardError=journal",
        f"UnsetEnvironment={' '.join(UNSET_ENV)}",
    ]


def _systemd_run(name: str, description: str, props: list[str], env: dict[str, str], command: list[str]):
    argv = ["systemd-run", "--user", "--collect", f"--unit={name}", f"--description={description}"]
    for prop in props:
        argv += ["-p", prop]
    for key, value in env.items():
        argv += ["-E", f"{key}={value}"]
    return [*argv, *command]


def server_command(run_id: str, arm: str, profile: str = PROFILE, *, port: int = PORT,
                   sandbox: bool = True) -> list[str]:
    """The `systemd-run --user` command that starts one staging server."""
    env = {
        "DASK_L5_STAGING": "1", "DASK_L5_ARM": arm, "DASK_L5_PROFILE": profile,
        "DASK_ENVIRONMENT": "test", "CUDA_VISIBLE_DEVICES": "", "PYTHONDONTWRITEBYTECODE": "1",
        "HF_HUB_OFFLINE": "1", "TRANSFORMERS_OFFLINE": "1",
    }
    command = [
        str(REPO_ROOT / ".venv" / "bin" / "python"), "-m", "uvicorn", "--factory", FACTORY,
        "--host", HOST, "--port", str(port), "--workers", "1",
    ]
    argv = _systemd_run(
        unit_name(run_id), "D-ask M10-L5 staging (NOT production)", _properties(SERVER_CPUS, sandbox), env, command
    )
    validate_command(argv)
    return argv


def probe_command(run_id: str, count: int = PROBE_LINES) -> list[str]:
    """The command of the synthetic-flood unit (probe P-a)."""
    command = [
        str(REPO_ROOT / ".venv" / "bin" / "python"), "-m", "scripts.latency_journald_staging",
        "emit-probe", "--count", str(count),
    ]
    argv = _systemd_run(
        unit_name(run_id), "D-ask M10-L5 journald probe (NOT production)", _properties(SERVER_CPUS),
        {"PYTHONDONTWRITEBYTECODE": "1"}, command,
    )
    validate_command(argv)
    return argv


def validate_command(argv: Sequence[str]) -> None:
    """Fail before running a command that could touch production or leak a secret."""
    if argv[0] != "systemd-run" or "--user" not in argv:
        raise ValueError("only `systemd-run --user` is allowed")
    unit = next((a.split("=", 1)[1] for a in argv if a.startswith("--unit=")), "")
    assert_staging_unit(unit)
    joined = " ".join(argv)
    if re.search(rf"(?<![0-9]){PROD_PORT}(?![0-9])", joined):
        raise ValueError("the production port must not appear in a staging command")
    if "EnvironmentFile" in joined or "/etc/dask" in joined:
        raise ValueError("a staging unit must not read the production environment")
    for i, token in enumerate(argv):
        if token == "-E" and argv[i + 1].split("=", 1)[0] in FORBIDDEN_ENV:
            raise ValueError("a forbidden variable is being passed to the staging unit")
    if "--host" in argv and argv[argv.index("--host") + 1] != HOST:
        raise ValueError("staging binds 127.0.0.1 only")


# ---------------------------------------------------------------- shell helpers


def _run(argv: Sequence[str], *, timeout: float = 120.0, check: bool = False) -> subprocess.CompletedProcess:
    return subprocess.run(list(argv), capture_output=True, text=True, errors="replace",
                          timeout=timeout, check=check)


class Systemd:
    """The only place that calls systemctl / systemd-run. Writes need `execute`."""

    WRITE_VERBS = {"stop", "start", "kill", "restart", "reset-failed"}

    def __init__(self, execute: bool, log: Callable[[str], None] = print) -> None:
        self.execute, self.log = execute, log

    def run(self, argv: list[str], *, timeout: float = 120.0) -> subprocess.CompletedProcess:
        if argv[0] not in ("systemd-run", "systemctl"):
            raise ValueError(f"not a systemd command: {argv[0]}")
        if "--user" not in argv:
            raise ValueError("system-level systemd commands are not allowed")
        writes = argv[0] == "systemd-run" or any(a in self.WRITE_VERBS for a in argv[2:3])
        if writes:
            for token in argv:
                if token.endswith(".service") and not token.startswith("--"):
                    assert_staging_unit(token)
        if writes and not self.execute:
            self.log("[dry-run] " + " ".join(argv))
            return subprocess.CompletedProcess(argv, 0, "", "")
        return _run(argv, timeout=timeout)

    def show(self, unit: str, *props: str) -> dict[str, str]:
        out = self.run(["systemctl", "--user", "show", unit, *[f"-p{p}" for p in props]])
        return dict(line.split("=", 1) for line in out.stdout.splitlines() if "=" in line)

    def active(self, unit: str) -> str:
        return self.run(["systemctl", "--user", "is-active", unit]).stdout.strip()

    def leftovers(self) -> list[str]:
        out = self.run(["systemctl", "--user", "list-units", f"{UNIT_PREFIX}*", "--all", "--no-legend", "--plain"])
        return [line.split()[0] for line in out.stdout.splitlines() if line.strip()]


def port_free(port: int, host: str = HOST) -> bool:
    """Can a server bind it? Like uvicorn, with SO_REUSEADDR: TIME_WAIT leftovers of a stopped
    server do not count, a live listener does."""
    with socket.socket() as sock:
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        try:
            sock.bind((host, port))
        except OSError:
            return False
    return True


def health_ok(port: int, timeout: float = 2.0) -> bool:
    try:
        with urllib.request.urlopen(f"http://{HOST}:{port}/health", timeout=timeout) as response:  # noqa: S310
            return response.status == 200
    except (urllib.error.URLError, OSError, ValueError):
        return False


# ----------------------------------------------------------- production (read)


def prod_snapshot(runner: Callable[[Sequence[str]], subprocess.CompletedProcess] = _run) -> dict:
    """The operational service, read only. No HTTP request of any kind is sent to it."""
    try:
        out = runner(["systemctl", "show", PROD_UNIT, *[f"-p{k}" for k in PROD_KEYS]])
    except OSError:  # no systemctl (CI container): nothing to compare, nothing to disturb
        return {"available": False}
    snap: dict[str, Any] = dict(line.split("=", 1) for line in out.stdout.splitlines() if "=" in line)
    try:
        cpu = (PROD_CGROUP / "cpu.stat").read_text()
        snap["cpu_usage_usec"] = int(re.search(r"usage_usec (\d+)", cpu).group(1))  # type: ignore[union-attr]
        snap["memory_current"] = int((PROD_CGROUP / "memory.current").read_text())
    except (OSError, AttributeError, ValueError):
        snap["cpu_usage_usec"] = snap["memory_current"] = None
    return snap


def prod_changed(before: dict, after: dict) -> list[str]:
    return [k for k in PROD_KEYS if before.get(k) != after.get(k)]


def cleanup_check(systemd: Systemd, port: int = PORT, proc_root: Path = Path("/proc")) -> dict:
    """After a run: no dask-l5-* unit, nothing listening on the port, no staging process left."""
    leftovers = systemd.leftovers()
    if sys.platform == "darwin" and proc_root == Path("/proc"):
        stray = _darwin_staging_pids()
    else:
        stray = _stray_proc_pids(proc_root)
    free = port_free(port)
    return {"leftover_units": leftovers, "stray_pids": stray, "port_free": free,
            "ok": not leftovers and not stray and free}


def _darwin_staging_pids() -> list[int]:
    """Match the two Python module invocations emitted by this script."""
    try:
        listing = subprocess.check_output(
            ["/bin/ps", "-axww", "-o", "pid=,command="], text=True, errors="replace", timeout=5
        )
    except (OSError, subprocess.SubprocessError) as exc:
        raise Abort("cannot verify staging cleanup with ps") from exc
    if not listing.strip():
        raise Abort("empty ps output during staging cleanup")
    stray = []
    for line in listing.splitlines():
        fields = line.split(maxsplit=1)
        if len(fields) != 2 or not fields[0].isdecimal():
            raise Abort("malformed ps output during staging cleanup")
        pid, command = int(fields[0]), fields[1]
        if pid == os.getpid():
            continue
        # ps flattens argv. Anchor the executable and require exact module tokens.
        for executable in (sys.executable, str(REPO_ROOT / ".venv/bin/python")):
            if command.startswith(executable + " "):
                command = "python" + command[len(executable):]
                break
        match = re.match(r"^(?:/\S*/)?[Pp]ython[0-9.]*\s+-m\s+(.+)$", command)
        if match:
            args = match[1].split()
            if (args[:3] == ["uvicorn", "--factory", FACTORY]
                    or args[:2] == ["scripts.latency_journald_staging", "emit-probe"]):
                stray.append(pid)
    return stray


def _stray_proc_pids(proc_root: Path) -> list[int]:
    stray = []
    for entry in proc_root.iterdir():
        if not entry.name.isdigit() or int(entry.name) == os.getpid():
            continue
        try:
            cmdline = (entry / "cmdline").read_bytes().replace(b"\0", b" ").decode("utf-8", "replace")
        except OSError:
            continue
        if "create_staging_app" in cmdline or "emit-probe" in cmdline:
            stray.append(int(entry.name))
    return stray


# ----------------------------------------------------- journal write ledger


def plan_lines(plan: Sequence[Phase], arm: str) -> float:
    """Expected journal lines of one run (design §9.2), from the measured lines per request."""
    return sum(p.n for p in plan) * LINES_PER_REQUEST[arm] + STARTUP_LINES


def plan_export_bytes(plan: Sequence[Phase], arm: str) -> float:
    return plan_lines(plan, arm) * BYTES_PER_LINE


def written_export_bytes(out_dir: Path) -> int:
    """What earlier runs under `out_dir` wrote (their `-o export` size), plus a hand-kept prior."""
    total = 0
    for run in out_dir.glob("*/run.json"):
        try:
            total += int(json.loads(run.read_text("utf-8")).get("journal_export_bytes") or 0)
        except (OSError, ValueError):
            continue
    prior = out_dir / "prior-export-bytes.txt"
    if prior.exists():
        total += int(prior.read_text().strip())
    return total


def budget_allows(written_bytes: float, next_run_bytes: float) -> tuple[bool, float]:
    """The absolute stop: (written + the next run) x factor must stay within the budget."""
    estimate_mib = (written_bytes + next_run_bytes) * JOURNAL_EXPORT_FACTOR / 1048576
    return estimate_mib <= JOURNAL_BUDGET_MIB, estimate_mib


def journal_guard(baseline: dict, current: dict, allowed_until: str = ALLOWED_OLDEST_UNTIL) -> str | None:
    """A reason to stop, or None. Production history must not move; the displaced files may."""
    if current.get("oldest_entry_dask") != baseline.get("oldest_entry_dask"):
        return "the oldest dask.service journal entry changed"
    oldest = current.get("oldest_entry_all")
    if oldest is not None and oldest > allowed_until:
        return f"the oldest journal entry ({oldest}) is past the verified displaceable files ({allowed_until})"
    return None


# ------------------------------------------------------------ journal (read)


def journal_dir_bytes() -> int | None:
    total, seen = 0, False
    for directory in glob.glob(JOURNAL_DIR_GLOB):
        for entry in Path(directory).iterdir():
            try:
                total += entry.stat().st_size
                seen = True
            except OSError:
                continue
    return total if seen else None


def _first_entry_time(extra: Sequence[str]) -> str | None:
    out = _run(["journalctl", "--no-pager", "-o", "short-iso", "-n", "1", "--since", "2000-01-01", *extra])
    first = out.stdout.splitlines()[0] if out.stdout.strip() else ""
    return first.split(" ", 1)[0] or None


def journal_state() -> dict:
    """What the journal holds and how full it is — the only thing this run could displace."""
    usage = _run(["journalctl", "--disk-usage"]).stdout.strip()
    conf = _run(["systemd-analyze", "cat-config", "systemd/journald.conf"]).stdout
    return {
        "bytes": journal_dir_bytes(),
        "disk_usage": usage,
        "oldest_entry_all": _first_entry_time([]),
        "oldest_entry_dask": _first_entry_time(["-u", "dask"]),
        "config_effective": [line for line in conf.splitlines() if line and not line.startswith("#")],
    }


def parse_journal_json(text: str) -> tuple[list[str], dict]:
    """`journalctl -o json` → the MESSAGE strings plus what the entries tell about their origin."""
    messages: list[str] = []
    meta: dict[str, Any] = {"binary": 0, "invocations": set(), "pids": set(), "units": set(), "entries": 0}
    for raw in text.splitlines():
        if not raw.strip():
            continue
        entry = json.loads(raw)
        meta["entries"] += 1
        message = entry.get("MESSAGE", "")
        if isinstance(message, list):  # journald hands non-printable data over as a byte array
            meta["binary"] += 1
            message = bytes(message).decode("utf-8", "replace")
        messages.append(message)
        for field, key in (("_SYSTEMD_INVOCATION_ID", "invocations"), ("_PID", "pids"),
                           ("_SYSTEMD_USER_UNIT", "units")):
            if entry.get(field):
                meta[key].add(entry[field])
    return messages, meta


def _message_counts(messages: Iterable[str]) -> tuple[int, int]:
    latency = completed = 0
    for message in messages:
        if '"message": "chat latency"' in message:
            latency += 1
        elif '"message": "request completed"' in message and CHAT_PATH in message:
            completed += 1
    return latency, completed


def collect_stable(
    fetch: Callable[[], tuple[list[str], dict]],
    *,
    sleep: Callable[[float], None] = time.sleep,
    clock: Callable[[], float] = time.monotonic,
    stable_polls: int = STABLE_POLLS,
    interval: float = POLL_INTERVAL_S,
    max_wait: float = POLL_MAX_S,
) -> tuple[list[str], dict, float, bool]:
    """Read until the record counts stop changing (design §4). Late arrival is not leniency:
    whatever the client saw and the journal still lacks after this is *missing*."""
    started = clock()
    last: tuple[int, int] | None = None
    same = 0
    while True:
        messages, meta = fetch()
        counts = _message_counts(messages)
        same = same + 1 if counts == last else 1
        last = counts
        waited = clock() - started
        if same >= stable_polls:
            return messages, meta, waited, True
        if waited >= max_wait:
            return messages, meta, waited, False
        sleep(interval)


# ---------------------------------------------------------------- backends


@dataclasses.dataclass
class Collected:
    messages: list[str]
    meta: dict
    waited_s: float
    stable: bool
    export_bytes: int | None = None
    cat_equals_json: bool | None = None
    cat_lines: list[str] | None = None


class LocalBackend:
    """Rehearsal: the same server as an ordinary subprocess; its output stands in for the journal."""

    kind = "local"

    def __init__(self, port: int) -> None:
        self.port = port
        self.info: dict = {}
        self._proc: subprocess.Popen | None = None
        self._lines: list[str] = []
        self._reader: threading.Thread | None = None

    def start(self, run_id: str, arm: str, profile: str) -> int:
        env = {k: v for k, v in os.environ.items() if k not in UNSET_ENV}
        env.update({"DASK_L5_STAGING": "1", "DASK_L5_ARM": arm, "DASK_L5_PROFILE": profile,
                    "DASK_ENVIRONMENT": "test", "CUDA_VISIBLE_DEVICES": "", "PYTHONDONTWRITEBYTECODE": "1"})
        self._lines = []
        self._proc = subprocess.Popen(
            [sys.executable, "-m", "uvicorn", "--factory", FACTORY, "--host", HOST, "--port", str(self.port),
             "--workers", "1"],
            cwd=REPO_ROOT, env=env, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, errors="replace",
        )
        assert self._proc.stdout is not None
        stream = self._proc.stdout
        self._reader = threading.Thread(target=lambda: self._lines.extend(line.rstrip("\n") for line in stream),
                                        daemon=True)
        self._reader.start()
        deadline = time.monotonic() + 60
        while time.monotonic() < deadline:
            if self._proc.poll() is not None:
                raise RuntimeError("staging server exited during start: " + "\n".join(self._lines[-5:]))
            if health_ok(self.port):
                return self._proc.pid
            time.sleep(0.2)
        raise RuntimeError("staging server did not become healthy")

    def alive(self) -> bool:
        return self._proc is not None and self._proc.poll() is None

    def stop(self) -> None:
        if self._proc is not None and self._proc.poll() is None:
            self._proc.terminate()
            try:
                self._proc.wait(timeout=30)
            except subprocess.TimeoutExpired:  # pragma: no cover
                self._proc.kill()
        if self._reader is not None:
            self._reader.join(timeout=10)

    def collect(self, out_dir: Path) -> Collected:
        return Collected(list(self._lines), {"binary": 0, "invocations": set(), "pids": set(), "units": set()}, 0.0, True)


class SystemdBackend:
    """The real thing: a `systemd-run --user` transient unit whose stdout/stderr go to journald."""

    kind = "systemd"

    def __init__(self, systemd: Systemd, port: int = PORT) -> None:
        self.systemd, self.port, self.unit = systemd, port, ""
        self.info: dict = {}

    def start(self, run_id: str, arm: str, profile: str) -> int:
        if self.port == PROD_PORT or not port_free(self.port):
            raise Abort(f"port {self.port} is not available for staging")
        if self.systemd.leftovers():
            raise Abort("a dask-l5-* unit is already present: " + ", ".join(self.systemd.leftovers()))
        self.unit = unit_name(run_id)
        self.info = {"sandbox_requested": True, "sandbox_applied": True}
        try:
            pid = self._launch(run_id, arm, profile, sandbox=True)
        except RuntimeError as exc:
            # Design §3.1: the sandbox is best effort. Retry once without it and say so; the
            # isolation (environment, port, fakes, no credentials) does not depend on it.
            if "NAMESPACE" not in str(exc) and "namespac" not in str(exc).lower():
                raise
            self.info = {"sandbox_requested": True, "sandbox_applied": False, "sandbox_failure": str(exc)[:300]}
            self.systemd.run(["systemctl", "--user", "reset-failed", self.unit])
            pid = self._launch(run_id, arm, profile, sandbox=False)
        self.info.update(self._describe(pid))
        return pid

    def _launch(self, run_id: str, arm: str, profile: str, *, sandbox: bool) -> int:
        argv = server_command(run_id, arm, profile, port=self.port, sandbox=sandbox)
        result = self.systemd.run(argv)
        if result.returncode != 0:
            raise RuntimeError("systemd-run failed: " + result.stderr.strip()[:300])
        deadline = time.monotonic() + 90
        while time.monotonic() < deadline:
            state = self.systemd.active(self.unit)
            if state in ("failed", "inactive", "unknown"):
                raise RuntimeError(f"staging unit is {state}: " + self._tail())
            if health_ok(self.port):
                return int(self.systemd.show(self.unit, "MainPID").get("MainPID", "0"))
            time.sleep(0.3)
        raise RuntimeError("staging unit did not become healthy: " + self._tail())

    def _describe(self, pid: int) -> dict:
        """What the unit actually got (names only for the environment: never a value)."""
        props = self.systemd.show(self.unit, "MainPID", "ControlGroup", "MemoryHigh", "MemoryMax", "TasksMax",
                                  "Nice", "NoNewPrivileges", "ProtectSystem", "ProtectHome", "PrivateTmp",
                                  "RuntimeMaxUSec", "Restart", "InvocationID")
        info: dict[str, Any] = {"properties": props}
        try:
            status = Path(f"/proc/{pid}/status").read_text()
            info["cpus_allowed"] = re.search(r"Cpus_allowed_list:\s+(\S+)", status).group(1)  # type: ignore[union-attr]
            names = sorted(e.split(b"=", 1)[0].decode("utf-8", "replace")
                           for e in Path(f"/proc/{pid}/environ").read_bytes().split(b"\0") if e)
            info["environment_names"] = names
            info["forbidden_present"] = sorted(set(names) & set(UNSET_ENV))
        except (OSError, AttributeError):
            pass
        return info

    def _tail(self) -> str:
        out = _run(["journalctl", f"--user-unit={self.unit}", "-n", "8", "-o", "cat", "--no-pager"])
        return out.stdout.strip()[-600:]

    def alive(self) -> bool:
        return self.systemd.active(self.unit) == "active"

    def stop(self) -> None:
        if self.unit:
            self.systemd.run(["systemctl", "--user", "stop", assert_staging_unit(self.unit)])

    def _fetch(self) -> tuple[list[str], dict]:
        out = _run(["journalctl", f"--user-unit={self.unit}", "-o", "json", "--no-pager"], timeout=300)
        return parse_journal_json(out.stdout)

    def collect(self, out_dir: Path) -> Collected:
        messages, meta, waited, stable = collect_stable(self._fetch)
        cat = _run(["journalctl", f"--user-unit={self.unit}", "-o", "cat", "--no-pager"], timeout=300)
        cat_lines = cat.stdout.splitlines()
        export = subprocess.Popen(
            ["journalctl", f"--user-unit={self.unit}", "-o", "export", "--no-pager"], stdout=subprocess.PIPE,
        )
        size = 0
        assert export.stdout is not None
        for chunk in iter(lambda: export.stdout.read(1 << 20), b""):  # type: ignore[union-attr]
            size += len(chunk)
        export.wait()
        return Collected(messages, meta, waited, stable, size, cat_lines == messages, cat_lines)


def suppressed_notices(since: str, until: str) -> list[str]:
    """journald's own 'Suppressed N messages' lines for a window (system journal, read only)."""
    out = _run(["journalctl", "-u", "systemd-journald", "-g", "Suppressed", "--since", since, "--until", until,
                "-o", "cat", "--no-pager"])
    return [line for line in out.stdout.splitlines() if line.strip()]


# ------------------------------------------------------------------- plans


@dataclasses.dataclass(frozen=True)
class Phase:
    name: str
    concurrency: int
    n: int
    measured: bool
    pause_after_s: float = 0.0


def scale_for_line_budget(n: int, lines_per_request: float, budget: int = LINE_BUDGET) -> int:
    """The pre-registered rule: a phase may write at most `budget` lines (design §5.2)."""
    if n * lines_per_request <= budget:
        return n
    return max(100, int(budget / lines_per_request) // 100 * 100)


def build_plan(kind: str = "main", lines_per_request: float | None = None) -> list[Phase]:
    if kind == "overload":
        return [Phase("overload", OVERLOAD[0], OVERLOAD[1], True)]
    if kind == "smoke":
        return [Phase("smoke", SMOKE[0], SMOKE[1], False)]
    if kind != "main":
        raise ValueError(f"unknown plan {kind!r}")
    sizes = [(WARMUP[0], WARMUP[1], "warmup", False)] + [(c, n, f"c{c}", True) for c, n in CELLS]
    if lines_per_request:
        # Each phase on its own, and the caller passes the ON arm's figure for both arms so the
        # two plans stay equal.
        sizes = [(c, scale_for_line_budget(n, lines_per_request), name, m) for c, n, name, m in sizes]
    return [Phase(name, c, n, measured, PAUSE_S if i < len(sizes) - 1 else 0.0)
            for i, (c, n, name, measured) in enumerate(sizes)]


def run_schedule() -> list[dict]:
    """Eight runs: four repetitions, each a back-to-back OFF/ON pair in alternating order."""
    runs = []
    for rep, order in enumerate(REPS, start=1):
        for position, arm in enumerate(order, start=1):
            runs.append({"run_id": f"r{rep}-{arm}", "arm": arm, "rep": rep, "position": position})
    return runs


# ------------------------------------------------------------------ client


async def _post(client, rows: list[dict], *, endpoint: str, phase: str, role: str, concurrency: int,
                index: int, kind: str, expected: int, json_body: dict | None, headers: dict) -> dict:
    row: dict[str, Any] = {
        "endpoint": endpoint, "phase": phase, "role": role, "concurrency": concurrency, "index": index,
        "kind": kind, "expected_status": expected, "status": None, "request_id": None, "latency_ms": None,
        "error": None, "turn_id": (json_body or {}).get("turn_id"),
        "conversation_id": (json_body or {}).get("conversation_id"),
    }
    path = CHAT_PATH if endpoint == "chat" else CONVERSATIONS_PATH
    started = time.perf_counter()
    try:
        response = await client.post(path, headers=headers, json=json_body)
        row["latency_ms"] = (time.perf_counter() - started) * 1000
        row["status"] = response.status_code
        row["request_id"] = response.headers.get("x-request-id")
        if endpoint == "conversations" and response.status_code == 201:
            row["conversation_id"] = response.json().get("conversation_id")
    except Exception as exc:  # noqa: BLE001 - a transport failure is a result, not a crash
        row["error"] = type(exc).__name__
    rows.append(row)
    return row


async def run_phase(client, rows: list[dict], phase: Phase, headers: dict) -> dict:
    """Untimed preparation (conversations, earlier turns), then the closed-loop window."""
    specs = ab.build_sequence(phase.n, SEED, f"l5-{phase.name}")
    ids: dict[int, str | None] = {}

    async def prepare(i: int) -> None:
        spec = specs[i]
        if not spec.needs_conversation:
            return
        made = await _post(client, rows, endpoint="conversations", phase=phase.name, role="prep",
                           concurrency=phase.concurrency, index=i, kind="conversation", expected=201,
                           json_body=None, headers=headers)
        ids[i] = made["conversation_id"]
        if spec.setup_turn_id is not None and ids[i]:
            await _post(client, rows, endpoint="chat", phase=phase.name, role="prep",
                        concurrency=phase.concurrency, index=i, kind="setup", expected=200,
                        json_body={"conversation_id": ids[i], "turn_id": spec.setup_turn_id,
                                   "query": spec.setup_query}, headers=headers)

    await ab._closed_loop(len(specs), 8, prepare)

    async def timed(i: int) -> None:
        spec = specs[i]
        await _post(client, rows, endpoint="chat", phase=phase.name, role="measure",
                    concurrency=phase.concurrency, index=i, kind=spec.kind, expected=spec.expected_status,
                    json_body={"conversation_id": ids.get(i, spec.conversation_ref), "turn_id": spec.turn_id,
                               "query": spec.query}, headers=headers)

    started_wall, started = time.time(), time.perf_counter()
    await ab._closed_loop(len(specs), phase.concurrency, timed)
    wall = time.perf_counter() - started
    return {"name": phase.name, "concurrency": phase.concurrency, "n": phase.n, "measured": phase.measured,
            "wall_s": wall, "start_ts": started_wall, "end_ts": time.time()}


async def execute_plan(port: int, plan: Sequence[Phase], rows: list[dict],
                       between: Callable[[Phase], None] | None = None,
                       sleep: Callable[[float], Any] = asyncio.sleep) -> list[dict]:
    import httpx

    headers = {OWNER_HEADER: OWNER}
    limits = httpx.Limits(max_connections=64, max_keepalive_connections=64)
    summaries = []
    async with httpx.AsyncClient(base_url=f"http://{HOST}:{port}", timeout=30.0, limits=limits) as client:
        for phase in plan:
            if between is not None:
                between(phase)
            summaries.append(await run_phase(client, rows, phase, headers))
            if phase.pause_after_s:
                await sleep(phase.pause_after_s)
    return summaries


# ------------------------------------------------------------- verification


def _parse(message: str) -> dict | None:
    try:
        record = json.loads(message)
    except ValueError:
        return None
    return record if isinstance(record, dict) else None


def index_journal(messages: Sequence[str]) -> dict:
    """One pass over the service log: latency records and chat `request completed` by request id."""
    latency: dict[str, list[tuple[str, dict]]] = {}
    completed: dict[str, list[dict]] = {}
    counts = Counter()
    for message in messages:
        counts["messages"] += 1
        if ACCESS_LINE.search(message):
            counts["access_lines"] += 1
        record = _parse(message)
        if record is None:
            counts["non_json"] += 1
            continue
        if record.get("logger") == "dask.latency":
            counts["dask_latency_logger"] += 1
        if record.get("message") == "chat latency":
            latency.setdefault(record.get("request_id"), []).append((message, record))
        elif (record.get("message") == "request completed" and record.get("http_path") == CHAT_PATH
              and record.get("http_method") == "POST"):
            completed.setdefault(record.get("request_id"), []).append(record)
    return {"latency": latency, "completed": completed, "counts": counts}


def chat_rows(rows: Sequence[dict]) -> list[dict]:
    return [r for r in rows if r["endpoint"] == "chat"]


def build_canaries(rows: Sequence[dict]) -> dict[str, list[str]]:
    """Strings that must never be found in the service log (design §6.2)."""
    queries: set[str] = set()
    for text in (*ab.QUERIES, ab.CONTEXTUALIZED):
        queries.add(text)
        if len(text) >= 8:
            queries.add(text[:8])
    return {
        "question": sorted(queries),
        "answer": [ab.ANSWER],
        "owner": [OWNER],
        "secret": [ADMIN_SECRET],
        "turn_id": sorted({r["turn_id"] for r in rows if r.get("turn_id")}),
        "conversation_id": sorted({r["conversation_id"] for r in rows if r.get("conversation_id")}),
    }


def scan_privacy(messages: Sequence[str], canaries: dict[str, list[str]]) -> dict:
    """Count lines holding a canary, by category; a hit inside a `dask.latency` record is separate."""
    hits: Counter = Counter()
    in_latency: Counter = Counter()
    for message in messages:
        record = _parse(message)
        is_latency = record is not None and record.get("logger") == "dask.latency"
        for category, needles in canaries.items():
            if any(needle and needle in message for needle in needles):
                hits[category] += 1
                if is_latency:
                    in_latency[category] += 1
        if any(p.search(message) for p in AUTH_PATTERNS):
            hits["auth_shape"] += 1
            if is_latency:
                in_latency["auth_shape"] += 1
    return {"hits": dict(hits), "in_latency_records": dict(in_latency)}


def privacy_selftest(canaries: dict[str, list[str]]) -> bool:
    """The scanner must find a planted canary of every category, or its silence means nothing."""
    for category, needles in canaries.items():
        needle = next((n for n in needles if n), None)
        if needle is None:
            continue
        if scan_privacy([f"planted {needle} here"], {category: [needle]})["hits"].get(category) != 1:
            return False
    return scan_privacy(["Authorization: Bearer xyz"], {})["hits"].get("auth_shape") == 1


def report_cli(path: Path, expected: int) -> dict:
    """The real `scripts/latency_report.py` CLI with `--expected-count`."""
    proc = _run([sys.executable, str(REPO_ROOT / "scripts" / "latency_report.py"), str(path),
                 "--expected-count", str(expected), "--format", "json"])
    return _digest_report(proc.returncode, proc.stdout)


def report_inprocess(path: Path, expected: int) -> dict:
    """Same function as the CLI's `main` (tests only; the run uses the CLI)."""
    report = lr.analyze([(str(path), path.read_text("utf-8").splitlines())], expected_count=expected)
    return _digest_report(0 if report["validation"]["passed"] else 1, json.dumps(report))


def _digest_report(exit_code: int, stdout: str) -> dict:
    try:
        report = json.loads(stdout)
    except ValueError:
        return {"exit_code": exit_code, "parsed": False}
    checks = report["validation"]["checks"]
    return {
        "exit_code": exit_code, "parsed": True, "passed": report["validation"]["passed"],
        "log_loss_verified": report["validation"]["log_loss_verified"],
        "valid": report["records"]["valid"], "invalid": report["records"]["invalid"],
        "duplicated_ids": checks["duplicate_request_ids"]["duplicated_ids"],
        "stage_sum_violations": checks["stage_sum_within_e2e"]["violations"],
        "expected_count": checks["expected_count"],
        "e2e_ms_2xx": report["populations"]["http_2xx"]["metrics"]["e2e_ms"],
    }


def verify_run(rows: Sequence[dict], collected: Collected, arm: str, plan: Sequence[dict], out_dir: Path,
               report_fn: Callable[[Path, int], dict] = report_cli) -> dict:
    """Join the client's view with the journal's (design §6.1, §6.2). Pure apart from writing files."""
    out_dir.mkdir(parents=True, exist_ok=True)
    chats = chat_rows(rows)
    index = index_journal(collected.messages)
    latency, completed, counts = index["latency"], index["completed"], index["counts"]
    client_ids = [r["request_id"] for r in chats if r["request_id"]]
    id_set = set(client_ids)
    n = len(chats)

    def missing(table: dict, ids: Iterable[str]) -> int:
        return sum(1 for i in ids if i not in table)

    on = arm == "on"
    full_path = out_dir / "journal-latency.jsonl"
    full_path.write_text("\n".join(m for m in collected.messages) + "\n", "utf-8")
    result: dict[str, Any] = {
        "arm": arm,
        "counts": {
            "client_chat_responses": n, "client_chat_with_id": len(client_ids),
            "client_ids_duplicated": len(client_ids) - len(id_set),
            "journal_messages": counts["messages"], "journal_access_lines": counts["access_lines"],
            "journal_non_json": counts["non_json"], "journal_dask_latency_logger": counts["dask_latency_logger"],
            "journal_latency_records": sum(len(v) for v in latency.values()),
            "journal_chat_completed": sum(len(v) for v in completed.values()),
            "binary_messages": collected.meta.get("binary", 0),
        },
        "collect": {"waited_s": collected.waited_s, "stable": collected.stable,
                    "export_bytes": collected.export_bytes, "cat_equals_json": collected.cat_equals_json,
                    "invocation_ids": len(collected.meta.get("invocations", ())),
                    "pids": sorted(collected.meta.get("pids", ()))},
        "completed": {
            "missing": missing(completed, id_set), "unexpected": sum(1 for k in completed if k not in id_set),
            "duplicated": sum(1 for v in completed.values() if len(v) > 1),
            "status_mismatch": sum(1 for r in chats if r["request_id"] in completed
                                   and completed[r["request_id"]][0].get("http_status") != r["status"]),
        },
    }
    if on:
        result["latency"] = {
            "missing": missing(latency, id_set), "unexpected": sum(1 for k in latency if k not in id_set),
            "duplicated": sum(1 for v in latency.values() if len(v) > 1),
            "status_mismatch": sum(1 for r in chats if r["request_id"] in latency
                                   and latency[r["request_id"]][0][1].get("http_status") != r["status"]),
            "e2e_duration_mismatch": sum(
                1 for r in chats if r["request_id"] in latency and r["request_id"] in completed
                and latency[r["request_id"]][0][1].get("e2e_ms") != completed[r["request_id"]][0].get("duration_ms")),
            "report": report_fn(full_path, n),
        }
        by_phase: dict[str, Any] = {}
        for item in plan:
            ids = [r["request_id"] for r in chats if r["phase"] == item["name"] and r["request_id"]]
            lines = [latency[i][0][0] for i in ids if i in latency]
            path = out_dir / f"journal-latency-{item['name']}.jsonl"
            path.write_text("\n".join(lines) + ("\n" if lines else ""), "utf-8")
            by_phase[item["name"]] = {
                "chat_responses": len(ids), "latency_missing": missing(latency, ids),
                "completed_missing": missing(completed, ids), "report": report_fn(path, len(ids)),
            }
        result["phases"] = by_phase
    canaries = build_canaries(rows)
    result["privacy"] = {**scan_privacy(collected.messages, canaries), "selftest_ok": privacy_selftest(canaries)}
    result["gates"] = run_gates(result, arm)
    return result


def run_gates(result: dict, arm: str) -> dict:
    """J1–J5 for one run (design §8). `None` means the gate does not apply to this arm."""
    counts, completed, privacy, collect = result["counts"], result["completed"], result["privacy"], result["collect"]
    n = counts["client_chat_responses"]
    base_ok = (completed["missing"] == 0 and completed["unexpected"] == 0 and completed["duplicated"] == 0
               and counts["client_chat_with_id"] == n and counts["client_ids_duplicated"] == 0
               and counts["journal_chat_completed"] == n)
    gates: dict[str, bool | None] = {"j1": None, "j2": None, "j3": None}
    if arm == "on":
        lat = result["latency"]
        rep = lat["report"]
        phases_ok = all(p["latency_missing"] == 0 and p["completed_missing"] == 0 and p["report"].get("exit_code") == 0
                        for p in result["phases"].values())
        gates["j1"] = bool(
            base_ok and lat["missing"] == 0 and lat["unexpected"] == 0 and lat["duplicated"] == 0
            and counts["journal_latency_records"] == n and rep.get("exit_code") == 0 and rep.get("invalid") == 0
            and rep.get("log_loss_verified") is True and phases_ok and collect["stable"]
        )
        gates["j2"] = bool(lat["status_mismatch"] == 0 and completed["status_mismatch"] == 0
                           and lat["e2e_duration_mismatch"] == 0 and rep.get("stage_sum_violations") == 0)
    else:
        gates["j3"] = bool(base_ok and counts["journal_dask_latency_logger"] == 0
                           and counts["journal_latency_records"] == 0 and collect["stable"])
    bad = {k: v for k, v in privacy["hits"].items() if k != "conversation_id"}
    gates["j4"] = bool(not bad and not privacy["in_latency_records"] and privacy["selftest_ok"])
    gates["j5"] = bool(counts["binary_messages"] == 0 and collect["cat_equals_json"] in (True, None))
    return gates


# ------------------------------------------------------------ observation


def egress_violations(ss_text: str, pid: int) -> list[str]:
    """Established connections of `pid` whose peer is not loopback (design §3.1 item 4)."""
    found = []
    for line in ss_text.splitlines():
        if f"pid={pid}," not in line and f"pid={pid})" not in line:
            continue
        fields = line.split()
        # `ss … state established` has no State column, plain `ss` has one: the peer is whatever
        # sits right before the process field in both.
        owner = next((i for i, f in enumerate(fields) if f.startswith("users:")), None)
        peer = fields[owner - 1] if owner else ""
        host = peer.rsplit(":", 1)[0].strip("[]")
        if not (host.startswith("127.") or host in ("::1", "localhost")):
            found.append(peer)
    return found


def _cgroup_dir(pid: int) -> Path | None:
    try:
        for line in Path(f"/proc/{pid}/cgroup").read_text().splitlines():
            if line.startswith("0::"):
                return Path("/sys/fs/cgroup") / line[3:].lstrip("/")
    except OSError:
        pass
    return None


def _proc_sample(pid: int, cgroup: Path | None) -> dict | None:
    try:
        stat = Path(f"/proc/{pid}/stat").read_text().rsplit(")", 1)[1].split()
        status = Path(f"/proc/{pid}/status").read_text()
        hz = os.sysconf("SC_CLK_TCK")
        sample = {
            "t": time.time(), "cpu_s": (int(stat[11]) + int(stat[12])) / hz,
            "rss_kb": int(re.search(r"VmRSS:\s+(\d+)", status).group(1)),  # type: ignore[union-attr]
            "threads": int(re.search(r"Threads:\s+(\d+)", status).group(1)),  # type: ignore[union-attr]
            "state": stat[0],
        }
    except (OSError, IndexError, AttributeError, ValueError):
        return None
    if cgroup is not None:
        try:
            sample["cgroup_memory"] = int((cgroup / "memory.current").read_text())
        except (OSError, ValueError):
            pass
    return sample


class Sampler(threading.Thread):
    """Reads the staging process once a second; also checks its sockets every few samples."""

    def __init__(self, pid: int, interval: float = 1.0) -> None:
        super().__init__(daemon=True)
        self.pid, self.interval = pid, interval
        # Only the unit's own cgroup describes the staging server; a shared one (the login session
        # a local rehearsal runs in) would charge it with everything else in that session.
        cgroup = _cgroup_dir(pid)
        self.cgroup = cgroup if cgroup is not None and cgroup.name.startswith(UNIT_PREFIX) else None
        self.samples: list[dict] = []
        self.egress: list[str] = []
        self._halt = threading.Event()

    def run(self) -> None:
        if sys.platform == "darwin":
            return  # Local rehearsal has neither procfs nor Linux ss.
        tick = 0
        while not self._halt.is_set():
            sample = _proc_sample(self.pid, self.cgroup)
            if sample is not None:
                self.samples.append(sample)
            if tick % 3 == 0:
                try:
                    self.egress += egress_violations(_run(["ss", "-tnpH", "state", "established"]).stdout, self.pid)
                except (OSError, subprocess.SubprocessError):
                    pass
            tick += 1
            self._halt.wait(self.interval)

    def stop(self) -> dict:
        self._halt.set()
        self.join(timeout=10)
        return self.summary()

    def summary(self) -> dict:
        if sys.platform == "darwin":
            return {"samples": 0, "egress": None, "cpu_seconds": None, "rss_kb_peak": None,
                    "threads_peak": None, "cgroup_memory_peak": None, "states": None}
        if not self.samples:
            return {"samples": 0, "egress": self.egress}
        first, last = self.samples[0], self.samples[-1]
        memory = [s["cgroup_memory"] for s in self.samples if "cgroup_memory" in s]
        return {
            "samples": len(self.samples), "cpu_seconds": last["cpu_s"] - first["cpu_s"],
            "rss_kb_peak": max(s["rss_kb"] for s in self.samples), "threads_peak": max(s["threads"] for s in self.samples),
            "cgroup_memory_peak": max(memory) if memory else None, "states": sorted({s["state"] for s in self.samples}),
            "egress": sorted(set(self.egress)),
        }

    def memory_now(self) -> int | None:
        """Bytes charged to the server: its unit's cgroup if it has one, else its resident set."""
        if not self.samples:
            return None
        last = self.samples[-1]
        return last.get("cgroup_memory", last["rss_kb"] * 1024)


# ---------------------------------------------------------- run orchestration


def loadavg1() -> float:
    if sys.platform == "darwin":
        return os.getloadavg()[0]
    return float(Path("/proc/loadavg").read_text().split()[0])


def phase_stats(rows: Sequence[dict], summary: dict) -> dict:
    """Client-side numbers of one measured phase: 2xx population only for the latency (design §5.3)."""
    own = [r for r in rows if r["phase"] == summary["name"] and r["role"] == "measure"]
    ok = [r["latency_ms"] for r in own if r["status"] is not None and 200 <= r["status"] < 300]
    done = sum(1 for r in own if r["status"] is not None)
    return {
        "name": summary["name"], "concurrency": summary["concurrency"], "requests": len(own),
        "latency_2xx": ab.summarize(ok), "throughput_rps": done / summary["wall_s"] if summary["wall_s"] else None,
        "wall_s": summary["wall_s"],
    }


def error_counts(rows: Sequence[dict]) -> dict:
    """E1: anything but the expected status, any transport error, any 5xx — over every request."""
    return {
        "requests": len(rows),
        "unexpected_status": sum(1 for r in rows if r["status"] is not None and r["status"] != r["expected_status"]),
        "transport_errors": sum(1 for r in rows if r["error"] is not None or r["status"] is None),
        "http_5xx": sum(1 for r in rows if r["status"] is not None and r["status"] >= 500),
    }


def lines_per_request(rows: Sequence[dict], messages: Sequence[str], phase: str, n: int) -> float:
    """Journal lines one measured request costs, preparation included (feeds the §5.2 rule)."""
    own = [r for r in rows if r["phase"] == phase]
    ids = {r["request_id"] for r in own if r["request_id"]}
    json_lines = sum(1 for m in messages if (rec := _parse(m)) is not None and rec.get("request_id") in ids)
    return (json_lines + len(own)) / n if n else 0.0


def run_one(backend, out_root: Path, *, run_id: str, arm: str, rep: int, plan_kind: str = "main",
            lpr: float | None = None, journal_written_mib: float = 0.0, between_extra=None,
            report_fn: Callable[[Path, int], dict] = report_cli, cpus: bool = True,
            plan_override: Sequence[Phase] | None = None) -> dict:
    """One server lifetime: start → load → stop → collect → verify. Always stops the server."""
    out = out_root / run_id
    out.mkdir(parents=True, exist_ok=True)
    plan = list(plan_override) if plan_override is not None else build_plan(plan_kind, lpr)
    if cpus and hasattr(os, "sched_setaffinity"):
        try:
            os.sched_setaffinity(0, set(CLIENT_CPUS))
        except OSError:
            pass
    prod_before = prod_snapshot()
    result: dict[str, Any] = {"run_id": run_id, "arm": arm, "rep": rep, "plan": plan_kind,
                              "backend": backend.kind, "prod_before": prod_before, "aborted": None}
    rows: list[dict] = []
    sampler: Sampler | None = None
    summaries: list[dict] = []
    try:
        if journal_written_mib * JOURNAL_EXPORT_FACTOR > JOURNAL_BUDGET_MIB:
            raise Abort("journal write budget exhausted")
        pid = backend.start(run_id, arm, PROFILE)
        sampler = Sampler(pid)
        sampler.start()

        def between(phase: Phase) -> None:
            waited = 0.0
            while loadavg1() > LOAD_START_MAX:
                if waited >= LOAD_WAIT_MAX_S:
                    raise Abort(f"host loadavg stayed above {LOAD_START_MAX}")
                time.sleep(5)
                waited += 5
            changed = prod_changed(prod_before, prod_snapshot())
            if changed:
                raise Abort("production service changed: " + ",".join(changed))
            memory = sampler.memory_now() if sampler else None
            if memory is not None and memory > MEMORY_ABORT_FRACTION * MEMORY_HIGH_BYTES:
                raise Abort("staging memory above 90% of MemoryHigh")
            if sampler and sampler.egress:
                raise Abort("non-loopback connection from the staging server")
            if not backend.alive():
                raise Abort("staging server is not running")
            if between_extra:
                between_extra(phase)

        summaries = asyncio.run(execute_plan(backend.port, plan, rows, between))
    except Abort as exc:
        result["aborted"] = str(exc)
    finally:
        # The server comes down first and whatever else fails here cannot stop that.
        try:
            backend.stop()
        finally:
            try:
                result["resources"] = sampler.stop() if sampler else None
            except Exception as exc:  # noqa: BLE001 - observation must not mask the run
                result["resources"] = {"error": type(exc).__name__}
            result["prod_after"] = prod_snapshot()
    result["prod_changed"] = prod_changed(prod_before, result["prod_after"])
    (out / "client.jsonl").write_text("".join(json.dumps(r, ensure_ascii=False) + "\n" for r in rows), "utf-8")
    collected = backend.collect(out)
    (out / "journal.cat").write_text("\n".join(collected.messages) + "\n", "utf-8")
    plan_info = [dataclasses.asdict(p) for p in plan]
    result["plan_phases"] = plan_info
    result["phase_summaries"] = summaries
    result["errors"] = error_counts(rows)
    result["stats"] = {s["name"]: phase_stats(rows, s) for s in summaries if s["measured"]}
    result["lines_per_request"] = {s["name"]: lines_per_request(rows, collected.messages, s["name"], s["n"])
                                  for s in summaries}
    result["verify"] = verify_run(rows, collected, arm, plan_info, out, report_fn)
    result["journal_export_bytes"] = collected.export_bytes
    result["backend_info"] = backend.info
    (out / "run.json").write_text(json.dumps(result, indent=2, ensure_ascii=False, default=_json_default), "utf-8")
    return result


def _json_default(value: Any) -> Any:
    if isinstance(value, (set, frozenset)):
        return sorted(value)
    raise TypeError(f"not serialisable: {type(value).__name__}")


# --------------------------------------------------------------- evaluation


def _median(values: Sequence[float]) -> float | None:
    return statistics.median(values) if values else None


def noise_floor(values: Sequence[float]) -> float | None:
    """Median |a − b| over every pair of the same-setting (OFF) values: the A/A spread."""
    diffs = [abs(a - b) for i, a in enumerate(values) for b in values[i + 1:]]
    return _median(diffs)


def paired(runs: Sequence[dict], cell: str, metric: str) -> dict | None:
    on = {r["rep"]: r["stats"][cell]["latency_2xx"][metric] for r in runs
          if r["arm"] == "on" and cell in r.get("stats", {})}
    off = {r["rep"]: r["stats"][cell]["latency_2xx"][metric] for r in runs
           if r["arm"] == "off" and cell in r.get("stats", {})}
    reps = sorted(set(on) & set(off))
    reps = [k for k in reps if on[k] is not None and off[k] is not None]
    if not reps:
        return None
    deltas = [on[k] - off[k] for k in reps]
    off_values = [off[k] for k in sorted(off) if off[k] is not None]
    off_mean = statistics.fmean(off_values)
    noise = noise_floor(off_values)
    return {
        "pairs": len(reps), "off_mean": off_mean, "on_mean": statistics.fmean(on[k] for k in reps),
        "delta_median": _median(deltas), "delta_min": min(deltas), "delta_max": max(deltas),
        "delta_rel_pct_median": _median(deltas) / off_mean * 100 if off_mean else None,
        "noise": noise, "noise_rel_pct": noise / off_mean * 100 if noise is not None and off_mean else None,
    }


def _gate(name: str, cell: str, stat: dict | None, limit: float, key: str, noise_key: str) -> dict:
    if stat is None or stat[key] is None or stat[noise_key] is None:
        return {"gate": name, "cell": cell, "status": "INCONCLUSIVE", "reason": "no paired data"}
    delta, noise = stat[key], stat[noise_key]
    status = "INCONCLUSIVE" if noise > limit else ("PASS" if delta <= limit else "FAIL")
    return {"gate": name, "cell": cell, "status": status, "delta": delta, "limit": limit, "noise": noise,
            "range": [stat["delta_min"], stat["delta_max"]] if key == "delta_median" else None,
            "indistinguishable_from_noise": abs(stat["delta_median"]) <= (stat["noise"] or 0)}


def detection_gate(probes: Sequence[dict]) -> dict:
    """D: when the journal lost records, the `--expected-count` check must have failed."""
    lossy = [p for p in probes if p["lost"] > 0]
    if not lossy:
        return {"gate": "D", "status": "NOT_VERIFIED", "reason": "no probe lost any record"}
    ok = all(p["detected"] for p in lossy)
    return {"gate": "D", "status": "PASS" if ok else "FAIL", "probes": [p["name"] for p in lossy]}


def evaluate(runs: Sequence[dict], probes: Sequence[dict], ops: dict | None = None) -> dict:
    """Design §8. INCONCLUSIVE and NOT_VERIFIED count as not met; they are never promoted to PASS."""
    ops = ops or {}
    on = [r for r in runs if r["arm"] == "on"]
    off = [r for r in runs if r["arm"] == "off"]

    def all_true(items: Sequence[dict], gate: str) -> bool:
        vals = [r["verify"]["gates"][gate] for r in items]
        return bool(items) and all(v is True for v in vals)

    gates: list[dict] = [
        {"gate": "J1", "status": "PASS" if all_true(on, "j1") else "FAIL"},
        {"gate": "J2", "status": "PASS" if all_true(on, "j2") else "FAIL"},
        {"gate": "J3", "status": "PASS" if all_true(off, "j3") else "FAIL"},
        {"gate": "J4", "status": "PASS" if all_true(runs, "j4") else "FAIL"},
        {"gate": "J5", "status": "PASS" if all_true(runs, "j5") else "FAIL"},
    ]
    errors_ok = bool(runs) and all(
        r["errors"]["unexpected_status"] == 0 and r["errors"]["transport_errors"] == 0 and r["errors"]["http_5xx"] == 0
        and not r.get("aborted") for r in runs)
    gates.append({"gate": "E1", "status": "PASS" if errors_ok else "FAIL"})
    ops_ok = bool(runs) and all(not r.get("prod_changed") for r in runs) and ops.get("untouched", True)
    gates.append({"gate": "E2", "status": "PASS" if ops_ok else "FAIL"})
    cell = f"c{GATE_CONCURRENCY}"
    gates.append(_gate("L1 p50 abs ms", cell, paired(runs, cell, "p50"), CRITERIA["l1_p50_abs_ms"],
                       "delta_median", "noise"))
    gates.append(_gate("L1 p95 abs ms", cell, paired(runs, cell, "p95"), CRITERIA["l1_p95_abs_ms"],
                       "delta_median", "noise"))
    for c in CRITERIA["l2_concurrencies"]:
        gates.append(_gate("L2 p50 rel %", f"c{c}", paired(runs, f"c{c}", "p50"), CRITERIA["l2_p50_rel_pct"],
                           "delta_rel_pct_median", "noise_rel_pct"))
        gates.append(_gate("L2 p95 rel %", f"c{c}", paired(runs, f"c{c}", "p95"), CRITERIA["l2_p95_rel_pct"],
                           "delta_rel_pct_median", "noise_rel_pct"))
    gates.append(detection_gate(probes))
    statuses = [g["status"] for g in gates]
    verdict = "FAIL" if "FAIL" in statuses else ("INCONCLUSIVE" if set(statuses) - {"PASS"} else "PASS")
    saturation = {f"c{c}": {m: paired(runs, f"c{c}", m) for m in ("p50", "p95")} for c, _ in CELLS
                  if c not in (GATE_CONCURRENCY, *CRITERIA["l2_concurrencies"])}
    return {"verdict": verdict, "gates": gates, "saturation_report_only": saturation,
            "criteria": {k: list(v) if isinstance(v, tuple) else v for k, v in CRITERIA.items()}}


# --------------------------------------------------------------------- probes


def analyze_probe_a(messages: Sequence[str], count: int, out_dir: Path,
                    report_fn: Callable[[Path, int], dict] = report_cli) -> dict:
    seqs = set()
    for message in messages:
        rec = _parse(message)
        if rec and str(rec.get("request_id", "")).startswith("probe-"):
            seqs.add(int(rec["request_id"].split("-")[1]))
    out_dir.mkdir(parents=True, exist_ok=True)
    path = out_dir / "probe-a.jsonl"
    path.write_text("\n".join(m for m in messages if _parse(m) is not None) + "\n", "utf-8")
    report = report_fn(path, count)
    prefix = 0
    while prefix in seqs:
        prefix += 1
    lost = count - len(seqs)
    return {"name": "P-a", "sent": count, "received": len(seqs), "lost": lost, "contiguous_prefix": prefix,
            "first_lost_seq": prefix if lost else None, "report_exit_code": report.get("exit_code"),
            "detected": report.get("exit_code") == 1 if lost else None}


def analyze_probe_b(result: dict) -> dict:
    v = result["verify"]
    counts = v["counts"]
    n = counts["client_chat_responses"]
    rep = v.get("latency", {}).get("report", {})
    lost = n - counts["journal_latency_records"]
    return {"name": "P-b", "sent": n, "latency_records": counts["journal_latency_records"],
            "completed_records": counts["journal_chat_completed"], "access_lines": counts["journal_access_lines"],
            "client_requests_total": result["errors"]["requests"], "lost": lost,
            "lost_completed": n - counts["journal_chat_completed"], "report_exit_code": rep.get("exit_code"),
            "detected": rep.get("exit_code") == 1 if lost > 0 else None}


# ----------------------------------------------------------------- environment


def _git(*args: str) -> str | None:
    out = _run(["git", "-C", str(REPO_ROOT), *args])
    return out.stdout.strip() if out.returncode == 0 else None


def environment() -> dict:
    import httpx
    import uvicorn

    darwin = sys.platform == "darwin"
    return {
        "python": platform.python_version(), "uvicorn": uvicorn.__version__, "httpx": httpx.__version__,
        "kernel": platform.release(),
        "systemd": None if darwin else (_run(["systemctl", "--version"]).stdout.splitlines() or [""])[0],
        "cpu_model": macos_metrics.cpu_model() if darwin else next(
            (ln.split(":", 1)[1].strip() for ln in Path("/proc/cpuinfo").read_text().splitlines()
             if ln.startswith("model name")), None
        ),
        "loadavg": None if darwin else Path("/proc/loadavg").read_text().strip(),
        "git_commit": _git("rev-parse", "HEAD"),
        "git_dirty": bool(_git("status", "--porcelain")),
        "design_sha256": hashlib.sha256(DESIGN_DOC.read_bytes()).hexdigest(),
    }


# ------------------------------------------------------------------------ CLI


def _backend(args: argparse.Namespace):
    if args.backend == "local":
        return LocalBackend(args.port)
    return SystemdBackend(Systemd(execute=args.execute), port=args.port)


def cmd_snapshot(args: argparse.Namespace) -> int:
    snap = {"prod": prod_snapshot(), "journal": journal_state(), "environment": environment(),
            "port_free": {str(PORT): port_free(PORT), str(PROD_PORT): port_free(PROD_PORT)},
            "leftover_units": Systemd(False).leftovers()}
    Path(args.out).write_text(json.dumps(snap, indent=2, ensure_ascii=False, default=_json_default), "utf-8")
    print(json.dumps({k: snap[k] for k in ("port_free", "leftover_units")}))
    return 0


def cmd_commands(args: argparse.Namespace) -> int:
    print(" \\\n  ".join(server_command(f"r1-{args.arm}", args.arm)))
    print()
    print(" \\\n  ".join(probe_command("probe-a")))
    return 0


def cmd_run_one(args: argparse.Namespace) -> int:
    if args.backend == "systemd" and not args.execute:
        print("[dry-run] would run:", " ".join(server_command(f"r{args.rep}-{args.arm}", args.arm)))
        return 0
    backend = _backend(args)
    out = Path(args.out)
    out.mkdir(parents=True, exist_ok=True)
    run_id = args.run_id or f"r{args.rep}-{args.arm}"
    plan = build_plan(args.plan, args.lines_per_request)
    state_before = None
    if args.backend == "systemd":
        written = written_export_bytes(out)
        allowed, estimate = budget_allows(written, plan_export_bytes(plan, args.arm))
        print(f"journal budget: written {written / 1048576:.1f} MiB export; this run adds "
              f"~{plan_export_bytes(plan, args.arm) / 1048576:.1f} MiB; estimate {estimate:.0f} of {JOURNAL_BUDGET_MIB} MiB")
        if not allowed:
            print("refusing to start: the journal write budget would be exceeded", file=sys.stderr)
            return 3
        state_before = journal_state()
        baseline_file = out / "journal-baseline.json"
        if not baseline_file.exists():
            baseline_file.write_text(json.dumps(state_before, ensure_ascii=False, default=_json_default), "utf-8")
        baseline = json.loads(baseline_file.read_text("utf-8"))
        reason = journal_guard(baseline, state_before)
        if reason:
            print(f"refusing to start: {reason}", file=sys.stderr)
            return 3
    result = run_one(backend, out, run_id=run_id, arm=args.arm, rep=args.rep, plan_kind=args.plan,
                     lpr=args.lines_per_request, plan_override=plan)
    extra: dict[str, Any] = {"journal_before": state_before}
    if args.backend == "systemd":
        extra["journal_after"] = journal_state()
        extra["cleanup"] = cleanup_check(Systemd(False), args.port)
        extra["journal_guard_after"] = journal_guard(baseline, extra["journal_after"])
    (out / run_id / "run-extra.json").write_text(
        json.dumps(extra, indent=2, ensure_ascii=False, default=_json_default), "utf-8")
    print(json.dumps({"run_id": result["run_id"], "aborted": result["aborted"], "gates": result["verify"]["gates"],
                      "errors": result["errors"], "lines_per_request": result["lines_per_request"],
                      "prod_changed": result["prod_changed"], "cleanup": extra.get("cleanup"),
                      "journal_guard_after": extra.get("journal_guard_after")}, indent=2))
    return 0 if not result["aborted"] and not extra.get("journal_guard_after") else 3


def cmd_probe_a(args: argparse.Namespace) -> int:
    if args.backend != "systemd":
        print("probe-a needs the systemd backend", file=sys.stderr)
        return 2
    if not args.allow_host_journal:
        print("probe-a writes to this host's journald and is not approved here: run it where the "
              "journal is isolated (design §6.3) and pass --allow-host-journal there", file=sys.stderr)
        return 2
    systemd = Systemd(execute=args.execute)
    argv = probe_command("probe-a", args.count)
    if not args.execute:
        print("[dry-run] " + " ".join(argv))
        return 0
    since = time.strftime("%Y-%m-%d %H:%M:%S")
    result = systemd.run(argv)
    if result.returncode != 0:
        print(result.stderr, file=sys.stderr)
        return 1
    unit = unit_name("probe-a")
    deadline = time.monotonic() + 120
    while systemd.active(unit) == "active" and time.monotonic() < deadline:
        time.sleep(1)
    backend = SystemdBackend(systemd)
    backend.unit = unit
    collected = backend.collect(Path(args.out))
    summary = analyze_probe_a(collected.messages, args.count, Path(args.out) / "probe-a")
    summary["suppressed_notices"] = suppressed_notices(since, time.strftime("%Y-%m-%d %H:%M:%S"))
    summary["export_bytes"] = collected.export_bytes
    (Path(args.out) / "probe-a.json").write_text(json.dumps(summary, indent=2, ensure_ascii=False), "utf-8")
    print(json.dumps(summary, indent=2, ensure_ascii=False))
    return 0


def cmd_emit_probe(args: argparse.Namespace) -> int:
    emit_probe(args.count)
    return 0


def _load_runs(directory: Path) -> tuple[list[dict], list[dict]]:
    runs = [json.loads(p.read_text("utf-8")) for p in sorted(directory.glob("r*/run.json"))]
    probes = []
    if (directory / "probe-a.json").exists():
        probes.append(json.loads((directory / "probe-a.json").read_text("utf-8")))
    if (directory / "probe-b" / "run.json").exists():
        probes.append(analyze_probe_b(json.loads((directory / "probe-b" / "run.json").read_text("utf-8"))))
    return runs, probes


def cmd_evaluate(args: argparse.Namespace) -> int:
    runs, probes = _load_runs(Path(args.input))
    result = evaluate(runs, probes)
    payload = {"result": result, "probes": probes, "runs": [r["run_id"] for r in runs],
               "design_sha256": hashlib.sha256(DESIGN_DOC.read_bytes()).hexdigest()}
    Path(args.json).write_text(json.dumps(payload, indent=2, ensure_ascii=False, default=_json_default), "utf-8")
    print(json.dumps({"verdict": result["verdict"], "gates": {g["gate"] + (" " + g["cell"] if "cell" in g else ""): g["status"]
                                                             for g in result["gates"]}}, indent=2))
    return 0


def cmd_verify(args: argparse.Namespace) -> int:
    directory = Path(args.run_dir)
    run = json.loads((directory / "run.json").read_text("utf-8"))
    rows = [json.loads(line) for line in (directory / "client.jsonl").read_text("utf-8").splitlines()]
    collected = Collected((directory / "journal.cat").read_text("utf-8").splitlines(), {}, 0.0, True)
    result = verify_run(rows, collected, run["arm"], run["plan_phases"], directory)
    print(json.dumps(result["gates"], indent=2))
    return 0


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n", 1)[0])
    sub = parser.add_subparsers(dest="command", required=True)

    def add_backend(p: argparse.ArgumentParser) -> None:
        p.add_argument("--backend", choices=("systemd", "local"), default="systemd")
        p.add_argument("--execute", action="store_true", help="really create/stop dask-l5-* user units")
        p.add_argument("--port", type=int, default=PORT)

    p = sub.add_parser("snapshot", help="read-only preflight state")
    p.add_argument("--out", required=True)
    p.set_defaults(func=cmd_snapshot)
    p = sub.add_parser("commands", help="print the systemd-run commands")
    p.add_argument("--arm", choices=("on", "off"), default="on")
    p.set_defaults(func=cmd_commands)
    p = sub.add_parser("run-one", help="one server lifetime")
    p.add_argument("--out", required=True)
    p.add_argument("--arm", choices=("on", "off"), required=True)
    p.add_argument("--rep", type=int, default=1)
    p.add_argument("--run-id")
    p.add_argument("--plan", choices=("main", "smoke", "overload"), default="main")
    p.add_argument("--lines-per-request", type=float)
    add_backend(p)
    p.set_defaults(func=cmd_run_one)
    p = sub.add_parser("probe-a", help="synthetic flood unit")
    p.add_argument("--out", required=True)
    p.add_argument("--count", type=int, default=PROBE_LINES)
    p.add_argument("--allow-host-journal", action="store_true")
    add_backend(p)
    p.set_defaults(func=cmd_probe_a)
    p = sub.add_parser("emit-probe", help="(runs inside the probe unit)")
    p.add_argument("--count", type=int, required=True)
    p.set_defaults(func=cmd_emit_probe)
    p = sub.add_parser("verify", help="re-verify a saved run")
    p.add_argument("--run-dir", required=True)
    p.set_defaults(func=cmd_verify)
    p = sub.add_parser("evaluate", help="judge all saved runs against the design")
    p.add_argument("--in", dest="input", required=True)
    p.add_argument("--json", required=True)
    p.set_defaults(func=cmd_evaluate)
    args = parser.parse_args(argv)
    return args.func(args)


if __name__ == "__main__":
    raise SystemExit(main())
