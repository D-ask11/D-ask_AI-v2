#!/usr/bin/env python3
"""What the monthly budget guard is, for an operator (M11-4 S10, ADR-023 §3.8).

    set -a; . /etc/dask/dask.env; set +a            # the service's own DASK_* settings
    python scripts/budget_report.py                  # this month, human readable
    python scripts/budget_report.py --json           # the same, one JSON object
    python scripts/budget_report.py --month 2026-09  # another month's spend, orphans and checkpoint (state is always "now")
    python scripts/budget_report.py --readiness      # only: can the guard enforce, and if not why not (exit 0 only if it can)
    python scripts/budget_report.py --journal-callids FILE
                                                     # count the orphans whose call id FILE names (see below)

It reads. It never writes: one `READ ONLY` transaction at one snapshot and one database instant (so the readiness,
the spend, the continuity and the orphans of one report are the same moment's), no advisory lock, no epoch, no
reservation, no settlement, no observation — and it never reaches a provider and never reads a provider key. It
needs only `SELECT` on the guard's tables: run it with `DASK_DATABASE_URL` set to a read-only role if you have one.
Nothing it prints is a prompt, a question, an answer, a key, a connection string or a call id; a failure is named by
its kind, never by the database's own message (which can carry a host, a role or a URL).

`--journal-callids FILE`: the usage ledger logs `llm usage ledger write failed` with the call id of every write it could
not make. Save those lines (`journalctl -u dask … > FILE`); every 32-hex token in the file is read as a call id, and the
report says how many of the month's orphans are among them — the ones whose missing ledger row the journal explains.
The ids themselves are never listed.

Exit codes (a report):
    0   nothing to look at
    10  something worth a look: reconciliation due/stale, little or no budget left, orphans at 5% of the month's
        reservations or more, a SHADOW window that has ended (and has not been confirmed as ENFORCE)
    20  something that should not happen: an assumption violated (I1-I4), a ledger row nobody reserved, the provider's
        own figure above the guard's, a call that cost more than its reservation, a call answered without a recorded
        response that was not a failure
    11  `--readiness` only: the guard is not ready (a report with `ready=false` is not by itself an anomaly)
Exit codes (a failure; the report is not made):
    2   the command line is wrong (including a journal file that cannot be read)
    30  CONFIG_INVALID  the settings are invalid (`DASK_*`; the message names the variable, never a value)
    31  GUARD_OFF       `DASK_BUDGET_GUARD_MODE` is OFF here: there is nothing to report on
    40  DATABASE_UNAVAILABLE   the database could not be reached or refused the login
    41  PERMISSION_DENIED      the role may not read what the report needs
    42  DATABASE_MISMATCH      the database is not the one the service requires (environment marker, schema revision)
    43  TIMEOUT                a statement or the connection pool timed out
    50  INTERNAL_ERROR         anything else (the exception's class name only)
"""

from __future__ import annotations

import argparse
import json
import re
import sys
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any, TextIO

EXIT_NOT_READY = 11
EXIT_USAGE = 2
JOURNAL_MAX_BYTES = 50 * 1024 * 1024
_CALL_ID = re.compile(r"(?<![0-9a-f])[0-9a-f]{32}(?![0-9a-f])")
_URL = re.compile(r"[A-Za-z][A-Za-z0-9+.-]*://\S+")
_SECRETISH = re.compile(r"(?i)(password|passwd|secret|token|api[_-]?key)\s*[=:]\s*\S+")
STATEMENT_TIMEOUT_MS = 30_000  # an operator's tool, not a request: a bigger month may take a while to read


class Failure(Exception):
    """A report that could not be made: its kind, its exit code, and a message that is safe to print."""

    def __init__(self, kind: str, code: int, message: str) -> None:
        super().__init__(message)
        self.kind, self.code, self.message = kind, code, message


def redact(text: str) -> str:
    """Whatever looks like a URL or a credential is replaced; used on every message that comes from a library."""
    return _SECRETISH.sub(lambda m: m.group(1) + "=[redacted]", _URL.sub("[redacted-url]", text))


_SQLSTATE_IN_MESSAGE = re.compile(r"SQLSTATE ([0-9A-Z]{5})")


def _by_state(state: str | None, name: str) -> Failure | None:
    if state == "42501" or name == "InsufficientPrivilege":
        return Failure(
            "PERMISSION_DENIED", 41,
            "the database role may not read what this report needs (SELECT on the guard's tables)",
        )
    if state in ("57014", "55P03") or name in ("QueryCanceled", "LockNotAvailable", "TimeoutError"):
        return Failure("TIMEOUT", 43, "a statement or the connection pool timed out")
    if isinstance(state, str) and (state.startswith("08") or state.startswith("28")):
        return Failure("DATABASE_UNAVAILABLE", 40, "the database could not be reached, or refused the login")
    return None


def classify_failure(exc: BaseException) -> Failure:
    """A kind, a code and a fixed sentence for an exception. A database exception's own text is never used."""
    if isinstance(exc, Failure):
        return exc
    from dask.errors import SystemFailure

    name = type(exc).__name__
    if isinstance(exc, SystemFailure):
        # The service's own start-up checks word a driver failure as "… (SQLSTATE nnnnn)" (class name and state only,
        # never the driver's text), so the state can be read back; what carries none is a refusal on its merits.
        found = _SQLSTATE_IN_MESSAGE.search(exc.message)
        by_state = _by_state(found.group(1) if found else None, "")
        if by_state is not None:
            return by_state
        if "unreachable or refused" in exc.message:
            return Failure("DATABASE_UNAVAILABLE", 40, "the database could not be reached, or refused the login")
        return Failure(
            "DATABASE_MISMATCH", 42,
            "the database is not the one the service requires (its environment marker or its schema revision)",
        )
    if isinstance(exc, ValueError):
        # Settings and our own refusals name variables, never values; redacted anyway.
        return Failure("CONFIG_INVALID", 30, redact(str(exc))[:400])
    state = getattr(getattr(exc, "orig", None), "sqlstate", None) or getattr(exc, "sqlstate", None)
    by_state = _by_state(state, name)
    if by_state is not None:
        return by_state
    if name in ("OperationalError", "InterfaceError", "ConnectionError", "OSError", "DBAPIError"):
        # No sqlstate: the connection never got as far as the server.
        return Failure("DATABASE_UNAVAILABLE", 40, "the database could not be reached, or refused the login")
    return Failure("INTERNAL_ERROR", 50, f"unexpected failure ({name})")


# ------------------------------------------------------------------------------------- reading


def read_journal_call_ids(path: str) -> frozenset[str]:
    file = Path(path)
    try:
        if file.stat().st_size > JOURNAL_MAX_BYTES:
            raise Failure("USAGE", EXIT_USAGE, "the journal file is larger than 50 MiB; narrow it (journalctl --since)")
        text = file.read_text(encoding="utf-8", errors="replace")
    except Failure:
        raise
    except OSError:
        raise Failure("USAGE", EXIT_USAGE, "the journal file cannot be read") from None
    return frozenset(_CALL_ID.findall(text))


def open_guard(environ: Mapping[str, str] | None):
    """The guard, built from the service's own settings and **not started**: no epoch is written."""
    from dask.composition_root.config import load_settings

    settings = load_settings(environ)
    if settings.budget_guard_mode == "OFF":
        raise Failure(
            "GUARD_OFF", 31,
            "DASK_BUDGET_GUARD_MODE is OFF in this environment: there is nothing to report on "
            "(run it with the service's environment)",
        )
    from dask.budget import GuardMode
    from dask.infrastructure.persistence.postgres_budget_guard import PostgresBudgetGuard, create_budget_engine
    from dask.infrastructure.persistence.postgres_conversations import (
        verify_database_environment,
        verify_schema_revision,
    )
    from dask.usage import new_call_id

    engine = create_budget_engine(
        settings.database_url,
        connect_timeout_seconds=settings.database_connect_timeout_seconds,
        pool_size=1,
        statement_timeout_ms=STATEMENT_TIMEOUT_MS,
    )
    try:
        # Reachability first, so that "cannot connect" is told from "connected to the wrong database": the start-up
        # checks word both as a store failure.
        from sqlalchemy import text

        with engine.connect() as probe:
            probe.execute(text("SELECT 1"))
        verify_database_environment(engine, settings.environment)  # both read-only
        verify_schema_revision(engine)
        return PostgresBudgetGuard(
            engine,
            settings.budget_config(),
            new_call_id(),  # an id nothing is ever written under: this process starts no epoch
            mode=GuardMode(settings.budget_guard_mode),
            model=settings.generation_model,
            service_tier_policy=settings.budget_service_tier_policy,
        )
    except BaseException:
        engine.dispose()
        raise


# ------------------------------------------------------------------------------------ rendering


def _usd(value: Any) -> str:
    from decimal import Decimal

    text = format(Decimal(str(value)), "f")
    if "." in text:
        text = text.rstrip("0").rstrip(".")
    return text or "0"


def _span(seconds: int | None) -> str:
    if seconds is None:
        return "-"
    sign = "-" if seconds < 0 else ""
    seconds = abs(seconds)
    days, rest = divmod(seconds, 86400)
    hours, rest = divmod(rest, 3600)
    return f"{sign}{days}d {hours}h {rest // 60}m"


def render_text(d: Mapping[str, Any]) -> str:
    """The report for a person. Every line is a fact of the report; none says `ready` that the report does not."""
    s, w, b, sp, o = d["state"], d["window"], d["budget"], d["spend"], d["orphans"]
    c, r, v, e = d["checkpoint"], d["reconciliation"], d["coverage"], d["epochs"]
    month_note = "" if d["month_is_current"] else "  (not the current month: the state is still now's)"
    lines = [
        f"D-ask budget guard — month {d['month']}{month_note} — as of {d['generated_at']}",
        "",
        f"STATE       {s['status']}",
        f"            mode={s['mode']} state={s['state']} ready={str(s['ready']).lower()} model={s['model'] or '-'}"
        f" checks={','.join(s['checks'])}",
    ]
    if s["reasons"]:
        lines.append(f"            not ready because: {', '.join(s['log_reasons'])}")
    if s["warnings"]:
        lines.append(f"            warnings: {', '.join(s['warnings'])}")
    if w["opened"] or s["state"] in ("SHADOW", "SHADOW_EXPIRED"):
        began = w["run_began_in"] or "-"
        if w["opened"]:
            lines.append(
                f"WINDOW      SHADOW opened {w['started_at']}, ends {w['ends_at']}"
                f" ({_span(w['seconds_remaining'])} left)" + ("  — OVER: " + s["state"] if w["expired"] else "")
            )
        else:
            lines.append(f"WINDOW      none: the current run began in {began}, which opens no window" + ("  — " + s["state"] if w["expired"] else ""))
    lines += [
        f"BUDGET      {_usd(b['monthly_budget_krw'])} KRW x {_usd(b['usable_ratio'])} usable = {_usd(b['usable_limit_krw'])} KRW"
        f" ({_usd(b['usable_limit_usd'])} USD at {_usd(b['effective_krw_per_usd'])} KRW/USD"
        + (f"; registered {_usd(b['registered_krw_per_usd'])}" if b["registered_krw_per_usd"] is not None else "; ceiling only")
        + ")",
        f"            spent {_usd(b['spent_krw'])} KRW ({b['percent_of_limit'] if b['percent_of_limit'] is not None else '-'}%)"
        f", remaining {_usd(b['remaining_krw'])} KRW"
        + ("  [EXHAUSTED]" if b["exhausted"] else "  [LOW HEADROOM]" if b["low_headroom"] else ""),
        f"SPEND       {_usd(sp['total_usd'])} USD over {sp['calls']} calls: settled {_usd(sp['actual_usd'])}"
        f" + held {_usd(sp['held_usd'])} + penalty {_usd(sp['penalty_usd'])}"
        + (f"; checkpoint prefix {_usd(sp['prefix_usd'])}" if c["valid"] else ""),
        f"HELD        {o['reservations']} reservations: {o['settled']} settled, {o['in_flight']} in flight, {o['orphans']} orphan"
        + (f" ({float(o['orphan_ratio']) * 100:.1f}%)" if o["orphan_ratio"] is not None else "")
        + f"; held {_usd(o['unsettled_usd'])} USD"
        + (f"; {o['not_sent']} settled at nothing (refused before any request)" if o.get("not_sent") else ""),
    ]
    if o["orphans"]:
        lines.append(
            f"            orphans hold {_usd(o['orphan_usd'])} USD = {_usd(o['orphan_krw'])} KRW"
            f" ({o['orphan_percent_of_limit']}% of the limit); oldest {_span(o['oldest_orphan_age_seconds'])}"
        )
        for cause, entry in o["by_cause"].items():
            lines.append(f"              {cause}: {entry['count']} ({_usd(entry['usd'])} USD)")
        if o["orphans_in_journal"] is not None:
            lines.append(f"            journal: {o['orphans_in_journal']} of {o['orphans']} orphans named in {o['journal_ids_given']} call ids")
    elif o["journal_ids_given"] is not None:
        lines.append(f"            journal: no orphans; {o['journal_ids_given']} call ids given")
    lines.append(
        "CHECKPOINT  "
        + (
            f"valid: cutoff {c['cutoff_at']}, external {_usd(c['external_usd'])} USD"
            if c["valid"]
            else f"none valid ({c['observations']} entered for the month)"
        )
        + ("; external exceeds the guard's own figure" if sp["external_exceeds_internal"] else "")
    )
    for ignored in c["ignored"]:
        lines.append(f"            ignored {ignored['observation_id']}: {', '.join(ignored['issues'])}")
    lines += [
        f"RECONCILE   {r['status']}: {_span(r['age_seconds'])} since {r['anchor']}"
        f" (due {r['due_at']}, blocks {r['stale_at']}; {_span(r['seconds_until_stale'])} until it blocks)",
        f"COVERAGE    continuity since {v['continuity_start'] or 'never'}; "
        + ("covered" if v["covered"] else "COVERAGE_GAP: no checkpoint and the run began inside the month")
        + f"; {v['unreserved_rows']} ledger rows nobody reserved since {v['unreserved_since']}"
        + ("  — BYPASS_SUSPECTED" if v["bypass_suspected"] else ""),
        "MODELS",
    ]
    for m in d["models"]:
        lines.append(
            f"            {m['model']}{' (guard model)' if m['guard_model'] else ''}: "
            + ("ready" if m["ready"] else "NOT ready: " + ", ".join(m["reasons"]))
        )
        lines.append(
            f"              price {m['price_id'] or 'none'}"
            + (f" checked {m['price_age_days']}d ago{' STALE' if m['price_stale'] else ''}" if m["price_id"] else "")
            + "; "
            + (
                f"attested {m['assumption_set']} policy={m['service_tier_policy']} regional={m['regional_processing']}"
                f" {m['assumption_age_days']}d ago{' STALE' if m['assumption_stale'] else ''}"
                if m["attested"]
                else "no attestation"
            )
            + ("; VIOLATED " + ", ".join(m["violated_invariants"]) if m["violated_invariants"] else "; no invariant violated")
        )
    lines += [
        f"EPOCHS      {e['total']} starts, {e['in_current_run']} in the current run; configuration {e['current_fingerprint'][:12]}"
        + (" = last start's" if e["matches_latest_epoch"] else " != the last start's (the configuration changed since)"),
    ]
    if e["config_changes"]:
        lines.append(f"            configuration changed at: {', '.join(e['config_changes'])} (shown, never blocking)")
    for entry in e["history"][-5:]:
        lines.append(
            f"              {entry['started_at']} {entry['mode']:<7} ledger={'on' if entry['ledger_enabled'] else 'off'}"
            f" {entry['config_fingerprint'][:12]}{' *' if entry['config_changed'] else ''}{' (this process)' if entry['current'] else ''}"
        )
    lines += [
        "SIGNALS     anomalies: " + (", ".join(d["anomalies"]) or "none"),
        "            warnings:  " + (", ".join(d["warnings"]) or "none"),
        f"EXIT        {d['exit_code']}",
    ]
    return "\n".join(lines)


def render_readiness(report: Any) -> str:
    lines = [
        report.status,
        f"ready={str(report.ready).lower()} state={report.state.value} mode={report.mode.value} model={report.model or '-'}",
    ]
    if not report.ready and report.reasons:
        lines.append("not ready because: " + ", ".join(r.value for r in report.log_reasons))
    if report.window_start is not None:
        lines.append(f"SHADOW window: opened {report.window_start.isoformat()}, ends {report.window_end.isoformat()}")
    if report.warnings:
        lines.append("warnings: " + ", ".join(w.value for w in report.warnings))
    return "\n".join(lines)


def readiness_dict(report: Any) -> dict[str, Any]:
    from dask.infrastructure.persistence.postgres_budget_diagnostics import jsonable

    return jsonable(
        {
            "status": report.status,
            "state": report.state.value,
            "mode": report.mode.value,
            "ready": report.ready,
            "reasons": [r.value for r in report.reasons],
            "log_reasons": [r.value for r in report.log_reasons],
            "warnings": [w.value for w in report.warnings],
            "complete": report.complete,
            "model": report.model,
            "month": report.month.label,
            "generated_at": report.now,
            "window_start": report.window_start,
            "window_end": report.window_end,
        }
    )


# ---------------------------------------------------------------------------------------- main


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="budget_report.py",
        description="Read-only report on the monthly budget guard (ADR-023). Reads the service's DASK_* settings.",
        epilog="Exit codes: 0 ok, 10 look, 20 anomaly, 11 not ready (--readiness), 2 usage, 30-50 failures "
        "(see the module docstring).",
    )
    parser.add_argument("--month", metavar="YYYY-MM", help="the month to report (default: the database's current month)")
    parser.add_argument("--json", action="store_true", help="one JSON object instead of text")
    parser.add_argument("--readiness", action="store_true", help="only whether the guard can enforce, and why not")
    parser.add_argument("--journal-callids", metavar="FILE", help="count the orphans whose call id FILE names")
    parser.add_argument("--epochs", type=int, default=20, metavar="N", help="how many recent starts to list (default 20)")
    return parser


def main(
    argv: Sequence[str] | None = None,
    environ: Mapping[str, str] | None = None,
    stdout: TextIO | None = None,
    stderr: TextIO | None = None,
) -> int:
    out = sys.stdout if stdout is None else stdout
    err = sys.stderr if stderr is None else stderr
    try:
        args = build_parser().parse_args(argv)
    except SystemExit as exit_:  # argparse: --help (0) or a usage error (2)
        return int(exit_.code or 0)
    if args.epochs < 1 or args.epochs > 1000:
        print("usage: --epochs must be between 1 and 1000", file=err)
        return EXIT_USAGE
    guard = None
    try:
        month = None
        if args.month is not None:
            from dask.usage_ledger import CalendarMonth

            try:
                month = CalendarMonth.parse(args.month)
            except ValueError:
                raise Failure("USAGE", EXIT_USAGE, "--month is written YYYY-MM") from None
        journal = None if args.journal_callids is None else read_journal_call_ids(args.journal_callids)
        guard = open_guard(environ)
        if args.readiness:
            report = guard.readiness()
            print(json.dumps(readiness_dict(report), indent=2, sort_keys=True) if args.json else render_readiness(report), file=out)
            return 0 if report.ready else EXIT_NOT_READY
        diagnostics = guard.diagnostics(month, journal_call_ids=journal, epoch_history=args.epochs)
        data = diagnostics.to_dict()
        print(json.dumps(data, indent=2, sort_keys=True) if args.json else render_text(data), file=out)
        return diagnostics.exit_code
    except BaseException as exc:  # noqa: BLE001 - every failure leaves as a kind and a code, nothing else
        if isinstance(exc, KeyboardInterrupt):
            raise
        failure = classify_failure(exc)
        if args.json:
            print(json.dumps({"error": {"kind": failure.kind, "exit_code": failure.code, "message": failure.message}}, sort_keys=True), file=out)
        else:
            print(f"budget_report: {failure.kind}: {failure.message}", file=err)
        return failure.code
    finally:
        if guard is not None:
            guard.close()


if __name__ == "__main__":
    raise SystemExit(main())
