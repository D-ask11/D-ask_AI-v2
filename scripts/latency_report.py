#!/usr/bin/env python3
"""Aggregate the `dask.latency` chat records and say how far the numbers can be trusted.

    journalctl -u dask -o cat --since "…" --until "…" > run.jsonl
    python scripts/latency_report.py run.jsonl
    python scripts/latency_report.py run.jsonl --expected-count 1200 --format json
    cat run.jsonl | python scripts/latency_report.py - --by-outcome

Standard library only (ADR-020). It reads JSON-lines, keeps only records whose
`logger` is `dask.latency` and whose `message` is `chat latency`, and ignores every
other line.

Statistics
----------
All latencies are milliseconds, as written by the server. For each metric the report
gives the sample count, the arithmetic mean, p50, p95 and the maximum.

* A percentile is **nearest-rank**: with the sample sorted ascending, p is the value
  at 1-based rank ceil(p/100 * n). No interpolation, no trimming, no outlier removal.
  This is the convention of `scripts/retrieval_latency.py` and
  `scripts/phase2_final_integrity.py`.
* **p95 is not reported for fewer than 20 samples** (it would be the maximum under
  another name); the count says why.
* A stage that did not run for a request has no field in its record. It is excluded
  from that metric's sample, never counted as 0 ms, so each metric has its own count.
* The default population is the HTTP 2xx records: a rejected (4xx) or failed (5xx)
  request is not a served answer and would distort the distribution. `--population all`
  uses every valid record. Statistics are never averaged across windows: run the tool on
  the raw records of the whole window.

What "reliable" means here
--------------------------
The exit status is 0 only if every check passes:

* no matching record is invalid (malformed JSON that looks like a latency record, a
  missing `request_id` / `http_status` / `e2e_ms`, a negative, NaN, infinite or
  non-numeric latency, an out-of-range status, an unknown outcome or an unexpected
  field). Invalid records are **excluded** from every statistic and counted;
* no `request_id` appears twice (the log was concatenated or duplicated);
* no record's stage times add up to more than its `e2e_ms` (a stage counted twice);
* at least one valid record exists;
* with `--expected-count N`: the number of valid records equals N.

**Log loss is checked only against `--expected-count`.** Without it the report says the
loss was NOT verified and does not claim otherwise. With it, a match shows that the
number of valid records equals the number you supplied, and nothing more: the tool
cannot tell where N came from, and N must count every `POST /api/v1/chat` the server
answered (rejections and replays included). See ADR-020 §3.8 for the limits.

Privacy: the report prints counts, never a `request_id` value and never a raw input
line. Field names of unexpected fields are shown only if they look like identifiers.

Exit status: 0 reliable, 1 a check failed, 2 usage or unreadable input.
"""

from __future__ import annotations

import argparse
import json
import math
import re
import statistics
import sys
from collections import Counter
from collections.abc import Iterable, Iterator, Sequence

__all__ = ["analyze", "main", "nearest_rank", "render_table", "summarize"]

LOGGER = "dask.latency"
MESSAGE = "chat latency"

# Kept equal to `dask.latency` by `tests_app/test_latency_report.py`; this script must
# run on a machine where only the standard library is available.
STAGES = ("contextualize_ms", "retrieval_ms", "sufficiency_ms", "generation_ms")
METRICS = ("e2e_ms", *STAGES)
OUTCOMES = frozenset({"GROUNDED_ANSWER", "INSUFFICIENT_EVIDENCE", "STRUCTURED", "REPLAYED"})
ENVELOPE = frozenset({"timestamp", "level", "logger", "message", "request_id"})
ALLOWED = ENVELOPE | {"http_status", "chat_outcome", *METRICS}

MIN_P95_SAMPLES = 20
# Stage times and e2e are rounded to 3 decimals separately.
STAGE_SUM_TOLERANCE_MS = 0.005
NO_OUTCOME = "(none)"
POPULATIONS = {"2xx": "http_2xx", "all": "all_valid"}
EXAMPLE_LIMIT = 5

_IDENTIFIER = re.compile(r"^[A-Za-z_][A-Za-z0-9_]{0,39}$")
PERCENTILE_METHOD = (
    "nearest-rank: value at 1-based rank ceil(p/100*n) of the ascending sample; "
    "no interpolation"
)
LIMITATIONS = (
    "Log loss is verified only against --expected-count; the tool cannot know whether "
    "that count is right.",
    "Requests cancelled before a response (ADR-020 §3.3) write no record, so they make "
    "the valid count smaller than the number of requests sent.",
    "Percentiles are exact for the records given; they describe only the window and the "
    "environment that produced them.",
)


# --------------------------------------------------------------- statistics


def nearest_rank(ordered: Sequence[float], p: float) -> float:
    """The value at 1-based rank ceil(p/100 * n) of an ascending sample."""
    if not ordered:
        raise ValueError("percentile of an empty sample")
    return ordered[max(1, math.ceil(p / 100 * len(ordered))) - 1]


def summarize(values: Iterable[float]) -> dict:
    """count / mean / p50 / p95 / max in the unit of the input; `None` where undefined."""
    ordered = sorted(values)
    n = len(ordered)
    if n == 0:
        return {"count": 0, "mean": None, "p50": None, "p95": None, "max": None,
                "p95_note": "no samples"}
    enough = n >= MIN_P95_SAMPLES
    return {
        "count": n,
        "mean": round(statistics.fmean(ordered), 3),
        "p50": round(nearest_rank(ordered, 50), 3),
        "p95": round(nearest_rank(ordered, 95), 3) if enough else None,
        "max": round(ordered[-1], 3),
        "p95_note": None if enough else f"not reported: n < {MIN_P95_SAMPLES}",
    }


# ---------------------------------------------------------------- reading


def _is_number(value: object) -> bool:
    return isinstance(value, (int, float)) and not isinstance(value, bool)


def _validate(record: dict) -> tuple[str | None, list[str]]:
    """The first reason a matching record is invalid, plus any unexpected field names."""
    unexpected = [k for k in record if k not in ALLOWED]
    for field in ("request_id", "http_status", "e2e_ms"):
        if field not in record:
            return f"missing_{field}", unexpected
    request_id = record["request_id"]
    if not isinstance(request_id, str) or not request_id:
        return "invalid_request_id", unexpected
    status = record["http_status"]
    if not isinstance(status, int) or isinstance(status, bool) or not 100 <= status <= 599:
        return "invalid_http_status", unexpected
    for field in METRICS:
        if field not in record:
            continue
        value = record[field]
        if not _is_number(value):
            return "non_numeric_latency", unexpected
        if not math.isfinite(value):
            return "non_finite_latency", unexpected
        if value < 0:
            return "negative_latency", unexpected
    if "chat_outcome" in record and record["chat_outcome"] not in OUTCOMES:
        return "invalid_chat_outcome", unexpected
    if unexpected:
        return "unexpected_field", unexpected
    return None, unexpected


def _http_class(status: int) -> str:
    return {2: "2xx", 4: "4xx", 5: "5xx"}.get(status // 100, "other")


def analyze(inputs: Iterable[tuple[str, Iterable[str]]], *, expected_count: int | None = None) -> dict:
    """Read `(label, lines)` inputs and build the report. Never prints, never raises on data."""
    lines = Counter()
    invalid = Counter()
    examples: dict[str, list[str]] = {}
    unexpected_names: Counter = Counter()
    valid: list[tuple[int, str | None, dict[str, float]]] = []
    seen: Counter = Counter()
    stage_sum_violations = 0
    labels: list[str] = []

    def reject(reason: str, where: str) -> None:
        invalid[reason] += 1
        bucket = examples.setdefault(reason, [])
        if len(bucket) < EXAMPLE_LIMIT:
            bucket.append(where)

    for index, (label, source) in enumerate(inputs, start=1):
        labels.append(label)
        for number, raw in enumerate(source, start=1):
            lines["total"] += 1
            text = raw.strip()
            where = f"{index}:{number}"
            if not text:
                lines["blank"] += 1
                continue
            try:
                record = json.loads(text)
            except (ValueError, RecursionError):
                # Other programs write plain text to the same stream. A line that names this
                # record but is not JSON is a damaged record, not noise.
                if MESSAGE in text or LOGGER in text:
                    lines["matched"] += 1
                    reject("malformed_json", where)
                else:
                    lines["ignored_non_json"] += 1
                continue
            if not isinstance(record, dict) or record.get("logger") != LOGGER or (
                record.get("message") != MESSAGE
            ):
                lines["ignored_other_log"] += 1
                continue
            lines["matched"] += 1
            reason, unexpected = _validate(record)
            for name in unexpected:
                unexpected_names[name if _IDENTIFIER.match(name) else "<non-identifier>"] += 1
            if reason is not None:
                reject(reason, where)
                continue
            metrics = {m: float(record[m]) for m in METRICS if m in record}
            if sum(metrics.get(s, 0.0) for s in STAGES) > metrics["e2e_ms"] + STAGE_SUM_TOLERANCE_MS:
                stage_sum_violations += 1
            seen[record["request_id"]] += 1
            valid.append((record["http_status"], record.get("chat_outcome"), metrics))

    duplicated = {rid: c for rid, c in seen.items() if c > 1}
    n_valid = len(valid)
    n_invalid = sum(invalid.values())

    def population(rows: list) -> dict:
        groups: dict[str, list] = {}
        for _, outcome, metrics in rows:
            groups.setdefault(outcome or NO_OUTCOME, []).append(metrics)

        def metric_table(metric_rows: list[dict]) -> dict:
            return {m: summarize(r[m] for r in metric_rows if m in r) for m in METRICS}

        return {
            "requests": len(rows),
            "metrics": metric_table([m for _, _, m in rows]),
            "by_chat_outcome": {
                name: {"requests": len(g), "metrics": metric_table(g)}
                for name, g in sorted(groups.items())
            },
        }

    http = Counter(_http_class(status) for status, _, _ in valid)
    outcomes = Counter(outcome or NO_OUTCOME for _, outcome, _ in valid)

    checks = {
        "valid_records_present": {"status": "pass" if n_valid else "fail", "valid": n_valid},
        "invalid_records": {"status": "fail" if n_invalid else "pass", "invalid": n_invalid},
        "duplicate_request_ids": {
            "status": "fail" if duplicated else "pass",
            "duplicated_ids": len(duplicated),
            "extra_records": sum(c - 1 for c in duplicated.values()),
        },
        "stage_sum_within_e2e": {
            "status": "fail" if stage_sum_violations else "pass",
            "violations": stage_sum_violations,
            "tolerance_ms": STAGE_SUM_TOLERANCE_MS,
        },
    }
    if expected_count is None:
        checks["expected_count"] = {
            "status": "not_checked",
            "note": "log loss was NOT verified: no --expected-count was given",
        }
    else:
        checks["expected_count"] = {
            "status": "pass" if n_valid == expected_count else "fail",
            "expected": expected_count,
            "valid": n_valid,
            "difference": n_valid - expected_count,
        }

    return {
        "schema_version": 1,
        "tool": "latency_report",
        "unit": "ms",
        "percentile_method": PERCENTILE_METHOD,
        "min_samples_for_p95": MIN_P95_SAMPLES,
        "inputs": labels,
        "lines": dict(lines),
        "records": {
            "matched": lines["matched"],
            "valid": n_valid,
            "invalid": n_invalid,
            "invalid_reasons": dict(sorted(invalid.items())),
            "invalid_examples": {k: v for k, v in sorted(examples.items())},
            "unexpected_field_names": dict(unexpected_names.most_common(10)),
        },
        "requests": {
            "valid": n_valid,
            "http": {k: http.get(k, 0) for k in ("2xx", "4xx", "5xx", "other")},
            "chat_outcome": dict(sorted(outcomes.items())),
        },
        "populations": {
            POPULATIONS["2xx"]: population([r for r in valid if 200 <= r[0] < 300]),
            POPULATIONS["all"]: population(valid),
        },
        "validation": {
            "passed": all(c["status"] != "fail" for c in checks.values()),
            "log_loss_verified": checks["expected_count"]["status"] == "pass",
            "checks": checks,
            "limitations": list(LIMITATIONS),
        },
    }


# ---------------------------------------------------------------- output


def _fmt(value: float | None) -> str:
    if value is None:
        return "n/a"
    return f"{value:.3f}"


def _metric_rows(metrics: dict) -> list[str]:
    head = f"  {'metric':<18}{'n':>7}{'mean':>12}{'p50':>12}{'p95':>12}{'max':>12}"
    rows = [head]
    for name in METRICS:
        m = metrics[name]
        rows.append(
            f"  {name:<18}{m['count']:>7}{_fmt(m['mean']):>12}{_fmt(m['p50']):>12}"
            f"{_fmt(m['p95']):>12}{_fmt(m['max']):>12}"
        )
    return rows


def render_table(report: dict, *, population: str = "2xx", by_outcome: bool = False) -> str:
    key = POPULATIONS[population]
    pop = report["populations"][key]
    rec, req, val = report["records"], report["requests"], report["validation"]
    out = [
        "D-ask chat latency report",
        f"unit: {report['unit']}   percentiles: {report['percentile_method']}",
        f"p95 is reported only for n >= {report['min_samples_for_p95']}; "
        "a stage that did not run is excluded from its own sample, never counted as 0",
        "",
        f"inputs: {len(report['inputs'])}   lines: {report['lines'].get('total', 0)}   "
        f"ignored: {report['lines'].get('ignored_other_log', 0)} other-log, "
        f"{report['lines'].get('ignored_non_json', 0)} non-JSON",
        f"records: matched {rec['matched']}  valid {rec['valid']}  invalid {rec['invalid']}",
    ]
    for reason, count in rec["invalid_reasons"].items():
        where = ", ".join(rec["invalid_examples"].get(reason, []))
        out.append(f"  invalid {reason}: {count}   (input:line {where})")
    if rec["unexpected_field_names"]:
        out.append(f"  unexpected fields: {rec['unexpected_field_names']}")
    http = req["http"]
    out.append(
        f"http: 2xx {http['2xx']}  4xx {http['4xx']}  5xx {http['5xx']}  other {http['other']}"
    )
    out.append(
        "chat_outcome: "
        + "  ".join(f"{k} {v}" for k, v in req["chat_outcome"].items())
        if req["chat_outcome"]
        else "chat_outcome: -"
    )
    out.append("")
    label = "HTTP 2xx records" if population == "2xx" else "all valid records"
    excluded = (
        f"; not in these statistics: 4xx {http['4xx']}, 5xx {http['5xx']}, other {http['other']}"
        if population == "2xx"
        else ""
    )
    out.append(f"latency population: {label} (n={pop['requests']}){excluded}")
    out.extend(_metric_rows(pop["metrics"]))
    for name in METRICS:
        note = pop["metrics"][name]["p95_note"]
        if note and pop["metrics"][name]["count"]:
            out.append(f"  note: {name} p95 {note}")
    if by_outcome:
        for outcome, group in pop["by_chat_outcome"].items():
            out.append("")
            out.append(f"by chat_outcome = {outcome} (n={group['requests']})")
            out.extend(_metric_rows(group["metrics"]))
    out.append("")
    out.append("validation")
    for name, check in val["checks"].items():
        detail = {k: v for k, v in check.items() if k not in ("status", "note")}
        text = check.get("note") or ", ".join(f"{k}={v}" for k, v in detail.items())
        out.append(f"  [{check['status']:^11}] {name}: {text}")
    if not val["log_loss_verified"]:
        out.append("  log loss was NOT verified" + (
            "" if val["checks"]["expected_count"]["status"] == "not_checked"
            else " (expected count did not match)"
        ))
    result = "PASS" if val["passed"] else "FAIL"
    if val["passed"] and not val["log_loss_verified"]:
        result += " (checks passed; log loss not verified)"
    out.append(f"RESULT: {result}")
    return "\n".join(out)


# ------------------------------------------------------------------- CLI


def _non_negative_int(text: str) -> int:
    try:
        value = int(text)
    except ValueError:
        raise argparse.ArgumentTypeError("must be an integer") from None
    if value < 0:
        raise argparse.ArgumentTypeError("must be >= 0")
    return value


def _read(paths: Sequence[str]) -> Iterator[tuple[str, Iterable[str]]]:
    for path in paths or ["-"]:
        if path == "-":
            # A damaged byte must become a damaged (and counted) line, not a crash.
            if hasattr(sys.stdin, "reconfigure"):
                sys.stdin.reconfigure(errors="replace")
            yield "-", sys.stdin
            continue
        with open(path, encoding="utf-8", errors="replace") as handle:
            yield path, handle


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Aggregate dask.latency chat records (JSON lines) and check their reliability.",
    )
    parser.add_argument("inputs", nargs="*", metavar="FILE", help="JSONL files; '-' or none reads stdin")
    parser.add_argument("--expected-count", type=_non_negative_int, metavar="N",
                        help="number of chat requests the server answered; fails on mismatch")
    parser.add_argument("--format", choices=("table", "json"), default="table")
    parser.add_argument("--population", choices=tuple(POPULATIONS), default="2xx",
                        help="table only: 2xx (default) or all valid records")
    parser.add_argument("--by-outcome", action="store_true", help="table only: one block per chat_outcome")
    args = parser.parse_args(argv)
    try:
        report = analyze(_read(args.inputs), expected_count=args.expected_count)
    except OSError as exc:
        print(f"latency_report: cannot read input: {exc.strerror or type(exc).__name__}", file=sys.stderr)
        return 2
    if args.format == "json":
        print(json.dumps(report, ensure_ascii=False, indent=2, allow_nan=False))
    else:
        print(render_table(report, population=args.population, by_outcome=args.by_outcome))
    return 0 if report["validation"]["passed"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
