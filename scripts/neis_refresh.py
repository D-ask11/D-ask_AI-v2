#!/usr/bin/env python3
"""Refresh and inspect the local NEIS snapshot cache (meals, academic schedule, timetable).

    NEIS_API_KEY=… python scripts/neis_refresh.py refresh   --cache-dir DIR [--dataset meals|schedule|timetable|all]
    python scripts/neis_refresh.py reconcile --cache-dir DIR [--format markdown|json]
    python scripts/neis_refresh.py meals     --cache-dir DIR [--date YYYY-MM-DD | --today | --tomorrow | --week]

`--dataset all` (the default, and what `dask-neis-refresh.timer` runs) is **meals and schedule only**.
The timetable is refreshed only when it is named: `--dataset timetable`. It has its own snapshot, its own
window (today -7 days .. +35 days, not the academic year) and, later, its own timer, so a timetable
problem cannot touch the other two and the existing timer keeps doing exactly what it did.

`refresh` is what `dask-neis-refresh.timer` runs (deploy/README.md). The key comes from
the environment only (`NEIS_API_KEY`); it is never accepted as an argument, printed, or
logged. A failed refresh keeps the previous snapshot and exits 1, so the unit shows as
failed while readers keep the last good data. Each dataset is refreshed on its own: a
failure of one, including a failed write (`OSError`), never stops the other.

Only one `refresh` runs per cache directory: it takes a non-blocking `flock` on
`<cache-dir>/.refresh.lock`. A second one fetches nothing, changes nothing, logs a
warning and exits 3. The kernel drops the lock when the process ends, however it ends.

`reconcile` classifies the cached NEIS schedule against the official calendar PDF
reference (`dask.structured_lookup.schedule_reconciliation`). It reports; it never
corrects either side.

Exit codes: 0 ok, 1 a refresh failed, 2 configuration or input error,
3 `refresh` skipped because another refresh holds the lock (nothing was attempted).
"""

from __future__ import annotations

import argparse
import datetime as dt
import fcntl
import json
import logging
import os
import re
import sys
from pathlib import Path

from dask.structured_lookup import (
    MEALS,
    SCHEDULE,
    TIMETABLE,
    JsonSnapshotStore,
    MealLookup,
    NeisClient,
    NeisConfig,
    NeisConfigError,
    NeisError,
    RefreshOutcome,
    RefreshStatus,
    SnapshotCorruptError,
    reconcile,
    refresh,
)
from dask.structured_lookup.meal_lookup import KST
from dask.structured_lookup.snapshot import os_error_summary

EXIT_OK = 0
EXIT_REFRESH_FAILED = 1
EXIT_CONFIG = 2
EXIT_LOCKED = 3  # not a success: the unit has no SuccessExitStatus, so a skipped run shows as failed

LOCK_NAME = ".refresh.lock"

_SPECS = {"meals": MEALS, "schedule": SCHEDULE, "timetable": TIMETABLE}
# What `--dataset all` means. It is not "every spec": adding a dataset to `_SPECS` must not change what the
# existing timer refreshes, so a dataset joins `all` only by being named here, on purpose.
_DEFAULT_DATASETS = ("meals", "schedule")
_SUBCOMMANDS = ("refresh", "reconcile", "meals")
_logger = logging.getLogger("dask.neis_refresh")

# The command line being parsed, for `_SecretSafeParser`. argparse's own errors quote the
# arguments back ("unrecognized arguments: --api-key <value>"), and a key typed there by mistake
# would be printed, and from a unit, journaled.
_argv: list[str] = []


class _SecretSafeParser(argparse.ArgumentParser):
    """An `ArgumentParser` whose error text never repeats what the operator typed.

    Every command-line token that is not one of this parser's own option strings or a
    sub-command name is replaced by `<redacted>` in the message, and so is the value part of
    `--option=value`. The message keeps its meaning ("unrecognized arguments: <redacted>
    <redacted>", "the following arguments are required: --cache-dir"); exit code is argparse's 2.
    """

    def error(self, message: str):  # noqa: ANN201 - argparse's signature (NoReturn)
        self.print_usage(sys.stderr)
        self.exit(2, f"{self.prog}: error: {self._redact(message)}\n")

    def _redact(self, message: str) -> str:
        known = {*self._option_string_actions, *_SUBCOMMANDS, "-h", "--help"}
        typed: set[str] = set()
        for token in _argv:
            if token in known:
                continue
            typed.add(token)
            if token.startswith("-") and "=" in token:
                typed.add(token.split("=", 1)[1])
        for token in sorted(filter(None, typed), key=len, reverse=True):
            message = re.sub(rf"(?<!\w){re.escape(token)}(?!\w)", "<redacted>", message)
        return message


def _acquire_lock(cache_dir: Path) -> int | None:
    """An exclusive, non-blocking `flock` on `<cache_dir>/.refresh.lock`; `None` if it is held.

    The returned descriptor owns the lock; closing it (or the process ending) releases it.
    `OSError` other than "already locked" (no directory, no permission) is the caller's.
    """
    cache_dir.mkdir(parents=True, exist_ok=True)
    fd = os.open(cache_dir / LOCK_NAME, os.O_RDWR | os.O_CREAT | os.O_CLOEXEC, 0o600)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        os.close(fd)
        return None
    except BaseException:
        os.close(fd)
        raise
    return fd


def _refresh_dataset(
    client: NeisClient,
    name: str,
    args: argparse.Namespace,
    window: tuple[dt.date, dt.date],
    now: dt.datetime,
) -> RefreshOutcome:
    """One dataset. `refresh` already turns fetch, parse and write failures into `FAILED`;
    this is the net for an `OSError` from anywhere else, so one dataset cannot stop the next.
    The message is the error type and errno only — never `str(exc)`.
    """
    try:
        return refresh(
            client,
            JsonSnapshotStore(args.cache_dir, _SPECS[name]),
            _SPECS[name],
            window=window,
            now=now,
            allow_empty=args.allow_empty,
        )
    except OSError as exc:
        _logger.warning("refresh failed; previous snapshot kept", extra={"dataset": name})
        return RefreshOutcome(
            status=RefreshStatus.FAILED,
            dataset=name,
            error_code="STORAGE_ERROR",
            error_message=os_error_summary(exc),
        )


def _cmd_refresh(args: argparse.Namespace) -> int:
    try:
        client = NeisClient(NeisConfig.from_env())
    except NeisConfigError as exc:
        print(f"config error: {exc}", file=sys.stderr)
        return EXIT_CONFIG
    try:
        lock_fd = _acquire_lock(args.cache_dir)
    except OSError as exc:
        print(f"cannot take the refresh lock: {os_error_summary(exc)}", file=sys.stderr)
        return EXIT_REFRESH_FAILED
    if lock_fd is None:
        _logger.warning(
            "refresh skipped: another refresh holds %s; nothing was fetched or changed",
            args.cache_dir / LOCK_NAME,
        )
        return EXIT_LOCKED
    try:
        return _refresh_locked(client, args)
    finally:
        os.close(lock_fd)


def _now() -> dt.datetime:
    """The refresh's clock, in one place so that a test can set it."""
    return dt.datetime.now(KST)


def _refresh_locked(client: NeisClient, args: argparse.Namespace) -> int:
    if args.verify_school:
        try:
            client.verify_school()
        except NeisError as exc:
            print(f"school verification failed: {exc.code}", file=sys.stderr)
            return EXIT_REFRESH_FAILED
    now = _now()
    names = list(_DEFAULT_DATASETS) if args.dataset == "all" else [args.dataset]
    failed = False
    for name in names:
        # Each dataset has its own window: the academic year for meals and schedule, a rolling one
        # for the timetable.
        window = _SPECS[name].window_for(now.date())
        outcome = _refresh_dataset(client, name, args, window, now)
        report = {
            "dataset": outcome.dataset,
            "status": outcome.status.value,
            "records": outcome.record_count,
            "added": outcome.added,
            "removed": outcome.removed,
            "modified": outcome.modified,
            "examples": list(outcome.changed_examples),
            "error_code": outcome.error_code,
            "error": outcome.error_message,
        }
        if outcome.observations:  # a dataset that observes nothing prints exactly what it always did
            report["observations"] = dict(outcome.observations)
        print(json.dumps(report, ensure_ascii=False), flush=True)
        failed |= outcome.status is RefreshStatus.FAILED
    return EXIT_REFRESH_FAILED if failed else EXIT_OK


def _cmd_reconcile(args: argparse.Namespace) -> int:
    store = JsonSnapshotStore(args.cache_dir, SCHEDULE)
    try:
        snapshot = store.load()
    except SnapshotCorruptError as exc:
        print(f"schedule snapshot is not usable: {exc}", file=sys.stderr)
        return 2
    if snapshot is None:
        print("no schedule snapshot; run `refresh --dataset schedule` first", file=sys.stderr)
        return 2
    report = reconcile(snapshot.records)
    if args.format == "json":
        print(json.dumps(report.to_dict(), ensure_ascii=False, indent=1))
    else:
        print(report.to_markdown())
    return 0


def _cmd_meals(args: argparse.Namespace) -> int:
    lookup = MealLookup(JsonSnapshotStore(args.cache_dir, MEALS))
    if args.week:
        week = lookup.this_week()
        days = week.days
    elif args.tomorrow:
        days = (lookup.tomorrow(),)
    elif args.date:
        try:
            days = (lookup.for_date(dt.date.fromisoformat(args.date)),)
        except ValueError:
            print("--date must be YYYY-MM-DD", file=sys.stderr)
            return 2
    else:
        days = (lookup.today(),)
    for day in days:
        print(f"{day.date} {day.status.value} (cache: {day.cache.freshness.value})")
        for meal in day.meals:
            print(f"  [{meal.meal_type.value}] " + ", ".join(d.name for d in meal.dishes))
    return 0


def main(argv: list[str] | None = None) -> int:
    _argv[:] = sys.argv[1:] if argv is None else argv
    parser = _SecretSafeParser(description=__doc__.split("\n\n")[0])
    sub = parser.add_subparsers(dest="command", required=True)

    p_refresh = sub.add_parser("refresh")
    p_refresh.add_argument("--cache-dir", type=Path, required=True)
    p_refresh.add_argument(
        "--dataset",
        choices=[*_SPECS, "all"],
        default="all",
        help="a dataset by name; 'all' is meals and schedule only (the timetable must be named)",
    )
    p_refresh.add_argument("--verify-school", action="store_true")
    p_refresh.add_argument(
        "--allow-empty",
        action="store_true",
        help="let an empty NEIS answer replace a non-empty snapshot (default: refuse)",
    )
    p_refresh.set_defaults(handler=_cmd_refresh)

    p_reconcile = sub.add_parser("reconcile")
    p_reconcile.add_argument("--cache-dir", type=Path, required=True)
    p_reconcile.add_argument("--format", choices=["markdown", "json"], default="markdown")
    p_reconcile.set_defaults(handler=_cmd_reconcile)

    p_meals = sub.add_parser("meals")
    p_meals.add_argument("--cache-dir", type=Path, required=True)
    group = p_meals.add_mutually_exclusive_group()
    group.add_argument("--date")
    group.add_argument("--today", action="store_true")
    group.add_argument("--tomorrow", action="store_true")
    group.add_argument("--week", action="store_true")
    p_meals.set_defaults(handler=_cmd_meals)

    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(name)s %(message)s")
    args = parser.parse_args(argv)
    return args.handler(args)


if __name__ == "__main__":
    raise SystemExit(main())
