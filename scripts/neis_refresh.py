#!/usr/bin/env python3
"""Refresh and inspect the local NEIS snapshot cache (meals, academic schedule).

    NEIS_API_KEY=… python scripts/neis_refresh.py refresh   --cache-dir DIR [--dataset meals|schedule|all]
    python scripts/neis_refresh.py reconcile --cache-dir DIR [--format markdown|json]
    python scripts/neis_refresh.py meals     --cache-dir DIR [--date YYYY-MM-DD | --today | --tomorrow | --week]

`refresh` is what a systemd timer would run. The key comes from the environment
only (`NEIS_API_KEY`); it is never accepted as an argument, printed, or logged. A
failed refresh keeps the previous snapshot and exits 1, so the unit shows as failed
while readers keep the last good data.

`reconcile` classifies the cached NEIS schedule against the official calendar PDF
reference (`dask.structured_lookup.schedule_reconciliation`). It reports; it never
corrects either side.

Exit codes: 0 ok, 1 a refresh failed, 2 configuration or input error.
"""

from __future__ import annotations

import argparse
import datetime as dt
import json
import logging
import sys
from pathlib import Path

from dask.structured_lookup import (
    MEALS,
    SCHEDULE,
    JsonSnapshotStore,
    MealLookup,
    NeisClient,
    NeisConfig,
    NeisConfigError,
    NeisError,
    RefreshStatus,
    SnapshotCorruptError,
    academic_year_window,
    reconcile,
    refresh,
)
from dask.structured_lookup.meal_lookup import KST

_SPECS = {"meals": MEALS, "schedule": SCHEDULE}


def _cmd_refresh(args: argparse.Namespace) -> int:
    try:
        client = NeisClient(NeisConfig.from_env())
    except NeisConfigError as exc:
        print(f"config error: {exc}", file=sys.stderr)
        return 2
    if args.verify_school:
        try:
            client.verify_school()
        except NeisError as exc:
            print(f"school verification failed: {exc.code}", file=sys.stderr)
            return 1
    now = dt.datetime.now(KST)
    window = academic_year_window(now.date())
    names = list(_SPECS) if args.dataset == "all" else [args.dataset]
    failed = False
    for name in names:
        outcome = refresh(
            client,
            JsonSnapshotStore(args.cache_dir, _SPECS[name]),
            _SPECS[name],
            window=window,
            now=now,
            allow_empty=args.allow_empty,
        )
        print(
            json.dumps(
                {
                    "dataset": outcome.dataset,
                    "status": outcome.status.value,
                    "records": outcome.record_count,
                    "added": outcome.added,
                    "removed": outcome.removed,
                    "modified": outcome.modified,
                    "examples": list(outcome.changed_examples),
                    "error_code": outcome.error_code,
                    "error": outcome.error_message,
                },
                ensure_ascii=False,
            )
        )
        failed |= outcome.status is RefreshStatus.FAILED
    return 1 if failed else 0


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
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    sub = parser.add_subparsers(dest="command", required=True)

    p_refresh = sub.add_parser("refresh")
    p_refresh.add_argument("--cache-dir", type=Path, required=True)
    p_refresh.add_argument("--dataset", choices=[*_SPECS, "all"], default="all")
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
