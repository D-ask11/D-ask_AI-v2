#!/usr/bin/env python3
"""Check the localhost liveness endpoint without third-party dependencies."""

from __future__ import annotations

import argparse
import json
import sys
from urllib.error import URLError
from urllib.request import urlopen


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--url", default="http://127.0.0.1:8000/health")
    parser.add_argument("--timeout", type=float, default=10.0)
    args = parser.parse_args()
    try:
        with urlopen(args.url, timeout=args.timeout) as response:  # noqa: S310 - operator URL
            payload = json.load(response)
            if response.status != 200 or payload.get("status") != "ok":
                raise ValueError("unexpected health response")
    except (OSError, URLError, ValueError, json.JSONDecodeError) as exc:
        print(f"[FAIL] health smoke: {type(exc).__name__}")
        return 1
    print("[PASS] health smoke: HTTP 200, status=ok")
    return 0


if __name__ == "__main__":
    sys.exit(main())
