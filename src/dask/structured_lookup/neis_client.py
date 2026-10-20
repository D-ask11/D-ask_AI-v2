"""NEIS OpenAPI client — one paged, validated, key-safe fetch.

What this replaces (v1 `crawler/api.py`): no timeout, `except Exception: return []`
(an outage looked like "no data"), a hard-coded `data[title][1]['row']`, an
open-ended page loop and a `print(e)` that could echo the request URL with its
key. Here:

    empty answer (INFO-200)         → `FetchResult` with no rows      (a value)
    timeout / network / HTTP / JSON → `NeisTransportError`            (a failure)
    any other RESULT.CODE           → `NeisApiError`
    wrong shape, repeated page,
    count mismatch, wrong school    → `NeisSchemaError`

The request URL carries `KEY=`. It is built inside `_url`, handed to the
transport, and never stored, logged or put in an exception message; transport
errors are re-raised `from None` so a chained `HTTPError.url` cannot leak either.

A key is required. Without one NEIS ignores `pIndex` and returns the first five
rows regardless of the total, so a keyless "pagination" would be fiction; the
repeated-page check below rejects that case instead of trusting it.
"""

from __future__ import annotations

import json
import logging
import os
import time
import urllib.error
import urllib.parse
import urllib.request
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from typing import Any

from dask.structured_lookup.errors import (
    NeisApiError,
    NeisConfigError,
    NeisSchemaError,
    NeisTransportError,
)

__all__ = [
    "DEFAULT_ATPT_CODE",
    "DEFAULT_SCHOOL_CODE",
    "DEFAULT_SCHOOL_NAME",
    "FetchResult",
    "NeisClient",
    "NeisConfig",
    "Transport",
    "urllib_transport",
]

_logger = logging.getLogger("dask.structured_lookup.neis")

# Verified against `schoolInfo` on 2026-10-19: 대전광역시교육청 / 대덕소프트웨어마이스터고등학교.
DEFAULT_ATPT_CODE = "G10"
DEFAULT_SCHOOL_CODE = "7430310"
DEFAULT_SCHOOL_NAME = "대덕소프트웨어마이스터고등학교"

_BASE_URL = "https://open.neis.go.kr/hub"
_OK = "INFO-000"
_NO_DATA = "INFO-200"
_USER_AGENT = "d-ask-structured-lookup/1"

# (url, timeout_seconds) -> response body. Injectable so tests never touch the network.
Transport = Callable[[str, float], bytes]


def urllib_transport(url: str, timeout: float) -> bytes:
    request = urllib.request.Request(url, headers={"User-Agent": _USER_AGENT})
    try:
        with urllib.request.urlopen(request, timeout=timeout) as response:  # noqa: S310 - https only
            status = getattr(response, "status", 200)
            if status != 200:
                raise NeisTransportError(f"NEIS HTTP status {status}")
            return response.read()
    except NeisTransportError:
        raise
    except urllib.error.HTTPError as exc:
        raise NeisTransportError(f"NEIS HTTP status {exc.code}") from None
    except TimeoutError:
        raise NeisTransportError("NEIS request timed out") from None
    except urllib.error.URLError as exc:
        if isinstance(exc.reason, TimeoutError):
            raise NeisTransportError("NEIS request timed out") from None
        raise NeisTransportError(
            f"NEIS connection failed ({type(exc.reason).__name__})"
        ) from None
    except OSError as exc:
        raise NeisTransportError(f"NEIS connection failed ({type(exc).__name__})") from None


@dataclass(frozen=True, slots=True)
class NeisConfig:
    """Connection settings. The key is `repr=False` so a logged config cannot leak it."""

    api_key: str = field(repr=False)
    atpt_code: str = DEFAULT_ATPT_CODE
    school_code: str = DEFAULT_SCHOOL_CODE
    school_name: str = DEFAULT_SCHOOL_NAME
    timeout_seconds: float = 10.0
    page_size: int = 1000
    max_pages: int = 30
    page_delay_seconds: float = 0.2
    base_url: str = _BASE_URL

    def __post_init__(self) -> None:
        if not self.api_key.strip():
            raise NeisConfigError("NEIS_API_KEY is required")
        if not (0 < self.timeout_seconds <= 120):
            raise NeisConfigError("timeout_seconds must be in (0, 120]")
        if not (1 <= self.page_size <= 1000):
            raise NeisConfigError("page_size must be 1..1000 (NEIS ERROR-336)")
        if self.max_pages < 1:
            raise NeisConfigError("max_pages must be positive")
        if not self.base_url.startswith("https://"):
            raise NeisConfigError("NEIS base_url must be https")

    @classmethod
    def from_env(cls, environ: Mapping[str, str] | None = None) -> NeisConfig:
        env = os.environ if environ is None else environ
        key = env.get("NEIS_API_KEY", "").strip()
        if not key:
            raise NeisConfigError(
                "NEIS_API_KEY is not set (server environment only; never commit it)"
            )
        try:
            timeout = float(env.get("NEIS_TIMEOUT_SECONDS", "10"))
        except ValueError:
            raise NeisConfigError("NEIS_TIMEOUT_SECONDS must be a number") from None
        return cls(
            api_key=key,
            atpt_code=env.get("NEIS_ATPT_OFCDC_SC_CODE", DEFAULT_ATPT_CODE).strip(),
            school_code=env.get("NEIS_SD_SCHUL_CODE", DEFAULT_SCHOOL_CODE).strip(),
            timeout_seconds=timeout,
        )


@dataclass(frozen=True, slots=True)
class FetchResult:
    """Every row NEIS reported for one query, exact duplicates removed.

    `rows` is empty only when NEIS said "no data" (INFO-200) — the school or the
    window has nothing, which is not an error.
    """

    endpoint: str
    rows: tuple[Mapping[str, Any], ...]
    reported_total: int
    pages: int
    duplicates_removed: int = 0


class NeisClient:
    def __init__(
        self,
        config: NeisConfig,
        *,
        transport: Transport = urllib_transport,
        sleep: Callable[[float], None] = time.sleep,
    ) -> None:
        self._config = config
        self._transport = transport
        self._sleep = sleep

    @property
    def config(self) -> NeisConfig:
        return self._config

    def fetch(self, endpoint: str, params: Mapping[str, str]) -> FetchResult:
        """All pages of `endpoint` for this school and `params`."""
        collected: list[Mapping[str, Any]] = []
        previous_page: list[Mapping[str, Any]] | None = None
        total: int | None = None
        pages = 0
        for p_index in range(1, self._config.max_pages + 1):
            if p_index > 1:
                self._sleep(self._config.page_delay_seconds)
            body = self._get(endpoint, params, p_index)
            pages += 1
            head_total, rows = self._parse(endpoint, body)
            if rows is None:  # INFO-200
                if p_index > 1:
                    raise NeisSchemaError("NEIS reported no data on a later page")
                _logger.info("neis fetch empty", extra={"endpoint": endpoint, "pages": 1})
                return FetchResult(endpoint, (), 0, 1)
            if total is None:
                total = head_total
            elif head_total != total:
                raise NeisSchemaError("NEIS list_total_count changed between pages")
            if not rows:
                raise NeisSchemaError("NEIS returned an empty page before the reported total")
            if previous_page is not None and rows == previous_page:
                raise NeisSchemaError(
                    "NEIS returned the same page twice (pIndex not honoured; is the key valid?)"
                )
            previous_page = rows
            collected.extend(rows)
            if len(collected) >= total:
                break
        else:
            raise NeisSchemaError(f"NEIS pagination exceeded max_pages={self._config.max_pages}")

        if total is None or len(collected) != total:
            raise NeisSchemaError(
                f"NEIS row count {len(collected)} does not match list_total_count {total}"
            )
        unique = _drop_exact_duplicates(collected)
        _logger.info(
            "neis fetch ok",
            extra={
                "endpoint": endpoint,
                "pages": pages,
                "reported_total": total,
                "duplicates_removed": len(collected) - len(unique),
            },
        )
        return FetchResult(endpoint, tuple(unique), total, pages, len(collected) - len(unique))

    def fetch_school_info(self) -> Mapping[str, Any]:
        """The configured school's `schoolInfo` row (used to verify the codes)."""
        result = self.fetch("schoolInfo", {})
        if len(result.rows) != 1:
            raise NeisSchemaError(f"schoolInfo returned {len(result.rows)} rows, expected 1")
        return result.rows[0]

    def verify_school(self) -> None:
        """Fail unless the configured codes resolve to the configured school name."""
        row = self.fetch_school_info()
        name = str(row.get("SCHUL_NM", ""))
        if name != self._config.school_name:
            raise NeisSchemaError(
                f"school code resolves to {name!r}, expected {self._config.school_name!r}"
            )

    # -- internals ---------------------------------------------------------

    def _url(self, endpoint: str, params: Mapping[str, str], p_index: int) -> str:
        query = {
            "KEY": self._config.api_key,
            "Type": "json",
            "pIndex": str(p_index),
            "pSize": str(self._config.page_size),
            "ATPT_OFCDC_SC_CODE": self._config.atpt_code,
            "SD_SCHUL_CODE": self._config.school_code,
            **params,
        }
        return f"{self._config.base_url}/{endpoint}?{urllib.parse.urlencode(query)}"

    def _get(self, endpoint: str, params: Mapping[str, str], p_index: int) -> Any:
        raw = self._transport(self._url(endpoint, params, p_index), self._config.timeout_seconds)
        try:
            return json.loads(raw)
        except (ValueError, UnicodeDecodeError):
            raise NeisTransportError("NEIS answer is not valid JSON") from None

    @staticmethod
    def _parse(endpoint: str, body: Any) -> tuple[int, list[Mapping[str, Any]] | None]:
        """→ (list_total_count, rows) or (0, None) for INFO-200."""
        if not isinstance(body, dict):
            raise NeisSchemaError("NEIS answer is not a JSON object")
        result = body.get("RESULT")
        if result is not None:  # error / no-data answers have RESULT at the top level
            return _result_outcome(result)
        section = body.get(endpoint)
        if not isinstance(section, list) or len(section) < 2:
            raise NeisSchemaError(f"NEIS answer has no {endpoint!r} head/row sections")
        head, row_section = section[0], section[1]
        try:
            head_items = head["head"]
            total = int(head_items[0]["list_total_count"])
            head_result = head_items[1]["RESULT"]
            rows = row_section["row"]
        except (KeyError, IndexError, TypeError, ValueError):
            raise NeisSchemaError(f"NEIS {endpoint!r} sections are malformed") from None
        outcome = _result_outcome(head_result)
        if outcome[1] is None:
            return outcome
        if not isinstance(rows, list) or not all(isinstance(r, dict) for r in rows):
            raise NeisSchemaError("NEIS rows are not a list of objects")
        if total < 0:
            raise NeisSchemaError("NEIS list_total_count is negative")
        return total, rows


def _result_outcome(result: Any) -> tuple[int, list[Mapping[str, Any]] | None]:
    if not isinstance(result, dict) or "CODE" not in result:
        raise NeisSchemaError("NEIS RESULT block is malformed")
    code = str(result["CODE"])
    if code == _NO_DATA:
        return 0, None
    if code != _OK:
        # `MESSAGE` is NEIS-authored text, not our input; it never contains the key.
        raise NeisApiError(code, str(result.get("MESSAGE", "")))
    return 0, []


def _drop_exact_duplicates(rows: list[Mapping[str, Any]]) -> list[Mapping[str, Any]]:
    seen: set[str] = set()
    unique: list[Mapping[str, Any]] = []
    for row in rows:
        fingerprint = json.dumps(row, sort_keys=True, ensure_ascii=False)
        if fingerprint in seen:
            continue
        seen.add(fingerprint)
        unique.append(row)
    return unique
