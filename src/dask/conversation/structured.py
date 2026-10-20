"""StructuredResult — what a structured-lookup answer keeps as its provenance (§6, §26).

An assistant message returned by a *structured lookup* (data read from a
structured source, not retrieved from documents) is kept as an `AssistantResult`
of type `STRUCTURED_ANSWER` carrying one of these. It is the structured
counterpart of `ResultSource`: a transport-independent historical fact — what
the user was given and where it came from — stored without being interpreted.

Conversation stays ignorant of every lookup (§6 "몰라야 하는 것"): `kind`,
`status`, `freshness` and the keys of `query` / `data` are opaque strings and
JSON values here. Which values exist, and what they mean, belongs to whoever
produces the result (Application) and to the external contract
(`api-specification.md` §5.4). Nothing in this module names NEIS, a meal or a
schedule, and a second structured source needs no change to it.

Deep immutability. `query`, `data` and `source.cross_check` are JSON trees. They
are copied on construction into `FrozenMapping` / tuples, so a caller that keeps
a reference to what it passed in cannot change a stored result, and the value is
hashable like its siblings. Keys are kept in sorted order, so a result prints,
compares and serializes the same whichever store it passed through (PostgreSQL's
`jsonb` does not keep key order).

Refused, never repaired. A value that is not plain JSON (a set, a datetime, a
non-finite float, a non-string key), nests deeper than `MAX_DEPTH`, holds a NUL or a
lone surrogate (not storable, `dask.conversation.text`), or makes `query` + `data`
larger than `PAYLOAD_MAX_BYTES` raises. Nothing is truncated: a cut payload would
be shown, and kept in history, as the answer the user was given.
"""

from __future__ import annotations

import json
import math
from collections.abc import Iterator, Mapping
from dataclasses import dataclass
from datetime import datetime
from typing import Any

from dask.conversation.text import has_unstorable_character

__all__ = [
    "MAX_DEPTH",
    "PAYLOAD_MAX_BYTES",
    "FrozenMapping",
    "StructuredResult",
    "StructuredSource",
    "freeze",
    "thaw",
]

# v1 provisional bounds, like `EXCERPT_MAX`: a safety limit on what one stored
# answer may carry, not a display length. 128 KiB holds a month of meals or a
# year of schedule with room to spare.
PAYLOAD_MAX_BYTES = 131072
MAX_DEPTH = 8
_FIELD_MAX = 200  # code points of kind / status / freshness / source names
# PostgreSQL stores `jsonb` numbers as `numeric`, which reads back an integral value
# of 1e15 or more as an int. Below this bound a float comes back as the same float.
_FLOAT_LIMIT = 1e15


class FrozenMapping(Mapping[str, Any]):
    """An immutable, hashable mapping of str to frozen JSON values, keys sorted."""

    __slots__ = ("_items",)

    def __init__(self, items: Mapping[str, Any]) -> None:
        # Values were frozen by `freeze`; the dict is private and never handed out.
        object.__setattr__(self, "_items", dict(sorted(items.items())))

    def __getitem__(self, key: str) -> Any:
        return self._items[key]

    def __iter__(self) -> Iterator[str]:
        return iter(self._items)

    def __len__(self) -> int:
        return len(self._items)

    def __hash__(self) -> int:
        # `1 == 1.0` and `hash(1) == hash(1.0)`: equal mappings hash equal.
        return hash(frozenset(self._items.items()))

    def __setattr__(self, name: str, value: object) -> None:
        raise AttributeError("FrozenMapping is immutable")

    def __reduce__(self) -> tuple[type[FrozenMapping], tuple[dict[str, Any]]]:
        # copy / pickle rebuild through the constructor: the blocked `__setattr__`
        # would otherwise refuse the default slot-by-slot restore.
        return (FrozenMapping, (dict(self._items),))

    def __repr__(self) -> str:
        return f"FrozenMapping({self._items!r})"


def _check_text(value: str, where: str) -> str:
    if has_unstorable_character(value):
        raise ValueError(f"{where} must not contain NUL or a lone surrogate")
    return value


def freeze(value: Any, *, _depth: int = 0, _where: str = "value") -> Any:
    """A deep, immutable copy of plain JSON `value`; raises on anything else."""
    if _depth > MAX_DEPTH:
        raise ValueError(f"{_where} is nested deeper than {MAX_DEPTH}")
    if value is None or isinstance(value, bool):
        return value
    if isinstance(value, int):
        return value
    if isinstance(value, float):
        if not math.isfinite(value) or abs(value) >= _FLOAT_LIMIT:
            raise ValueError(f"{_where} holds a float that JSON cannot carry faithfully")
        return value
    if isinstance(value, str):
        return _check_text(value, _where)
    if isinstance(value, Mapping):
        frozen: dict[str, Any] = {}
        for key, item in value.items():
            if not isinstance(key, str):
                raise TypeError(f"{_where} has a non-string key")
            frozen[_check_text(key, _where)] = freeze(item, _depth=_depth + 1, _where=_where)
        return FrozenMapping(frozen)
    if isinstance(value, (list, tuple)):
        return tuple(freeze(item, _depth=_depth + 1, _where=_where) for item in value)
    raise TypeError(f"{_where} holds a {type(value).__name__}, which is not plain JSON")


def thaw(value: Any) -> Any:
    """The mutable JSON form (dict / list) of a frozen value — for serialization."""
    if isinstance(value, Mapping):
        return {k: thaw(v) for k, v in value.items()}
    if isinstance(value, tuple):
        return [thaw(v) for v in value]
    return value


def _require_text(owner: object, *names: str) -> None:
    for name in names:
        value = getattr(owner, name)
        if not isinstance(value, str):
            raise TypeError(f"{name} must be a str")
        if not value.strip():
            raise ValueError(f"{name} must be non-empty")
        if len(value) > _FIELD_MAX:
            raise ValueError(f"{name} is longer than {_FIELD_MAX} code points")
        _check_text(value, name)


@dataclass(frozen=True, slots=True)
class StructuredSource:
    """Where the structured data came from.

    `kind` names the family of source (opaque here); `name` is the human-readable
    source; `organization` the body it describes, when that is meaningful.
    `cross_check` is an optional record of a second source the data was checked
    against — a JSON object, kept as given.
    """

    kind: str
    name: str
    organization: str | None = None
    cross_check: Mapping[str, Any] | None = None

    def __post_init__(self) -> None:
        _require_text(self, "kind", "name")
        if self.organization is not None:
            _require_text(self, "organization")
        if self.cross_check is not None:
            if not isinstance(self.cross_check, Mapping):
                raise TypeError("cross_check must be a mapping or None")
            object.__setattr__(
                self, "cross_check", freeze(self.cross_check, _where="source.cross_check")
            )


@dataclass(frozen=True, slots=True)
class StructuredResult:
    """One structured answer's provenance and payload, as the user was given it.

    `as_of` is when the underlying data was last successfully collected — an
    instant, timezone-aware, not the time of the answer. `query` records the
    parameters the question resolved to; `data` is the payload. Both are JSON
    objects whose shape belongs to the producer and the external contract.
    """

    schema_version: int
    kind: str
    status: str
    source: StructuredSource
    as_of: datetime
    freshness: str
    query: Mapping[str, Any]
    data: Mapping[str, Any]

    def __post_init__(self) -> None:
        # `bool` is an `int`; a schema version of `True` is a bug, not version 1.
        if (
            not isinstance(self.schema_version, int)
            or isinstance(self.schema_version, bool)
            or self.schema_version < 1
        ):
            raise ValueError("schema_version must be an int >= 1")
        _require_text(self, "kind", "status", "freshness")
        if not isinstance(self.source, StructuredSource):
            raise TypeError("source must be a StructuredSource")
        if not isinstance(self.as_of, datetime):
            raise TypeError("as_of must be a datetime")
        if self.as_of.utcoffset() is None:
            raise ValueError("as_of must be timezone-aware")
        for name in ("query", "data"):
            value = getattr(self, name)
            if not isinstance(value, Mapping):
                raise TypeError(f"{name} must be a JSON object")
            object.__setattr__(self, name, freeze(value, _where=name))
        size = len(
            json.dumps(
                [thaw(self.query), thaw(self.data)], ensure_ascii=False, separators=(",", ":")
            ).encode("utf-8")
        )
        if size > PAYLOAD_MAX_BYTES:
            # Never cut: a truncated payload would be kept as the answer given.
            raise ValueError(f"query and data are {size} bytes, over {PAYLOAD_MAX_BYTES}")
