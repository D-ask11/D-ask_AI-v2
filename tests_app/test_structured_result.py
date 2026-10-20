"""STRUCTURED_ANSWER — the stored value and its invariants (R1, read-compatible only).

Conversation records an answer read from structured data as an `AssistantResult` of
type `STRUCTURED_ANSWER` carrying a `StructuredResult`. These tests pin the value's own
rules; storage, API and migration behaviour have their own modules. Nothing here is a
producer: R1 cannot create a structured answer from a question.
"""

from __future__ import annotations

import copy
import pickle
from datetime import UTC, datetime, timedelta, timezone

import pytest

from dask.conversation.models import AssistantResult, ResultSource, ResultType
from dask.conversation.structured import (
    MAX_DEPTH,
    PAYLOAD_MAX_BYTES,
    FrozenMapping,
    StructuredResult,
    StructuredSource,
    freeze,
    thaw,
)

AS_OF = datetime(2026, 10, 19, 6, 0, tzinfo=UTC)
SOURCE = ResultSource("가정통신문", "notice.pdf", "PDF", None, 1, "근거")


def structured(**over) -> StructuredResult:
    fields = dict(
        schema_version=1,
        kind="MEAL",
        status="OK",
        source=StructuredSource("NEIS_OPENAPI", "NEIS 급식식단정보", "대덕소프트웨어마이스터고등학교"),
        as_of=AS_OF,
        freshness="FRESH",
        query={"date": "2026-10-19", "meal_type": None},
        data={"meals": [{"meal_type": "조식", "dishes": [{"name": "미니사과", "allergens": []}]}]},
    )
    fields.update(over)
    return StructuredResult(**fields)


# --------------------------------------------------- the AssistantResult rules


def test_a_structured_answer_keeps_no_sources_and_needs_its_structured_result() -> None:
    result = AssistantResult(ResultType.STRUCTURED_ANSWER, (), structured())
    assert result.sources == () and result.structured == structured()
    with pytest.raises(ValueError, match="must keep its structured result"):
        AssistantResult(ResultType.STRUCTURED_ANSWER)
    with pytest.raises(ValueError, match="keeps no sources"):
        AssistantResult(ResultType.STRUCTURED_ANSWER, (SOURCE,), structured())


@pytest.mark.parametrize("kind", [ResultType.GROUNDED_ANSWER, ResultType.INSUFFICIENT_EVIDENCE])
def test_the_two_original_types_refuse_a_structured_result(kind: ResultType) -> None:
    sources = (SOURCE,) if kind is ResultType.GROUNDED_ANSWER else ()
    with pytest.raises(ValueError, match="keeps no structured result"):
        AssistantResult(kind, sources, structured())


def test_the_original_rules_are_unchanged() -> None:
    assert AssistantResult(ResultType.GROUNDED_ANSWER, (SOURCE,)).structured is None
    assert AssistantResult(ResultType.INSUFFICIENT_EVIDENCE).structured is None
    with pytest.raises(ValueError, match="at least one source"):
        AssistantResult(ResultType.GROUNDED_ANSWER)
    with pytest.raises(ValueError, match="keeps no sources"):
        AssistantResult(ResultType.INSUFFICIENT_EVIDENCE, (SOURCE,))


def test_a_plain_string_is_still_not_a_result_type() -> None:
    with pytest.raises(TypeError, match="ResultType"):
        AssistantResult("STRUCTURED_ANSWER", (), structured())  # type: ignore[arg-type]


def test_structured_must_be_a_structured_result() -> None:
    with pytest.raises(TypeError, match="StructuredResult"):
        AssistantResult(ResultType.STRUCTURED_ANSWER, (), {"kind": "MEAL"})  # type: ignore[arg-type]


# --------------------------------------------------------- the value's fields


@pytest.mark.parametrize("field", ["kind", "status", "freshness"])
@pytest.mark.parametrize("bad", ["", "   ", "x" * 201])
def test_label_fields_must_be_bounded_non_blank_text(field: str, bad: str) -> None:
    with pytest.raises(ValueError):
        structured(**{field: bad})


@pytest.mark.parametrize("field", ["kind", "status", "freshness"])
def test_label_fields_must_be_strings(field: str) -> None:
    with pytest.raises(TypeError):
        structured(**{field: 1})


@pytest.mark.parametrize("version", [0, -1, True, "1", 1.0])
def test_the_schema_version_is_an_int_of_at_least_one(version) -> None:
    with pytest.raises(ValueError):
        structured(schema_version=version)


def test_as_of_is_a_timezone_aware_instant() -> None:
    with pytest.raises(TypeError):
        structured(as_of="2026-10-19T06:00:00Z")
    with pytest.raises(ValueError, match="timezone-aware"):
        structured(as_of=datetime(2026, 10, 19, 6, 0))
    kst = timezone(timedelta(hours=9))
    assert structured(as_of=AS_OF.astimezone(kst)) == structured()  # the same instant


def test_the_source_is_checked() -> None:
    for bad in ({"kind": "", "name": "n"}, {"kind": "k", "name": " "}, {"kind": "k", "name": "n", "organization": " "}):
        with pytest.raises(ValueError):
            StructuredSource(**bad)
    with pytest.raises(TypeError, match="StructuredSource"):
        structured(source={"kind": "k", "name": "n"})
    with pytest.raises(TypeError, match="mapping"):
        StructuredSource("k", "n", cross_check=["x"])  # type: ignore[arg-type]
    assert StructuredSource("k", "n").organization is None and StructuredSource("k", "n").cross_check is None


# ------------------------------------------------- JSON payload: query and data


@pytest.mark.parametrize(
    "bad",
    [
        {"x": {1, 2}},                       # a set is not JSON
        {"x": b"bytes"},
        {"x": datetime(2026, 1, 1, tzinfo=UTC)},
        {"x": float("nan")},
        {"x": float("inf")},
        {"x": 1e15},                          # not faithfully round-tripped by jsonb
        {1: "non-string key"},
        {"x": "nul\x00byte"},
        {"x": "lone\ud800surrogate"},
        {"nul\x00key": 1},
    ],
)
def test_a_payload_that_is_not_plain_storable_json_is_refused(bad) -> None:
    with pytest.raises((TypeError, ValueError)):
        structured(data=bad)
    with pytest.raises((TypeError, ValueError)):
        structured(query=bad)


def test_the_query_and_data_must_be_objects() -> None:
    for bad in ([], "x", 1, None):
        with pytest.raises(TypeError, match="JSON object"):
            structured(data=bad)  # type: ignore[arg-type]
        with pytest.raises(TypeError, match="JSON object"):
            structured(query=bad)  # type: ignore[arg-type]


def test_nesting_deeper_than_the_bound_is_refused_and_the_bound_itself_is_allowed() -> None:
    def nested(depth: int):
        value: object = 1
        for _ in range(depth):
            value = {"k": value}
        return value

    structured(data=nested(MAX_DEPTH))
    with pytest.raises(ValueError, match="nested deeper"):
        structured(data=nested(MAX_DEPTH + 2))


def test_an_oversized_payload_is_refused_never_truncated() -> None:
    structured(data={"text": "가" * 1000})
    with pytest.raises(ValueError, match="over"):
        structured(data={"text": "가" * PAYLOAD_MAX_BYTES})


def test_the_size_bound_counts_utf8_bytes_of_query_and_data_together() -> None:
    half = "가" * (PAYLOAD_MAX_BYTES // 3 // 2)  # 3 bytes per Hangul syllable
    structured(query={"q": half}, data={"d": half[: len(half) // 2]})
    with pytest.raises(ValueError, match="over"):
        structured(query={"q": half}, data={"d": half, "e": half})


def test_integers_floats_booleans_null_and_unicode_are_preserved_exactly() -> None:
    data = {"i": 7, "f": 1167.9, "z": 0.0, "t": True, "n": None, "s": "대덕 😀", "big": 2**53}
    assert thaw(structured(data=data).data) == data
    assert type(structured(data={"t": True}).data["t"]) is bool


# ------------------------------------------------------------- immutability


def test_the_value_does_not_share_a_mutable_object_with_its_caller() -> None:
    data = {"meals": [{"name": "a"}], "n": {"x": 1}}
    result = structured(data=data)
    data["meals"].append({"name": "b"})
    data["n"]["x"] = 2
    assert thaw(result.data) == {"meals": [{"name": "a"}], "n": {"x": 1}}


def test_the_stored_payload_cannot_be_mutated() -> None:
    result = structured()
    with pytest.raises(TypeError):
        result.data["new"] = 1  # type: ignore[index]
    with pytest.raises(AttributeError):
        result.data._items = {}  # type: ignore[attr-defined]
    with pytest.raises(AttributeError):
        result.kind = "OTHER"  # type: ignore[misc]
    assert isinstance(result.data["meals"], tuple)
    assert isinstance(result.data, FrozenMapping)


def test_keys_are_kept_sorted_so_the_value_reads_the_same_everywhere() -> None:
    result = structured(data={"b": 1, "a": {"z": 1, "c": 2}})
    assert list(result.data) == ["a", "b"] and list(result.data["a"]) == ["c", "z"]


def test_equal_values_compare_and_hash_equal_regardless_of_key_order_and_numeric_type() -> None:
    a = structured(data={"x": 1, "y": [1, 2]})
    b = structured(data={"y": [1, 2], "x": 1.0})
    assert a == b and hash(a) == hash(b)
    assert a != structured(data={"x": 2, "y": [1, 2]})
    assert {AssistantResult(ResultType.STRUCTURED_ANSWER, (), a)} == {
        AssistantResult(ResultType.STRUCTURED_ANSWER, (), b)
    }


def test_the_value_survives_copy_and_pickle() -> None:
    result = AssistantResult(ResultType.STRUCTURED_ANSWER, (), structured())
    assert copy.deepcopy(result) == result
    assert pickle.loads(pickle.dumps(result)) == result


def test_freeze_and_thaw_round_trip_plain_json() -> None:
    value = {"a": [1, {"b": None}], "c": "d"}
    assert thaw(freeze(value)) == value
    assert thaw(freeze([1, [2, 3]])) == [1, [2, 3]]


def test_conversation_depends_on_no_lookup_module() -> None:
    """Conversation stays ignorant of every lookup (§6): it imports nothing from one."""
    import ast
    from pathlib import Path

    import dask.conversation as package

    for path in Path(package.__file__).parent.glob("*.py"):
        for node in ast.walk(ast.parse(path.read_text(encoding="utf-8"))):
            names = (
                [a.name for a in node.names]
                if isinstance(node, ast.Import)
                else [node.module or ""] if isinstance(node, ast.ImportFrom) else []
            )
            assert not any(n.startswith("dask.structured_lookup") for n in names), path.name
