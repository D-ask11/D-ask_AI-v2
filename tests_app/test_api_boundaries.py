"""Boundaries the M2-5 API layer must not cross — §3, §7, §20, §26, Invariants.

`test_module_boundaries.py` already scans every module for outer-layer and
concrete-technology imports. What is added here is specific to this slice:
the AI inner layer must stay free of transport concerns, and the API view must
stay a separate type from the domain.
"""

from __future__ import annotations

import ast
import inspect
from pathlib import Path

import pydantic
import pytest

from dask.ai import execution, input as ai_input, pipeline, retrieval
from dask.ai.retrieval import contextualization
from dask.api.v1 import mappers, router, schemas

SRC = Path(__file__).resolve().parents[1] / "src" / "dask"

AI_MODULES = sorted((SRC / "ai").rglob("*.py"))
APPLICATION_MODULES = sorted((SRC / "application").rglob("*.py"))
CONVERSATION_MODULES = sorted((SRC / "conversation").rglob("*.py"))

TRANSPORT = {"fastapi", "starlette", "pydantic", "httpx", "requests", "uvicorn", "grpc"}


def _imports(path: Path) -> set[str]:
    tree = ast.parse(path.read_text(encoding="utf-8"), str(path))
    names: set[str] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            names.update(alias.name for alias in node.names)
        elif isinstance(node, ast.ImportFrom) and node.level == 0 and node.module:
            names.add(node.module)
    return names


@pytest.mark.parametrize(
    "path", AI_MODULES, ids=[str(p.relative_to(SRC)) for p in AI_MODULES]
)
def test_the_ai_layer_has_no_transport_dependency(path: Path) -> None:
    # §3 / Invariant 3: there is no Backend↔AI network boundary in Phase 1, and
    # §42.1 confines the framework to the API layer. An HTTP client here would
    # be the first half of a fake network boundary.
    offenders = {name for name in _imports(path) if name.split(".")[0] in TRANSPORT}
    assert not offenders, f"{path.name} imports transport technology {sorted(offenders)}"


@pytest.mark.parametrize(
    "path",
    APPLICATION_MODULES + CONVERSATION_MODULES,
    ids=[str(p.relative_to(SRC)) for p in APPLICATION_MODULES + CONVERSATION_MODULES],
)
def test_application_and_conversation_have_no_transport_dependency(path: Path) -> None:
    offenders = {name for name in _imports(path) if name.split(".")[0] in TRANSPORT}
    assert not offenders, f"{path.name} imports transport technology {sorted(offenders)}"


def test_the_ai_layer_never_imports_conversation() -> None:
    # §7 / Invariant 4: a Conversation domain object never reaches AI. The DTO
    # in dask.ai.input is what crosses instead.
    for path in AI_MODULES:
        offenders = {
            name for name in _imports(path) if name.startswith("dask.conversation")
        }
        assert not offenders, f"{path.name} imports {sorted(offenders)}"


def test_the_conversation_layer_never_imports_ai() -> None:
    # §6: Conversation must not know retrieval, prompt, citation or evidence
    # sufficiency.
    for path in CONVERSATION_MODULES:
        offenders = {name for name in _imports(path) if name.startswith("dask.ai")}
        assert not offenders, f"{path.name} imports {sorted(offenders)}"


def test_the_ai_input_dto_carries_no_conversation_identity() -> None:
    # §7 lists what must not cross: conversation_id, owner_id, DB keys, ORM
    # models, created_at, pagination.
    fields = set(ai_input.AIInput.__dataclass_fields__)
    assert fields == {"original_query", "conversation_context"}


def test_the_api_view_is_not_the_domain_type() -> None:
    # §26 / §27: the API view is denormalized and separate. A DTO that
    # subclassed or wrapped a domain dataclass would erase the mapper boundary.
    for name, model in vars(schemas).items():
        if not inspect.isclass(model) or not issubclass(model, pydantic.BaseModel):
            continue
        for base in model.__mro__[1:]:
            assert not base.__module__.startswith(
                ("dask.ai", "dask.conversation", "dask.knowledge")
            ), f"{name} inherits from the domain type {base}"


def test_the_domain_never_imports_the_api_view() -> None:
    for module in (execution, ai_input, pipeline, retrieval, contextualization):
        source = Path(inspect.getfile(module))
        offenders = {name for name in _imports(source) if name.startswith("dask.api")}
        assert not offenders, f"{module.__name__} imports {sorted(offenders)}"


def test_the_router_holds_no_domain_logic() -> None:
    # Each handler reads transport input, calls one use-case operation and maps.
    # An ownership comparison or a persistence call here would be §6/§33 logic
    # that a second transport would have to re-implement.
    source = Path(inspect.getfile(router)).read_text(encoding="utf-8")
    for forbidden in (
        "owned_by",
        "begin_turn",
        "complete_turn",
        "fail_turn",
        "EvidenceStatus",
        "ResponseType.",
        "answer_question",
    ):
        assert forbidden not in source, forbidden


def test_the_mapper_is_the_only_place_the_domain_is_read_in_v1() -> None:
    # §26 puts the denormalization in exactly one place.
    v1 = SRC / "api" / "v1"
    for path in sorted(v1.rglob("*.py")):
        if path.name == "mappers.py":
            continue
        offenders = {
            name
            for name in _imports(path)
            if name.startswith(("dask.ai.", "dask.knowledge."))
        }
        assert not offenders, f"{path.name} reads the domain directly: {sorted(offenders)}"


def test_the_pipeline_entry_point_takes_the_dto_not_a_query_context() -> None:
    # §5 names ai.answer_question(...); Invariant 8 keeps contextualization an
    # internal AI stage, so Application must not be able to hand over a
    # QueryContext it built itself.
    signature = inspect.signature(pipeline.AIPipeline.answer_question)
    assert list(signature.parameters) == ["self", "ai_input", "top_k"]
    assert signature.parameters["ai_input"].annotation == "AIInput"


def test_the_application_layer_does_not_drive_ai_internals() -> None:
    # §5: no application.retrieval() / check_evidence() / generate().
    source = (SRC / "application" / "chat.py").read_text(encoding="utf-8")
    for forbidden in (".retrieve(", ".decide(", ".generate(", "build_grounded_prompt"):
        assert forbidden not in source, forbidden
