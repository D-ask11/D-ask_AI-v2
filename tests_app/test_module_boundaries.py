"""Dependency direction check — System-Architecture §20, Invariants 13–15.

Static import scan over `src/dask`. Deliberately a small AST walk rather than a
new dependency-checking framework: the rule set is short and the repository
should not grow tooling it has not needed yet.
"""

from __future__ import annotations

import ast
from pathlib import Path

import pytest

SRC = Path(__file__).resolve().parents[1] / "src" / "dask"

# Outer layers: an inner module importing one of these inverts the dependency
# direction (§20).
OUTER = ("dask.api", "dask.infrastructure", "dask.composition_root")

# Concrete technology. §5/§12/§13/§19 keep these out of the inner modules; only
# an infrastructure adapter or the API layer may name them.
TECHNOLOGY = (
    "fastapi",
    "starlette",
    "pydantic",
    "sqlalchemy",
    "psycopg",
    "numpy",
    "torch",
    "transformers",
    "huggingface_hub",
    "openai",
    "anthropic",
    "httpx",
    "qdrant_client",
    "faiss",
)

# Retrieval technology banned everywhere in `src/dask` — not even behind an
# infrastructure adapter.
#
# M4-2 implemented BM25 in-house (`dask.infrastructure.search.bm25`, standard
# library only), so no BM25 library was adopted and `rank_bm25` / `bm25s` stay
# here. Search engines and morphological analyzers are out of M4-2 scope.
# The M4-6 reranker adapter uses `transformers` directly (already TECHNOLOGY,
# confined below), so sentence_transformers / FlagEmbedding stay banned. Should
# an adapter ever need one of them, narrow the rule for that library to "inner
# modules only" so that adapter may import it and nothing else may.
DEFERRED_RETRIEVAL_TECHNOLOGY = (
    "faiss",
    "qdrant_client",
    "weaviate",
    "pymilvus",
    "chromadb",
    "pgvector",
    "rank_bm25",
    "bm25s",
    "pyserini",
    "elasticsearch",
    "opensearchpy",
    "konlpy",
    "kiwipiepy",
    "mecab",
    "sentence_transformers",
    "FlagEmbedding",
)

# The sparse leg's implementation: scoring and tokenization are infrastructure
# detail (§12 keeps tokenizers out of Knowledge). Only the search adapters, the
# persistence publisher that stages them and the Composition Root may name them.
SPARSE_IMPLEMENTATION = (
    "dask.infrastructure.search.bm25",
    "dask.infrastructure.search.tokenizer",
)

INNER = ("dask.application", "dask.conversation", "dask.knowledge", "dask.ai")


def _modules() -> list[tuple[str, ast.Module]]:
    found = []
    for path in sorted(SRC.rglob("*.py")):
        relative = path.relative_to(SRC.parent).with_suffix("")
        parts = list(relative.parts)
        if parts[-1] == "__init__":
            parts.pop()
        found.append((".".join(parts), ast.parse(path.read_text(encoding="utf-8"), str(path))))
    return found


def _imports(tree: ast.Module) -> set[str]:
    names: set[str] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            names.update(alias.name for alias in node.names)
        elif isinstance(node, ast.ImportFrom) and node.level == 0 and node.module:
            names.add(node.module)
    return names


MODULES = _modules()


def _starts_with(name: str, prefixes: tuple[str, ...]) -> bool:
    return any(name == prefix or name.startswith(prefix + ".") for prefix in prefixes)


def test_the_scan_sees_the_package() -> None:
    names = {name for name, _ in MODULES}
    assert {"dask.ai.ports", "dask.api.app", "dask.errors"} <= names


@pytest.mark.parametrize("module,tree", MODULES, ids=[name for name, _ in MODULES])
def test_inner_modules_do_not_depend_on_outer_layers(module: str, tree: ast.Module) -> None:
    if not _starts_with(module, INNER):
        return
    offenders = {name for name in _imports(tree) if _starts_with(name, OUTER)}
    assert not offenders, f"{module} imports outer layer {sorted(offenders)}"


@pytest.mark.parametrize("module,tree", MODULES, ids=[name for name, _ in MODULES])
def test_inner_modules_do_not_depend_on_concrete_technology(
    module: str, tree: ast.Module
) -> None:
    if not _starts_with(module, INNER):
        return
    offenders = {
        name for name in _imports(tree) if name.split(".")[0] in TECHNOLOGY
    }
    assert not offenders, f"{module} imports concrete technology {sorted(offenders)}"


@pytest.mark.parametrize("module,tree", MODULES, ids=[name for name, _ in MODULES])
def test_composition_root_stays_framework_independent(module: str, tree: ast.Module) -> None:
    # The config boundary must be usable without FastAPI (NFR-M02).
    if not _starts_with(module, ("dask.composition_root",)):
        return
    offenders = {name for name in _imports(tree) if name.split(".")[0] in ("fastapi", "starlette")}
    assert not offenders, f"{module} imports a web framework {sorted(offenders)}"


@pytest.mark.parametrize("module,tree", MODULES, ids=[name for name, _ in MODULES])
def test_infrastructure_does_not_depend_on_the_api_layer(module: str, tree: ast.Module) -> None:
    if not _starts_with(module, ("dask.infrastructure",)):
        return
    offenders = {name for name in _imports(tree) if _starts_with(name, ("dask.api",))}
    assert not offenders, f"{module} imports the API layer {sorted(offenders)}"


@pytest.mark.parametrize("module,tree", MODULES, ids=[name for name, _ in MODULES])
def test_application_never_imports_the_m1_evaluation_pipeline(
    module: str, tree: ast.Module
) -> None:
    # `scripts/` is frozen benchmark tooling with its own pinned environments; a
    # service must not call an evaluation runner (retrieval-benchmark-plan §5.1).
    offenders = {name for name in _imports(tree) if name.split(".")[0] == "scripts"}
    assert not offenders, f"{module} imports the evaluation pipeline {sorted(offenders)}"


def test_the_web_framework_is_confined_to_the_api_layer() -> None:
    leaked = {
        module
        for module, tree in MODULES
        if not _starts_with(module, ("dask.api",))
        and {name.split(".")[0] for name in _imports(tree)} & {"fastapi", "starlette", "pydantic"}
    }
    assert not leaked, f"web framework leaked outside dask.api: {sorted(leaked)}"


@pytest.mark.parametrize("module,tree", MODULES, ids=[name for name, _ in MODULES])
def test_no_module_imports_the_m1_evaluation_tree(module: str, tree: ast.Module) -> None:
    # `scripts/` is frozen benchmark tooling and `evaluation/` holds frozen
    # artifacts. A production path must never call an evaluation runner or read
    # Golden ground truth (retrieval-benchmark-plan §5.1).
    offenders = {
        name for name in _imports(tree) if name.split(".")[0] in ("scripts", "evaluation")
    }
    assert not offenders, f"{module} imports the evaluation tree {sorted(offenders)}"


@pytest.mark.parametrize("module,tree", MODULES, ids=[name for name, _ in MODULES])
def test_phase_1_does_not_reach_for_deferred_retrieval_technology(
    module: str, tree: ast.Module
) -> None:
    offenders = {
        name
        for name in _imports(tree)
        if name.split(".")[0] in DEFERRED_RETRIEVAL_TECHNOLOGY
    }
    assert not offenders, f"{module} imports deferred retrieval technology {sorted(offenders)}"


def test_numpy_stays_inside_the_search_adapter() -> None:
    # The S0-compatible index is NumPy in-memory; §12/§19 keep that detail out
    # of every inner module, and only the adapter that owns it may import it.
    users = {
        module
        for module, tree in MODULES
        if "numpy" in {name.split(".")[0] for name in _imports(tree)}
    }
    assert users <= {
        "dask.infrastructure.search.in_memory_exact",
        "dask.infrastructure.embedding.transformers_adapter",
    }, f"numpy leaked outside the adapters that own it: {sorted(users)}"


def test_each_provider_sdk_stays_inside_its_own_adapter() -> None:
    # §13/§19: `dask.ai` reaches a provider only through `LLMPort`, so a provider
    # SDK may be named by exactly one adapter module — the one for that provider.
    # An import anywhere else means a provider type can reach an inner module.
    # Providers with no adapter here (the rest of `TECHNOLOGY`) must appear nowhere
    # at all, which the inner-module scan above already enforces for `dask.ai`.
    owners = {"openai": "dask.infrastructure.llm.openai_responses"}
    for sdk, owner in owners.items():
        users = {
            module
            for module, tree in MODULES
            if sdk in {name.split(".")[0] for name in _imports(tree)}
        }
        assert users <= {owner}, f"the {sdk} SDK leaked outside {owner}: {sorted(users)}"


def test_the_composition_root_names_a_provider_only_in_its_own_factory() -> None:
    # §42 leaves the LLM Provider open, so having exactly one implemented adapter
    # must not become a default. `wiring` may import the adapter, but only the
    # provider-named factory may construct it — `build_stack` must not mention a
    # provider at all. The behavioural half is asserted in `test_wiring.py`.
    import ast

    wiring = dict(MODULES)["dask.composition_root.wiring"]
    build_stack = next(
        node
        for node in ast.walk(wiring)
        if isinstance(node, ast.FunctionDef) and node.name == "build_stack"
    )
    named = {
        node.id
        for node in ast.walk(build_stack)
        if isinstance(node, ast.Name)
    } | {
        node.attr
        for node in ast.walk(build_stack)
        if isinstance(node, ast.Attribute)
    }
    offenders = {name for name in named if "openai" in name.lower()}
    assert not offenders, f"build_stack selects a provider: {sorted(offenders)}"


def test_the_ml_runtime_stays_inside_the_model_adapters() -> None:
    users = {
        module
        for module, tree in MODULES
        if {"torch", "transformers", "huggingface_hub"}
        & {name.split(".")[0] for name in _imports(tree)}
    }
    assert users <= {
        "dask.infrastructure.embedding.transformers_adapter",
        "dask.infrastructure.reranking.transformers_bge",
    }, f"the ML runtime leaked outside the model adapters: {sorted(users)}"


def test_the_phase_2_retrieval_contracts_are_inner_modules() -> None:
    # M4-1: the sparse / fusion / reranker contracts live in `dask.ai`, so every
    # inner-module scan above covers them — no store, library or model may leak
    # into them. Fusion is AI retrieval policy, not an infrastructure adapter.
    contracts = {
        "dask.ai.ports.search",
        "dask.ai.ports.rerank",
        "dask.ai.retrieval.candidate",
        "dask.ai.retrieval.fusion",
    }
    # M4-6: the one reranker implementation is an infrastructure adapter.
    adapters = {"dask.infrastructure.reranking", "dask.infrastructure.reranking.transformers_bge"}
    names = {name for name, _ in MODULES}
    assert contracts <= names and adapters <= names
    assert all(_starts_with(name, INNER) for name in contracts)
    assert not {name for name in names if "fusion" in name or "rerank" in name} - (
        contracts | adapters
    )


def test_the_bm25_implementation_is_reachable_only_from_the_outer_layers() -> None:
    names = {name for name, _ in MODULES}
    assert set(SPARSE_IMPLEMENTATION) <= names
    users = {
        module
        for module, tree in MODULES
        if any(_starts_with(name, SPARSE_IMPLEMENTATION) for name in _imports(tree))
    }
    assert users, "the scan no longer sees the BM25 adapter's users"
    assert all(
        _starts_with(module, ("dask.infrastructure", "dask.composition_root")) for module in users
    ), f"the BM25 implementation leaked inward: {sorted(users)}"


def test_the_sparse_write_contract_is_an_inner_port() -> None:
    # The port names no tokenizer, scoring function or library: only ChunkRef
    # and metadata, exactly what the dense write port takes minus vectors.
    tree = dict(MODULES)["dask.ai.ports.search"]
    assert "SparseSearchIndexPort" in {
        node.name for node in ast.walk(tree) if isinstance(node, ast.ClassDef)
    }
    assert not {name for name in _imports(tree) if "bm25" in name or "tokenizer" in name}
