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
