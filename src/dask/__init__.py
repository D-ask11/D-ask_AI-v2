"""D-ask v2 Phase 1 application package.

Module boundaries and dependency direction are owned by
`docs/product/System-Architecture.md` (§4 핵심 모듈, §20 코드 의존 방향).
This package does not restate those contracts; each module docstring points at
the owning section instead.

Phase 1 is a Modular Monolith (§3): one process, one deployment unit, no
Backend↔AI network boundary. Nothing here may introduce a service split.
"""

__all__: list[str] = []
