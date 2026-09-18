"""Application module — §5.

Coordinates use cases (UC-001 학교 정보 질문, UC-002 후속 질문, UC-003 문서 등록
및 인덱싱) by calling meaningful module-level operations such as
`ai.answer_question(...)` / `knowledge.index_document(...)`. It must never drive
another module's internals (`application.retrieval()`, `application.generate()`).

Must not know (§5): a specific vector DB, LLM SDK, embedding model, retrieval
algorithm, chunking internals, DB driver or ORM details.

Empty in this slice: no use case is implemented yet (UC-001/002 land in M2-5 and
UC-003 in M2-3), and a placeholder orchestrator would be an abstraction with
nothing behind it.
"""

__all__: list[str] = []
