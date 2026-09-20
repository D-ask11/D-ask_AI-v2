"""Application module — §5.

Coordinates use cases (UC-001 학교 정보 질문, UC-002 후속 질문, UC-003 문서 등록
및 인덱싱) by calling meaningful module-level operations such as
`ai.answer_question(...)` / `knowledge.index_document(...)`. It must never drive
another module's internals (`application.retrieval()`, `application.generate()`).

Must not know (§5): a specific vector DB, LLM SDK, embedding model, retrieval
algorithm, chunking internals, DB driver or ORM details.

Empty in this slice. M2-3 built UC-003's indexing workflow where §13 puts it —
`knowledge.DocumentIndexingService` — and the query half in
`ai.retrieval.RetrievalService`, with `composition_root.wiring` assembling both.
An Application-level use case entry point is added when a caller exists for it
(the Document HTTP API, and UC-001/002 in a later slice); wrapping the two
services in a pass-through now would be an abstraction with nothing behind it.
"""

__all__: list[str] = []
