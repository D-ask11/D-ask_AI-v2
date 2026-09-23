"""Application module — §5.

Coordinates use cases (UC-001 학교 정보 질문, UC-002 후속 질문, UC-003 문서 등록
및 인덱싱) by calling meaningful module-level operations such as
`ai.answer_question(...)` / `knowledge.index_document(...)`. It must never drive
another module's internals (`application.retrieval()`, `application.generate()`).

Must not know (§5): a specific vector DB, LLM SDK, embedding model, retrieval
algorithm, chunking internals, DB driver or ORM details.

`chat.ChatUseCase` implements UC-001, and with it §33's Message Persistence
Rule, for the M2-5 API layer.

UC-003's indexing workflow is **not** wrapped here. M2-3 built it where §13 puts
it — `knowledge.DocumentIndexingService` — and no Document HTTP API exists, so
an Application wrapper would be a pass-through with nothing behind it. It is
added when a caller for it exists.
"""

from dask.application.chat import ChatResult, ChatUseCase

__all__ = ["ChatResult", "ChatUseCase"]
