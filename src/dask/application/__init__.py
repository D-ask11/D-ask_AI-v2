"""Application module — §5.

Coordinates use cases (UC-001 학교 정보 질문, UC-002 후속 질문, UC-003 문서 등록
및 인덱싱) by calling meaningful module-level operations such as
`ai.answer_question(...)` / `knowledge.index_document(...)`. It must never drive
another module's internals (`application.retrieval()`, `application.generate()`).

Must not know (§5): a specific vector DB, LLM SDK, embedding model, retrieval
algorithm, chunking internals, DB driver or ORM details.

`chat.ChatUseCase` implements UC-001 / UC-002, and with it §33's Message
Persistence Rule, for the M2-5 API layer. `context_selection` is its §9 Context
Selection step, with the F-003 strategy decided in System-Architecture §42.2.
`assistant_result` is the §26 projection that decides what a turn gives the
user; the chat use case runs it before the Assistant Message is stored (§33).

`documents.DocumentUseCase` implements UC-003 for the Document HTTP API
(`api-specification.md` §4.4 / §4.5). Indexing itself still lives where §13 puts
it — `knowledge.DocumentIndexingService`, reached through Knowledge's
registration service — so this layer holds input checks and the
"indexing not configured" deployment state, not the pipeline.
"""

from dask.application.chat import ChatResult, ChatUseCase, ExecutedTurn, ReplayedTurn
from dask.application.documents import DocumentUseCase

__all__ = ["ChatResult", "ChatUseCase", "DocumentUseCase", "ExecutedTurn", "ReplayedTurn"]
