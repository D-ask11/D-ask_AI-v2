"""UC-003 document registration and lookup — §5, §35, F-004 / F-005.

    입력 확인 → knowledge.register(...)  (detect → dedupe → index → publish)
    document_id → registry lookup

Application coordinates the use case; it does not drive Knowledge's internals.
There is no `parse()`, `chunk()`, `embed()` or `index()` call in this file —
§35 draws Application → Knowledge as one `index_document` step, and Knowledge's
registration service is where that step and its all-or-nothing rule live.

Documents are the shared Knowledge Base, not per-user resources: nothing here
takes an owner. Phase 1 has no administrator authentication either
(`api-specification.md` §3.1), so this use case applies no access rule at all.
"""

from __future__ import annotations

from dask.errors import FailedComponent, RequestError, SystemFailure
from dask.knowledge.errors import DocumentNotFound
from dask.knowledge.registration import DocumentRegistrationService
from dask.knowledge.registry import DocumentRegistryPort, RegisteredDocument

__all__ = ["DocumentUseCase"]


class DocumentUseCase:
    """Register a document into, and look one up in, the Knowledge Base."""

    def __init__(
        self,
        registry: DocumentRegistryPort,
        registration: DocumentRegistrationService | None,
    ) -> None:
        # `registration` is `None` in the default composition, which loads no
        # embedding model (service baseline §2.10). The use case still exists so
        # the published route validates its input and reports the missing
        # indexing capability as a System Failure rather than a 404 route —
        # the same treatment `ChatUseCase` gives a missing LLM.
        self._registry = registry
        self._registration = registration

    @property
    def registration_configured(self) -> bool:
        return self._registration is not None

    def register(self, *, title: str, source_name: str, content: bytes) -> RegisteredDocument:
        """Register and index one document synchronously (api-specification §4.4).

        Returning means the document is indexed and visible to retrieval. Any
        failure leaves no registered document and no indexed chunk behind.
        """
        # NFR-S01: malformed input is refused before the pipeline, with a
        # message a caller can act on rather than a bare ValueError from a
        # domain type.
        if not isinstance(title, str) or not title.strip():
            raise RequestError("title이 비어 있습니다.")
        if not isinstance(source_name, str) or not source_name.strip():
            raise RequestError("업로드한 파일의 이름이 비어 있습니다.")
        if not content:
            raise RequestError("업로드한 파일이 비어 있습니다.")

        if self._registration is None:
            raise SystemFailure(
                FailedComponent.EXTERNAL_PROVIDER,
                "document indexing is not configured: no embedding adapter was "
                "assembled by the composition root",
            )
        return self._registration.register(
            title=title, source_name=source_name, content=content
        )

    def get(self, document_id: str) -> RegisteredDocument:
        document = self._registry.get(document_id)
        if document is None:
            raise DocumentNotFound(document_id)
        return document
