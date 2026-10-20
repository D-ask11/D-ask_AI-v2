"""Document API — `api-specification.md` §4.4 / §4.5 over the production runtime.

    POST /api/v1/documents → validate → detect → SHA-256 → reserve
      → P0 parse → C0 chunk → embed → publish (registry + index, one step) → 201
    GET  /api/v1/documents/{document_id}

The runtime is the one `build_chat_runtime` assembles — real parser, chunker,
index, retrieval, registry, use cases and API — with the two external boundaries
replaced: a hash embedding and a scripted LLM. No model download, no GPU, no
credential.

The PDFs are generated here so the default path does not depend on the
git-ignored `raw/` corpus; `pdftotext` is still the real P0 tool and the tests
skip without it, exactly as `test_parsing.py` does. The HWP test needs the real
pilot HWP and the P0 pyhwp interpreter and skips without them.
"""

from __future__ import annotations

import hashlib
import json
import shutil
import threading
from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from tests_app.turns import new_turn_id
from dask.api.app import create_app
from dask.api.schemas import ErrorCode
from dask.api.v1.router import OWNER_ID_HEADER
from dask.ai.query import ContextUsage, ContextUsageReason, QueryContext
from dask.application.documents import DocumentUseCase
from dask.composition_root import Settings
from dask.composition_root.bootstrap import bootstrap_index
from dask.composition_root.wiring import (
    ChatRuntime,
    build_chat_runtime,
    build_document_registry,
    build_stack,
)
from dask.errors import FailedComponent, SystemFailure
from dask.infrastructure.persistence.in_memory_documents import (
    InMemoryDocumentPublisher,
    InMemoryDocumentRegistry,
)
from dask.infrastructure.publication import PartialPublicationError
from dask.infrastructure.search.in_memory_exact import (
    InMemoryExactSearchIndex,
    published_document_ids,
)
from dask.knowledge.document import SourceDocument
from dask.knowledge.errors import DocumentAlreadyExists
from dask.knowledge.registration import DocumentRegistrationService
from dask.knowledge.registry import RegisteredDocument
from dask.knowledge.source_type import detect_source_type
from dask.ai.retrieval.evidence import SourceRef
from dask.ai.retrieval.locations import CharSpan, PageLocation
from tests_app import m1_baseline
from tests_app.test_runtime_composition import record_for, write_package
from tests_app.conftest import TEST_ADMIN_HEADER, TEST_ADMIN_SECRET

NO_CONTEXT = ContextUsage(False, False, ContextUsageReason.NO_CONTEXT)
OWNER = "owner_documents"
DOCUMENTS = "/api/v1/documents"


# ------------------------------------------------------------------ doubles


class HashEmbedding:
    """Deterministic stand-in (see `test_wiring.py`). `fail` / `gate` let a test
    break or pause the document-side call without changing the architecture."""

    dimension = 64

    def __init__(self) -> None:
        self.fail = False
        self.widen = False
        self.document_calls = 0
        self.gate: threading.Event | None = None
        self.entered = threading.Event()

    def _vector(self, text: str) -> list[float]:
        counts = [0.0] * self.dimension
        for token in text.split():
            digest = hashlib.sha256(token.encode("utf-8")).digest()
            counts[digest[0] % self.dimension] += 1.0
        if not any(counts):
            counts[0] = 1.0
        return counts

    def embed_documents(self, texts: Sequence[str]) -> Sequence[Sequence[float]]:
        self.document_calls += 1
        self.entered.set()
        if self.gate is not None:
            self.gate.wait(timeout=10)
        if self.fail:
            raise SystemFailure(FailedComponent.EXTERNAL_PROVIDER, "tokenizer failure")
        if self.widen:
            # Well-formed vectors in a space of another width: the index commit
            # itself refuses them (§16), after parse, chunk and embed succeeded.
            return [self._vector(text) + [1.0] for text in texts]
        return [self._vector(text) for text in texts]

    def embed_query(self, text: str) -> Sequence[float]:
        return self._vector(text)


class ScriptedLLM:
    """Cites every `evidence_id` the prompt offered (see `test_api_v1.py`)."""

    def __init__(self) -> None:
        self.calls = 0

    def generate(self, prompt: str) -> str:
        self.calls += 1
        ids = [
            line.split("id=", 1)[1].split(" ", 1)[0].rstrip(">")
            for line in prompt.splitlines()
            if line.startswith("<<<EVIDENCE id=")
        ]
        return json.dumps({"answer": "근거에 따른 답변입니다.", "evidence_ids": ids})


@dataclass(frozen=True, slots=True)
class FakeChunk:
    chunk_id: str
    document_id: str
    content: str


# ------------------------------------------------------------------ sources


def make_pdf(text: str) -> bytes:
    """A minimal one-page PDF whose page text is `text` (ASCII, Helvetica)."""
    stream = f"BT /F1 12 Tf 72 720 Td ({text}) Tj ET".encode("ascii")
    objects = [
        b"<< /Type /Catalog /Pages 2 0 R >>",
        b"<< /Type /Pages /Kids [3 0 R] /Count 1 >>",
        b"<< /Type /Page /Parent 2 0 R /MediaBox [0 0 612 792] /Contents 4 0 R "
        b"/Resources << /Font << /F1 5 0 R >> >> >>",
        b"<< /Length %d >>\nstream\n" % len(stream) + stream + b"\nendstream",
        b"<< /Type /Font /Subtype /Type1 /BaseFont /Helvetica >>",
    ]
    out = bytearray(b"%PDF-1.4\n")
    offsets = []
    for number, body in enumerate(objects, start=1):
        offsets.append(len(out))
        out += b"%d 0 obj\n" % number + body + b"\nendobj\n"
    xref = len(out)
    out += b"xref\n0 %d\n0000000000 65535 f \n" % (len(objects) + 1)
    for offset in offsets:
        out += b"%010d 00000 n \n" % offset
    out += b"trailer\n<< /Size %d /Root 1 0 R >>\nstartxref\n%d\n%%%%EOF\n" % (
        len(objects) + 1,
        xref,
    )
    return bytes(out)


CURFEW_PDF = make_pdf("dormitory curfew is 10pm on weekdays")
EXAM_PDF = make_pdf("midterm exam starts on april 20")

OLE2_NOT_HWP = b"\xd0\xcf\x11\xe0\xa1\xb1\x1a\xe1" + b"\x00" * 1024 + b"Microsoft Word"
UNSUPPORTED = {
    "notice.hwpx": b"PK\x03\x04" + b"\x00" * 64 + b"Contents/section0.xml",
    "notice.docx": b"PK\x03\x04" + b"\x00" * 64 + b"word/document.xml",
    "notice.html": b"<!doctype html><html><body>notice</body></html>",
    "notice.txt": "학사일정 안내".encode("utf-8"),
    "notice.doc": OLE2_NOT_HWP,
}


def pilot_source(source_type: str) -> tuple[str, bytes]:
    for line in m1_baseline.MANIFEST_PATH.read_text(encoding="utf-8").splitlines():
        if not line.strip():
            continue
        record = json.loads(line)
        if record["source_type"] != source_type:
            continue
        path = m1_baseline.CORPUS_DIR / record["local_path"]
        if not path.is_file():
            pytest.skip(f"raw corpus source is not present: {record['local_path']}")
        return Path(record["local_path"]).name, path.read_bytes()
    pytest.skip(f"the pilot corpus has no {source_type} member")


# ------------------------------------------------------------------ runtime


def settings(**overrides) -> Settings:
    base = {
        "app_name": "d-ask-documents",
        "environment": "test",
        "log_level": "WARNING",
        "admin_bearer_secret": TEST_ADMIN_SECRET,
        "hwp_python_path": None,  # the application venv (ADR-006)
    }
    return Settings(**{**base, **overrides})


def serve(runtime: ChatRuntime, resolved: Settings) -> TestClient:
    client = TestClient(
        create_app(
            resolved,
            conversations=runtime.conversations,
            chat=runtime.chat,
            documents=runtime.documents,
        ),
        raise_server_exceptions=False,
    )
    client.headers.update(TEST_ADMIN_HEADER)
    return client


@pytest.fixture
def pdftotext() -> None:
    if shutil.which("pdftotext") is None:
        pytest.skip("pdftotext is not installed")


@pytest.fixture
def embedding() -> HashEmbedding:
    return HashEmbedding()


@pytest.fixture
def llm() -> ScriptedLLM:
    return ScriptedLLM()


@pytest.fixture
def runtime(pdftotext, embedding: HashEmbedding, llm: ScriptedLLM) -> ChatRuntime:
    return build_chat_runtime(settings(), llm=llm, embedding=embedding)


@pytest.fixture
def client(runtime: ChatRuntime) -> TestClient:
    return serve(runtime, settings())


def upload(
    client: TestClient,
    content: bytes,
    *,
    name: str = "2026학년도_생활관_안내.pdf",
    title: str | None = "2026학년도 생활관 안내",
    content_type: str = "application/pdf",
):
    data = {} if title is None else {"title": title}
    return client.post(DOCUMENTS, data=data, files={"file": (name, content, content_type)})


def ask(client: TestClient, query: str):
    headers = {OWNER_ID_HEADER: OWNER}
    conversation_id = client.post("/api/v1/conversations", headers=headers).json()[
        "conversation_id"
    ]
    return client.post(
        "/api/v1/chat",
        headers=headers,
        json={"conversation_id": conversation_id, "turn_id": new_turn_id(), "query": query},
    )


def assert_error(response, status: int, code: ErrorCode) -> None:
    assert response.status_code == status, response.text
    body = response.json()
    assert set(body) == {"error"}
    assert set(body["error"]) == {"code", "message", "request_id"}
    assert body["error"]["code"] == code
    assert body["error"]["request_id"] == response.headers["X-Request-ID"]


# ============================================================ 1. registration


def test_a_pdf_is_registered_with_201_and_the_contract_fields(client: TestClient) -> None:
    response = upload(client, CURFEW_PDF)

    assert response.status_code == 201, response.text
    body = response.json()
    assert list(body) == ["document_id", "title", "source_name", "source_type"]
    assert body["document_id"].startswith("doc_")
    assert body["title"] == "2026학년도 생활관 안내"
    assert body["source_name"] == "2026학년도_생활관_안내.pdf"
    assert body["source_type"] == "PDF"


def test_the_document_api_does_not_take_an_owner(client: TestClient) -> None:
    # Documents are the shared Knowledge Base; no X-Owner-Id on either route.
    created = upload(client, CURFEW_PDF)
    assert created.status_code == 201
    fetched = client.get(f"{DOCUMENTS}/{created.json()['document_id']}")
    assert fetched.status_code == 200


def test_an_hwp_is_registered_with_201(pdftotext, embedding, llm) -> None:
    if not m1_baseline.PYHWP_INSTALLED:
        pytest.skip(m1_baseline.PYHWP_SKIP_REASON)
    name, content = pilot_source("HWP")
    runtime = build_chat_runtime(settings(), llm=llm, embedding=embedding)
    client = serve(runtime, settings())

    response = upload(client, content, name=name, title="방과후학교 수강료 납부 안내",
                      content_type="application/x-hwp")

    assert response.status_code == 201, response.text
    assert response.json()["source_type"] == "HWP"
    assert response.json()["source_name"] == name
    assert len(runtime.stack.search_index.document_ids) == 1


def test_source_type_is_verified_from_the_bytes_not_the_filename(client: TestClient) -> None:
    response = upload(client, CURFEW_PDF, name="notice.hwp", content_type="application/x-hwp")
    assert response.status_code == 201
    assert response.json()["source_type"] == "PDF"
    # source_name is still the uploaded name, untouched.
    assert response.json()["source_name"] == "notice.hwp"


def test_a_client_side_directory_is_not_part_of_source_name(client: TestClient) -> None:
    response = upload(client, CURFEW_PDF, name="C:\\Users\\admin\\Desktop\\notice.pdf")
    assert response.status_code == 201
    assert response.json()["source_name"] == "notice.pdf"


def test_a_client_cannot_set_source_type(client: TestClient) -> None:
    response = client.post(
        DOCUMENTS,
        data={"title": "안내", "source_type": "HWPX", "document_id": "doc_chosen"},
        files={"file": ("a.pdf", CURFEW_PDF, "application/pdf")},
    )
    assert response.status_code == 201
    assert response.json()["source_type"] == "PDF"
    assert response.json()["document_id"] != "doc_chosen"


# ============================================================== 2. validation


@pytest.mark.parametrize(
    "request_kwargs",
    [
        pytest.param({"data": {"title": "안내"}}, id="file-missing"),
        pytest.param(
            {"files": {"file": ("a.pdf", CURFEW_PDF, "application/pdf")}}, id="title-missing"
        ),
        pytest.param(
            {"data": {"title": "   "}, "files": {"file": ("a.pdf", CURFEW_PDF, "application/pdf")}},
            id="title-blank",
        ),
        pytest.param(
            {"data": {"title": ""}, "files": {"file": ("a.pdf", CURFEW_PDF, "application/pdf")}},
            id="title-empty",
        ),
        pytest.param(
            {"data": {"title": "안내"}, "files": {"file": ("a.pdf", b"", "application/pdf")}},
            id="file-empty",
        ),
        pytest.param(
            {"data": {"title": "안내", "file": "not a file part"}}, id="file-is-a-plain-field"
        ),
        pytest.param({"json": {"title": "안내", "file": "x"}}, id="json-body"),
    ],
)
def test_an_invalid_request_is_400_never_422(
    client: TestClient, runtime: ChatRuntime, embedding: HashEmbedding, request_kwargs
) -> None:
    response = client.post(DOCUMENTS, **request_kwargs)

    assert_error(response, 400, ErrorCode.INVALID_REQUEST)
    # Refused before the pipeline (NFR-S01).
    assert embedding.document_calls == 0
    assert len(runtime.stack.search_index) == 0


@pytest.mark.parametrize("name", sorted(UNSUPPORTED))
def test_an_unsupported_format_is_415(
    client: TestClient, runtime: ChatRuntime, embedding: HashEmbedding, name: str
) -> None:
    response = upload(client, UNSUPPORTED[name], name=name, content_type="application/octet-stream")

    assert_error(response, 415, ErrorCode.UNSUPPORTED_MEDIA_TYPE)
    assert embedding.document_calls == 0
    assert len(runtime.stack.search_index) == 0


def test_hwpx_bytes_named_pdf_are_still_415(
    client: TestClient,
) -> None:
    response = upload(client, UNSUPPORTED["notice.hwpx"], name="notice.pdf")
    assert_error(response, 415, ErrorCode.UNSUPPORTED_MEDIA_TYPE)


BOUNDARY = "dAsKbOuNdArY"


def raw_multipart(pdf: bytes = CURFEW_PDF, *, boundary: str = BOUNDARY) -> bytes:
    """A hand-built, well-formed body, so each malformed case differs by one defect."""
    return (
        f"--{boundary}\r\n"
        'Content-Disposition: form-data; name="title"\r\n\r\n'
        "생활관 안내\r\n"
        f"--{boundary}\r\n"
        'Content-Disposition: form-data; name="file"; filename="a.pdf"\r\n'
        "Content-Type: application/pdf\r\n\r\n"
    ).encode("utf-8") + pdf + f"\r\n--{boundary}--\r\n".encode("ascii")


MALFORMED_MULTIPART = {
    "missing-boundary": ("multipart/form-data", raw_multipart()),
    "empty-boundary": ('multipart/form-data; boundary=""', raw_multipart()),
    "invalid-boundary": ("multipart/form-data; boundary=NotTheBodyBoundary", raw_multipart()),
    "truncated-body": (
        f"multipart/form-data; boundary={BOUNDARY}",
        raw_multipart()[: len(raw_multipart()) // 2],
    ),
    "truncated-in-headers": (
        f"multipart/form-data; boundary={BOUNDARY}",
        raw_multipart()[:40],
    ),
    "missing-content-disposition": (
        f"multipart/form-data; boundary={BOUNDARY}",
        raw_multipart().replace(
            b'Content-Disposition: form-data; name="file"; filename="a.pdf"\r\n', b""
        ),
    ),
    "content-disposition-without-name": (
        f"multipart/form-data; boundary={BOUNDARY}",
        raw_multipart().replace(
            b'Content-Disposition: form-data; name="file"; filename="a.pdf"',
            b"Content-Disposition: form-data",
        ),
    ),
    "garbled-content-disposition": (
        f"multipart/form-data; boundary={BOUNDARY}",
        raw_multipart().replace(
            b'Content-Disposition: form-data; name="file"; filename="a.pdf"',
            b"Content-Disposition: ;;;",
        ),
    ),
}


def test_the_raw_multipart_builder_is_itself_well_formed(client: TestClient) -> None:
    # The control for the cases below: without the defect it is a 201.
    response = client.post(
        DOCUMENTS,
        content=raw_multipart(),
        headers={"Content-Type": f"multipart/form-data; boundary={BOUNDARY}"},
    )
    assert response.status_code == 201, response.text


@pytest.mark.parametrize("case", sorted(MALFORMED_MULTIPART))
def test_a_malformed_multipart_body_is_400(
    client: TestClient, runtime: ChatRuntime, embedding: HashEmbedding, case: str
) -> None:
    content_type, body = MALFORMED_MULTIPART[case]

    response = client.post(DOCUMENTS, content=body, headers={"Content-Type": content_type})

    assert_error(response, 400, ErrorCode.INVALID_REQUEST)
    # Sanitized: the one fixed, user-facing upload message (`dask.api.upload`), nothing from the
    # parser. It deliberately names the expected format ("multipart/form-data"), so that word is
    # not a leak here; the parser's own vocabulary and internals still must not appear.
    assert response.json()["error"]["message"] == "문서 파일과 제목을 multipart/form-data로 보내야 합니다."
    for leak in ("boundary", "Traceback", "Content-Disposition", "MultiPart"):
        assert leak not in response.text
    # Refused before the pipeline.
    assert embedding.document_calls == 0
    assert len(runtime.stack.search_index) == 0


# =============================================================== 3. duplicates


def test_the_same_bytes_twice_is_409(client: TestClient, runtime: ChatRuntime) -> None:
    first = upload(client, CURFEW_PDF)
    assert first.status_code == 201

    # Different filename and title, same bytes: identity is the content hash.
    second = upload(client, CURFEW_PDF, name="다른이름.pdf", title="다른 제목")

    assert_error(second, 409, ErrorCode.DOCUMENT_ALREADY_EXISTS)
    assert runtime.stack.search_index.document_ids == (first.json()["document_id"],)


def test_the_same_title_and_filename_with_different_bytes_is_not_a_duplicate(
    client: TestClient,
) -> None:
    assert upload(client, CURFEW_PDF).status_code == 201
    assert upload(client, EXAM_PDF).status_code == 201


def test_concurrent_uploads_of_the_same_bytes_register_exactly_once(
    pdftotext, embedding: HashEmbedding, llm
) -> None:
    runtime = build_chat_runtime(settings(), llm=llm, embedding=embedding)
    embedding.gate = threading.Event()
    results: dict[str, object] = {}

    def first() -> None:
        results["first"] = runtime.documents.register(
            title="안내", source_name="a.pdf", content=CURFEW_PDF
        )

    worker = threading.Thread(target=first)
    worker.start()
    try:
        # The first registration is inside the pipeline, holding the hash claim.
        assert embedding.entered.wait(timeout=10)
        with pytest.raises(DocumentAlreadyExists):
            runtime.documents.register(title="안내", source_name="b.pdf", content=CURFEW_PDF)
    finally:
        embedding.gate.set()
        worker.join(timeout=10)

    assert isinstance(results["first"], RegisteredDocument)
    assert len(runtime.stack.search_index.document_ids) == 1


# ==================================================================== 4. GET


def test_a_registered_document_is_returned_by_get(client: TestClient) -> None:
    created = upload(client, CURFEW_PDF).json()

    response = client.get(f"{DOCUMENTS}/{created['document_id']}")

    assert response.status_code == 200
    assert response.json() == created


def test_an_unknown_document_is_404_document_not_found(client: TestClient) -> None:
    response = client.get(f"{DOCUMENTS}/doc_does_not_exist")

    assert_error(response, 404, ErrorCode.DOCUMENT_NOT_FOUND)
    assert response.json()["error"]["message"] == "문서를 찾을 수 없습니다."


def test_no_internal_document_state_is_exposed(client: TestClient) -> None:
    created = upload(client, CURFEW_PDF)
    fetched = client.get(f"{DOCUMENTS}/{created.json()['document_id']}")
    digest = hashlib.sha256(CURFEW_PDF).hexdigest()

    for response in (created, fetched):
        assert set(response.json()) == {"document_id", "title", "source_name", "source_type"}
        for forbidden in ("content_hash", "sha256", "hash", "chunk", "embedding", "score",
                          "status", "content", "text"):
            assert forbidden not in response.json()
        assert digest not in response.text
        assert "c0-" not in response.text  # chunk ids
        assert "dormitory" not in response.text  # extracted text


def test_a_duplicate_response_does_not_leak_the_hash_or_the_other_document(
    client: TestClient,
) -> None:
    first = upload(client, CURFEW_PDF).json()
    second = upload(client, CURFEW_PDF)
    assert hashlib.sha256(CURFEW_PDF).hexdigest() not in second.text
    assert first["document_id"] not in second.text


# ============================================================== 5. retrieval


def test_a_201_document_is_immediately_retrievable(
    client: TestClient, runtime: ChatRuntime, llm: ScriptedLLM
) -> None:
    created = upload(client, CURFEW_PDF).json()

    # Straight after the 201, in the same process, without any reload.
    assert runtime.stack.search_index.is_ready
    evidence = runtime.stack.retrieval.retrieve(
        QueryContext("dormitory curfew", NO_CONTEXT)
    ).evidence
    assert [item.document_id for item in evidence] == [created["document_id"]]

    response = ask(client, "dormitory curfew")
    assert response.status_code == 200, response.text
    body = response.json()
    assert body["result_type"] == "GROUNDED_ANSWER"
    assert body["citations"] == [
        {
            "title": created["title"],
            "source_name": created["source_name"],
            "source_type": "PDF",
            "source_uri": None,
            "location": {"type": "page", "page": 1},
            # §6.4: the cited evidence text, parsed from the uploaded bytes.
            "excerpt": "dormitory curfew is 10pm on weekdays",
        }
    ]


def test_retrieval_ranks_across_uploaded_documents(client: TestClient, runtime) -> None:
    curfew = upload(client, CURFEW_PDF).json()["document_id"]
    exam = upload(client, EXAM_PDF, title="중간고사 안내").json()["document_id"]

    top = runtime.stack.retrieval.retrieve(
        QueryContext("midterm exam april", NO_CONTEXT)
    ).evidence[0]
    assert top.document_id == exam
    assert set(runtime.stack.search_index.document_ids) == {curfew, exam}


# ========================================================= 6. all or nothing


def test_an_embedding_failure_is_500_and_leaves_nothing_registered(
    client: TestClient, runtime: ChatRuntime, embedding: HashEmbedding
) -> None:
    embedding.fail = True

    response = upload(client, CURFEW_PDF)

    assert_error(response, 500, ErrorCode.INTERNAL_ERROR)
    assert "tokenizer" not in response.text  # NFR-U03
    assert len(runtime.stack.search_index) == 0
    assert runtime.stack.search_index.document_ids == ()
    # Nothing is visible and the hash claim was released: the same bytes
    # register normally once the cause is gone, and are not a 409.
    embedding.fail = False
    retried = upload(client, CURFEW_PDF)
    assert retried.status_code == 201, retried.text
    assert runtime.stack.search_index.document_ids == (retried.json()["document_id"],)


def test_a_parser_failure_is_500_and_leaves_nothing_registered(
    client: TestClient, runtime: ChatRuntime, embedding: HashEmbedding
) -> None:
    # Detected as a PDF from its header, but not a PDF pdftotext can read.
    broken = b"%PDF-1.4\n" + b"\x00garbage" * 64

    response = upload(client, broken)

    assert_error(response, 500, ErrorCode.INTERNAL_ERROR)
    assert embedding.document_calls == 0
    assert len(runtime.stack.search_index) == 0
    assert ask(client, "garbage").json()["result_type"] == "INSUFFICIENT_EVIDENCE"


def test_an_index_commit_failure_is_500_and_leaves_nothing_registered(
    client: TestClient, runtime: ChatRuntime, embedding: HashEmbedding
) -> None:
    first = upload(client, CURFEW_PDF).json()
    embedding.widen = True

    response = upload(client, EXAM_PDF, title="중간고사 안내")

    assert_error(response, 500, ErrorCode.INTERNAL_ERROR)
    assert runtime.stack.search_index.document_ids == (first["document_id"],)
    embedding.widen = False
    retried = upload(client, EXAM_PDF, title="중간고사 안내")
    assert retried.status_code == 201, retried.text


class PinnedRuntime:
    """The production stack with a pinned document id and a swappable registry.

    Assembled the way `build_document_use_case` assembles it — one index, a
    registry on that index's publication cell, and the in-memory publisher —
    but with the registry class and the id factory chosen by the test, so a
    failure or a pause can be injected **inside** publication and the id of a
    document that never became visible can still be asked for.
    """

    document_id = "doc_pinned"

    def __init__(self, llm, registry_class=InMemoryDocumentRegistry, embedding=None) -> None:
        self.embedding = HashEmbedding() if embedding is None else embedding
        self.stack = build_stack(settings(), embedding=self.embedding, llm=llm)
        self.stack.search_index.mark_ready()
        self.registry = registry_class(self.stack.search_index.publication)
        self.ids = iter([self.document_id, "doc_second", "doc_third"])
        registration = DocumentRegistrationService(
            self.registry,
            self.stack.indexing,
            InMemoryDocumentPublisher(registry=self.registry, search_index=self.stack.search_index),
            supported_source_types=self.stack.parser.supported_source_types,
            id_factory=lambda prefix: next(self.ids),
        )
        self.documents = DocumentUseCase(self.registry, registration)
        self.client = TestClient(
            create_app(settings(), documents=self.documents),
            headers=TEST_ADMIN_HEADER,
            raise_server_exceptions=False,
        )

    def retrieved(self, query: str = "dormitory curfew") -> set[str]:
        evidence = self.stack.retrieval.retrieve(QueryContext(query, NO_CONTEXT)).evidence
        return {item.document_id for item in evidence}

    def indexed_chunk_count(self, document_id: str) -> int:
        # Straight from the index's published generation — every entry, not a
        # top-k search result, so a duplicated chunk cannot hide behind dedup.
        return sum(
            1 for entry in self.stack.search_index._snapshot.entries
            if entry.document_id == document_id
        )


class FailingPublicationRegistry(InMemoryDocumentRegistry):
    """Refuses the registry half of a publication — after the index half has
    already been staged, which is exactly the point where the old design had
    committed the chunks."""

    failures = 1

    def stage(self, current, documents):
        if self.failures:
            self.failures -= 1
            raise SystemFailure(FailedComponent.DATABASE, "registry write failed")
        return super().stage(current, documents)


class PausingPublicationRegistry(InMemoryDocumentRegistry):
    """Pauses inside publication, after the index generation was staged and
    before anything is published, until the test lets it continue."""

    def __init__(self, publication=None) -> None:
        super().__init__(publication)
        self.staging = threading.Event()
        self.proceed = threading.Event()

    def stage(self, current, documents):
        self.staging.set()
        assert self.proceed.wait(timeout=10), "the test never released publication"
        return super().stage(current, documents)


def test_a_failed_document_cannot_be_fetched_or_retrieved(pdftotext, llm) -> None:
    runtime = PinnedRuntime(llm)
    runtime.embedding.fail = True

    assert upload(runtime.client, CURFEW_PDF).status_code == 500

    assert_error(
        runtime.client.get(f"{DOCUMENTS}/doc_pinned"), 404, ErrorCode.DOCUMENT_NOT_FOUND
    )
    assert runtime.stack.search_index.document_ids == ()
    assert len(runtime.registry) == 0


def test_a_registry_publication_failure_leaves_neither_store_changed(pdftotext, llm) -> None:
    # P1-1: the chunks were staged, the registry half then failed. Under the
    # old commit-then-register order this left a retrievable 500.
    runtime = PinnedRuntime(llm, registry_class=FailingPublicationRegistry)

    response = upload(runtime.client, CURFEW_PDF)

    assert_error(response, 500, ErrorCode.INTERNAL_ERROR)
    assert "registry write failed" not in response.text  # NFR-U03
    assert runtime.registry.get("doc_pinned") is None
    assert_error(
        runtime.client.get(f"{DOCUMENTS}/doc_pinned"), 404, ErrorCode.DOCUMENT_NOT_FOUND
    )
    assert runtime.stack.search_index.document_ids == ()
    assert len(runtime.stack.search_index) == 0
    assert runtime.retrieved() == set()

    # The claim was released: the same bytes register normally, exactly once.
    retried = upload(runtime.client, CURFEW_PDF)
    assert retried.status_code == 201, retried.text
    assert retried.json()["document_id"] == "doc_second"
    assert runtime.stack.search_index.document_ids == ("doc_second",)
    assert runtime.retrieved() == {"doc_second"}
    assert len(runtime.registry) == 1
    # One registration's worth of chunks — the failed attempt left none behind.
    assert runtime.indexed_chunk_count("doc_second") == 1
    assert runtime.indexed_chunk_count("doc_pinned") == 0


def test_no_reader_observes_a_half_published_document(pdftotext, llm) -> None:
    runtime = PinnedRuntime(llm, registry_class=PausingPublicationRegistry)
    registry = runtime.registry
    index = runtime.stack.search_index
    results: dict[str, object] = {}
    violations: list[str] = []
    writer_done = threading.Event()
    reader_ran = threading.Event()

    def observe() -> None:
        # One generation, read once: the two stores' views must agree.
        generation = index.publication.current
        chunks = generation.get("search_index")
        documents = generation.get("document_registry")
        in_index = chunks is not None and "doc_pinned" in chunks.document_ids
        in_registry = documents is not None and "doc_pinned" in documents.documents
        if in_index != in_registry:
            violations.append(f"generation: index={in_index} registry={in_registry}")
        # Through the public read paths. Publication is monotonic, so "seen in
        # the index" must imply "then seen in the registry" (state A), and
        # "seen in the registry" must imply "then seen in the index" (state B).
        if "doc_pinned" in index.document_ids and registry.get("doc_pinned") is None:
            violations.append("A: index present, registry absent")
        if registry.get("doc_pinned") is not None and "doc_pinned" not in index.document_ids:
            violations.append("B: registry present, index absent")

    def reader() -> None:
        while True:
            finished = writer_done.is_set()
            observe()
            reader_ran.set()
            if finished:
                return

    def writer() -> None:
        results["response"] = upload(runtime.client, CURFEW_PDF)
        writer_done.set()

    writing = threading.Thread(target=writer)
    writing.start()
    reading = threading.Thread(target=reader)
    try:
        # Publication is paused with the index generation already staged.
        assert registry.staging.wait(timeout=10)
        assert index.document_ids == ()
        assert registry.get("doc_pinned") is None
        assert len(registry) == 0
        assert runtime.retrieved() == set()
        assert runtime.client.get(f"{DOCUMENTS}/doc_pinned").status_code == 404
        reading.start()
        assert reader_ran.wait(timeout=10)
    finally:
        registry.proceed.set()
        writing.join(timeout=10)
        reading.join(timeout=10)

    assert results["response"].status_code == 201
    assert violations == []
    # After the single publication both are visible, at once.
    assert index.document_ids == ("doc_pinned",)
    assert registry.get("doc_pinned") is not None
    assert runtime.retrieved() == {"doc_pinned"}
    assert runtime.client.get(f"{DOCUMENTS}/doc_pinned").status_code == 200


def test_the_publisher_refuses_stores_that_do_not_share_a_cell() -> None:
    with pytest.raises(ValueError, match="share one PublicationCell"):
        InMemoryDocumentPublisher(
            registry=InMemoryDocumentRegistry(), search_index=InMemoryExactSearchIndex()
        )


def test_the_publisher_refuses_documents_and_chunks_that_disagree(pdftotext, llm) -> None:
    runtime = PinnedRuntime(llm)
    publisher = InMemoryDocumentPublisher(
        registry=runtime.registry, search_index=runtime.stack.search_index
    )
    document = RegisteredDocument("doc_a", "t", "a.pdf", "PDF", "h1")
    with pytest.raises(SystemFailure) as caught:
        publisher.publish([document], [], [], [])
    assert caught.value.component is FailedComponent.DATABASE
    assert len(runtime.registry) == 0


# ===================================================== 7. start-up composition


def test_the_default_app_cannot_index_and_says_so_as_a_system_error() -> None:
    # `create_app` loads no embedding model (service baseline §2.10), so the
    # route exists but registration is a System Failure, not a missing route.
    client = TestClient(
        create_app(settings()), headers=TEST_ADMIN_HEADER, raise_server_exceptions=False
    )

    assert_error(upload(client, CURFEW_PDF), 500, ErrorCode.INTERNAL_ERROR)
    assert_error(client.get(f"{DOCUMENTS}/doc_x"), 404, ErrorCode.DOCUMENT_NOT_FOUND)
    # Input validation still runs first.
    assert_error(upload(client, CURFEW_PDF, title=" "), 400, ErrorCode.INVALID_REQUEST)


def test_the_start_up_corpus_is_part_of_the_knowledge_base(
    pdftotext, embedding, llm, tmp_path: Path
) -> None:
    manifest = write_package(
        tmp_path / "package",
        [record_for("dormitory-guide-2026", "guide.pdf", CURFEW_PDF)],
        {"guide.pdf": CURFEW_PDF},
    )
    resolved = settings(corpus_manifest_path=str(manifest))
    runtime = build_chat_runtime(resolved, llm=llm, embedding=embedding)
    client = serve(runtime, resolved)

    fetched = client.get(f"{DOCUMENTS}/dormitory-guide-2026")
    assert fetched.status_code == 200
    assert fetched.json() == {
        "document_id": "dormitory-guide-2026",
        "title": "dormitory-guide-2026 제목",
        "source_name": "guide.pdf",
        "source_type": "PDF",
    }
    # NFR-D02 across the start-up load and the API: same bytes, new name → 409.
    assert_error(upload(client, CURFEW_PDF, name="copy.pdf"), 409,
                 ErrorCode.DOCUMENT_ALREADY_EXISTS)
    assert upload(client, EXAM_PDF).status_code == 201
    assert len(runtime.stack.search_index.document_ids) == 2


# ========================================================== 8. detection unit


def test_detection_recognises_only_pdf_and_hwp() -> None:
    assert detect_source_type(CURFEW_PDF) == "PDF"
    assert detect_source_type(b"\n\n%PDF-1.7 leading bytes tolerated") == "PDF"
    for content in UNSUPPORTED.values():
        assert detect_source_type(content) is None
    signature = b"HWP Document File".ljust(32, b"\x00")
    ole2 = b"\xd0\xcf\x11\xe0\xa1\xb1\x1a\xe1"
    assert detect_source_type(ole2 + b"\x00" * 120 + signature) == "HWP"
    # Signature off a mini-sector boundary is not a CFB stream start.
    assert detect_source_type(ole2 + b"\x00" * 121 + signature) is None
    # The signature without the OLE2 container is not HWP 5.0.
    assert detect_source_type(b"\x00" * 128 + signature) is None


def test_detection_matches_every_retained_pilot_source() -> None:
    for line in m1_baseline.MANIFEST_PATH.read_text(encoding="utf-8").splitlines():
        if not line.strip():
            continue
        record = json.loads(line)
        path = m1_baseline.CORPUS_DIR / record["local_path"]
        if not path.is_file():
            pytest.skip(f"raw corpus source is not present: {record['local_path']}")
        assert detect_source_type(path.read_bytes()) == record["source_type"]


def test_registry_reservations_are_exclusive_and_invisible() -> None:
    index = InMemoryExactSearchIndex()
    registry = InMemoryDocumentRegistry(index.publication)
    publisher = InMemoryDocumentPublisher(registry=registry, search_index=index)
    chunk = FakeChunk("c-1", "doc_1", "text")
    metadata = {
        "source": SourceRef(source_type="PDF", title="t", source_name="n.pdf", source_uri=None),
        "source_location": PageLocation(page=1, span=CharSpan(0, 4)),
    }

    assert registry.reserve("h1")
    assert not registry.reserve("h1")
    assert len(registry) == 0
    registry.release("h1")
    assert registry.reserve("h1")
    document = RegisteredDocument("doc_1", "t", "n.pdf", "PDF", "h1")
    publisher.publish([document], [chunk], [[1.0, 0.0]], [metadata])
    assert registry.get("doc_1") == document
    assert index.document_ids == ("doc_1",)
    # Published hashes stay taken after the claim is consumed.
    assert not registry.reserve("h1")
    with pytest.raises(SystemFailure) as caught:
        publisher.publish(
            [RegisteredDocument("doc_1", "t", "n.pdf", "PDF", "h2")],
            [FakeChunk("c-2", "doc_1", "text")],
            [[1.0, 0.0]],
            [metadata],
        )
    # The index half refused first (document already indexed); neither store moved.
    assert caught.value.component is FailedComponent.SEARCH_STORE
    assert len(registry) == 1
    assert len(index) == 1


def test_registry_reads_never_see_a_partial_batch() -> None:
    # P2-2: a batch becomes visible in one assignment, so a reader holding the
    # previous generation sees none of it and the next one sees all of it.
    index = InMemoryExactSearchIndex()
    registry = InMemoryDocumentRegistry(index.publication)
    publisher = InMemoryDocumentPublisher(registry=registry, search_index=index)
    documents = [RegisteredDocument(f"doc_{i}", "t", "n.pdf", "PDF", f"h{i}") for i in range(3)]
    chunks = [FakeChunk(f"c-{i}", f"doc_{i}", "text") for i in range(3)]
    metadata = {
        "source": SourceRef(source_type="PDF", title="t", source_name="n.pdf", source_uri=None),
        "source_location": PageLocation(page=1, span=CharSpan(0, 4)),
    }
    before = index.publication.current

    publisher.publish(documents, chunks, [[1.0, float(i)] for i in range(3)], [metadata] * 3)

    after = index.publication.current
    assert before is not after
    assert "document_registry" not in before and "search_index" not in before
    assert len(after["document_registry"].documents) == 3
    assert len(after["search_index"].document_ids) == 3
    assert len(registry) == 3


# ============================================== 9. coupled-cell write paths


def _fake_metadata(page: int = 1) -> dict:
    return {
        "source": SourceRef(source_type="PDF", title="t", source_name="n.pdf", source_uri=None),
        "source_location": PageLocation(page=page, span=CharSpan(0, 4)),
    }


def _observed(runtime: ChatRuntime) -> tuple:
    """Everything a reader can see of the Knowledge Base, for before/after equality."""
    index = runtime.stack.search_index
    evidence = runtime.stack.retrieval.retrieve(QueryContext("midterm exam", NO_CONTEXT)).evidence
    return (
        index.publication.current,
        index.document_ids,
        len(index),
        len(runtime.registry),
        tuple(item.document_id for item in evidence),
    )


@pytest.fixture
def coupled(runtime: ChatRuntime, client: TestClient) -> ChatRuntime:
    """A production runtime whose Knowledge Base already holds one document."""
    assert runtime.stack.search_index.publication.coupled
    assert upload(client, CURFEW_PDF).status_code == 201
    return runtime


def test_a_direct_search_only_write_to_a_coupled_index_is_refused(coupled: ChatRuntime) -> None:
    # Bypass A: `SearchIndexPort.index()` straight on the runtime's index.
    before = _observed(coupled)
    embedding = HashEmbedding()

    with pytest.raises(PartialPublicationError, match="every store"):
        coupled.stack.search_index.index(
            [FakeChunk("c-bypass", "doc_bypass", "midterm exam")],
            embedding.embed_documents(["midterm exam"]),
            [_fake_metadata()],
        )

    after = _observed(coupled)
    assert after == before
    assert after[0] is before[0]  # not even a new generation was published
    assert coupled.registry.get("doc_bypass") is None
    assert "doc_bypass" not in coupled.stack.search_index.document_ids


def test_index_document_on_the_coupled_runtime_is_refused(coupled: ChatRuntime) -> None:
    # Bypass B: the pre-existing public `DocumentIndexingService.index_document`.
    before = _observed(coupled)
    document = SourceDocument(
        document_id="doc_bypass", source_type="PDF", title="t", source_name="e.pdf",
        content=EXAM_PDF,
    )

    with pytest.raises(PartialPublicationError):
        coupled.stack.indexing.index_document(document)

    assert _observed(coupled) == before
    assert coupled.registry.get("doc_bypass") is None


def test_bootstrap_without_the_registry_is_refused_on_a_coupled_index(pdftotext) -> None:
    # Bypass C: coupled (registry attached) and not ready — the state
    # `build_chat_runtime` is in just before its start-up load.
    embedding = HashEmbedding()
    stack = build_stack(settings(), embedding=embedding)
    registry = build_document_registry(stack.search_index)
    before = stack.search_index.publication.current

    class NeverParse:
        def parse(self, document):
            raise AssertionError("bootstrap started work on a coupled index")

    with pytest.raises(ValueError, match="coupled to a document registry"):
        bootstrap_index(
            parser=NeverParse(),
            embedding=embedding,
            search_index=stack.search_index,
            documents=[object()],
        )
    assert embedding.document_calls == 0
    assert stack.search_index.publication.current is before
    assert len(stack.search_index) == 0 and len(registry) == 0
    assert not stack.search_index.is_ready


def test_a_hand_built_split_transaction_is_refused_by_the_coupling_invariant(
    coupled: ChatRuntime,
) -> None:
    # Naming both stores is not enough: a new index generation with the
    # registry's generation left as it was is still a split, and the cell
    # checks the candidate state, not who built it.
    index = coupled.stack.search_index
    registry = coupled.registry
    before = _observed(coupled)

    with pytest.raises(PartialPublicationError, match="disagree on documents"):
        index.publication.transaction(
            lambda current: {
                **index.stage(
                    current,
                    [FakeChunk("c-bypass", "doc_bypass", "midterm exam")],
                    HashEmbedding().embed_documents(["midterm exam"]),
                    [_fake_metadata()],
                ),
                **registry.stage(current, []),
            }
        )
    with pytest.raises(PartialPublicationError, match="disagree on documents"):
        index.publication.transaction(
            lambda current: {
                **index.stage(current, [], [], []),
                **registry.stage(
                    current, [RegisteredDocument("doc_ghost", "t", "g.pdf", "PDF", "h-ghost")]
                ),
            }
        )
    assert _observed(coupled) == before


def test_a_standalone_index_keeps_search_only_writes() -> None:
    # D: without a registry the cell is standalone and `index()` is the write.
    index = InMemoryExactSearchIndex()
    assert not index.publication.coupled
    embedding = HashEmbedding()

    index.index(
        [FakeChunk("c-1", "doc_1", "midterm exam")],
        embedding.embed_documents(["midterm exam"]),
        [_fake_metadata()],
    )
    index.mark_ready()

    results = index.search(embedding.embed_query("midterm exam"), top_k=3)
    assert [item.document_id for item in results] == ["doc_1"]


def test_a_standalone_stack_keeps_index_document_and_bootstrap(pdftotext, llm) -> None:
    # D: `build_stack` alone couples nothing, so the existing indexing entry
    # points keep working exactly as before.
    stack = build_stack(settings(), embedding=HashEmbedding(), llm=llm)
    assert not stack.search_index.publication.coupled
    stack.indexing.index_document(
        SourceDocument(
            document_id="doc_s", source_type="PDF", title="t", source_name="s.pdf",
            content=EXAM_PDF,
        )
    )
    stack.search_index.mark_ready()
    evidence = stack.retrieval.retrieve(QueryContext("midterm exam", NO_CONTEXT)).evidence
    assert [item.document_id for item in evidence] == ["doc_s"]

    fresh = build_stack(settings(), embedding=HashEmbedding(), llm=llm)
    bootstrap_index(
        parser=fresh.parser,
        embedding=fresh.embedding,
        search_index=fresh.search_index,
        documents=[
            SourceDocument(
                document_id="doc_b", source_type="PDF", title="t", source_name="b.pdf",
                content=CURFEW_PDF,
            )
        ],
    )
    assert fresh.search_index.is_ready
    assert fresh.search_index.document_ids == ("doc_b",)


def test_coupling_lifecycle() -> None:
    index = InMemoryExactSearchIndex()
    assert index.publication.stores == frozenset({"search_index"})
    registry = InMemoryDocumentRegistry.coupled_to(index)
    assert index.publication.coupled
    # One registry per cell, for the cell's lifetime; a retry reuses it.
    assert InMemoryDocumentRegistry.coupled_to(index) is registry
    with pytest.raises(ValueError, match="already attached"):
        InMemoryDocumentRegistry(index.publication)

    # A registry never couples onto a cell that has already published: those
    # chunks would be documents it does not know.
    dirty = InMemoryExactSearchIndex()
    dirty.index([FakeChunk("c-1", "doc_1", "t")], [[1.0, 0.0]], [_fake_metadata()])
    with pytest.raises(ValueError, match="not empty"):
        InMemoryDocumentRegistry.coupled_to(dirty)
    assert not dirty.publication.coupled


# ======================================== 10. publication lock ownership (E)


def test_the_cell_exposes_no_publication_outside_a_transaction() -> None:
    cell = InMemoryExactSearchIndex().publication
    # The previous `write_lock` + `publish()` pair let a thread publish while
    # another held the lock. Neither exists any more.
    for name in ("publish", "write_lock", "lock"):
        assert not hasattr(cell, name), name


def test_a_second_writer_waits_for_the_owner_and_builds_on_its_generation() -> None:
    index = InMemoryExactSearchIndex()
    cell = index.publication
    owner_inside = threading.Event()
    owner_may_finish = threading.Event()
    other_started = threading.Event()
    outcome: list[str] = []
    seen_by_other: list[frozenset[str]] = []

    def owner() -> None:
        def build(current):
            owner_inside.set()
            assert owner_may_finish.wait(timeout=10)
            outcome.append("owner-built")
            return index.stage(current, [FakeChunk("c-a", "doc_a", "t")], [[1.0, 0.0]],
                               [_fake_metadata()])
        cell.transaction(build)

    def other() -> None:
        def build(current):
            outcome.append("other-built")
            seen_by_other.append(published_document_ids(current))
            return index.stage(current, [FakeChunk("c-b", "doc_b", "t")], [[0.0, 1.0]],
                               [_fake_metadata()])
        other_started.set()
        cell.transaction(build)

    first = threading.Thread(target=owner)
    first.start()
    assert owner_inside.wait(timeout=10)
    second = threading.Thread(target=other)
    second.start()
    assert other_started.wait(timeout=10)
    # While the owner is inside its transaction, the other writer has not built.
    assert outcome == []
    owner_may_finish.set()
    first.join(timeout=10)
    second.join(timeout=10)

    assert outcome == ["owner-built", "other-built"]
    # Serialized, not interleaved: the second write built on the first one.
    assert seen_by_other == [frozenset({"doc_a"})]
    assert index.document_ids == ("doc_a", "doc_b")


def test_a_nested_transaction_is_refused_instead_of_publishing_mid_write() -> None:
    index = InMemoryExactSearchIndex()
    before = index.publication.current

    def build(current):
        index.index([FakeChunk("c-n", "doc_n", "t")], [[1.0, 0.0]], [_fake_metadata()])
        raise AssertionError("unreachable")

    with pytest.raises(PartialPublicationError, match="nested"):
        index.publication.transaction(build)
    assert index.publication.current is before
