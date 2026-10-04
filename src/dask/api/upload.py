"""Bounded multipart parsing for the ADMIN_ONLY Document registration route."""

from __future__ import annotations

from dataclasses import dataclass

from fastapi import Request
from python_multipart.exceptions import MultipartParseError
from starlette.datastructures import UploadFile
from starlette.formparsers import MultiPartException, MultiPartParser

from dask.errors import RequestError

__all__ = ["BoundedDocumentUpload", "UploadTooLarge", "parse_document_upload"]

_INVALID_MULTIPART = "문서 파일과 제목을 multipart/form-data로 보내야 합니다."


class UploadTooLarge(Exception):
    """The actual file-part byte count crossed the configured hard cap."""


class _BoundedMultiPartParser(MultiPartParser):
    def __init__(self, *args, max_file_bytes: int, **kwargs) -> None:
        super().__init__(*args, **kwargs)
        self._max_file_bytes = max_file_bytes
        self._current_file_bytes = 0

    def on_part_begin(self) -> None:
        super().on_part_begin()
        self._current_file_bytes = 0

    def on_part_data(self, data: bytes, start: int, end: int) -> None:
        if self._current_part.file is not None:
            self._current_file_bytes += end - start
            if self._current_file_bytes > self._max_file_bytes:
                for file in self._files_to_close_on_error:
                    file.close()
                raise UploadTooLarge
        super().on_part_data(data, start, end)


@dataclass(frozen=True, slots=True)
class BoundedDocumentUpload:
    file: UploadFile
    title: str


async def parse_document_upload(request: Request) -> BoundedDocumentUpload:
    content_type = request.headers.get("content-type", "")
    if not content_type.lower().startswith("multipart/form-data"):
        raise RequestError(_INVALID_MULTIPART)
    parser = _BoundedMultiPartParser(
        request.headers,
        request.stream(),
        max_files=1,
        max_fields=10,
        max_file_bytes=request.app.state.settings.document_upload_max_bytes,
    )
    try:
        form = await parser.parse()
    except UploadTooLarge:
        raise
    except (MultiPartException, MultipartParseError, KeyError) as exc:
        raise RequestError(_INVALID_MULTIPART) from exc

    file = form.get("file")
    title = form.get("title")
    if not isinstance(file, UploadFile) or not isinstance(title, str):
        raise RequestError(_INVALID_MULTIPART)
    return BoundedDocumentUpload(file=file, title=title)
