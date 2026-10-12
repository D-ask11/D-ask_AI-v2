"""HwpxParser — ADR-012.

Every package here is synthesized in memory. No test reads a school-v1 raw file:
`raw/` is git-ignored, so a test that needed it would pass on one machine and
skip or fail on another, and the first real document must stay byte-untouched.
The XML shapes are the ones observed in that document (`hs:sec` root, `hp:p` /
`hp:run` / `hp:t`, `hp:tbl` > `hp:tr` > `hp:tc` > `hp:subList` > `hp:p`, and a
`hp:titleMark` whose tail carries text).
"""

from __future__ import annotations

import io
import itertools
import math
import struct
import zipfile

import pytest

from dask.errors import FailedComponent, SystemFailure
from dask.infrastructure.parsing import hwpx
from dask.infrastructure.parsing.hwpx import (
    HWPX_MIMETYPE,
    MAX_ENTRIES,
    SECTION_STREAM,
    SUPPORTED_SOURCE_TYPES,
    HwpxParser,
)
from dask.knowledge.document import SourceDocument
from dask.knowledge.parsing import DocumentParseError, ParseFailureCode

HP = "http://www.hancom.co.kr/hwpml/2011/paragraph"
HS = "http://www.hancom.co.kr/hwpml/2011/section"
PROLOGUE = '<?xml version="1.0" encoding="UTF-8" standalone="yes" ?>'


# ---------------------------------------------------------------- builders


def run(*inner: str) -> str:
    return f"<hp:run>{''.join(inner)}</hp:run>"


def t(text: str = "", *children: str) -> str:
    return f"<hp:t>{text}{''.join(children)}</hp:t>"


def para(*runs: str) -> str:
    return f"<hp:p>{''.join(runs)}</hp:p>"


def text_para(text: str) -> str:
    return para(run(t(text)))


def cell(*paragraphs: str) -> str:
    return f"<hp:tc><hp:subList>{''.join(paragraphs)}</hp:subList></hp:tc>"


def table(*rows: tuple[str, ...]) -> str:
    body = "".join(f"<hp:tr>{''.join(row)}</hp:tr>" for row in rows)
    return f"<hp:tbl>{body}</hp:tbl>"


def section_xml(*paragraphs: str) -> str:
    return f'{PROLOGUE}<hs:sec xmlns:hs="{HS}" xmlns:hp="{HP}">{"".join(paragraphs)}</hs:sec>'


def package(
    sections: list[str | bytes] | None = None,
    *,
    mimetype: bytes | None = HWPX_MIMETYPE,
    extra: dict[str, bytes] | None = None,
    names: list[str] | None = None,
) -> bytes:
    """An HWPX package; `names` overrides the section entry names, in zip order."""
    sections = sections if sections is not None else [section_xml(text_para("본문"))]
    names = names or [SECTION_STREAM.format(index=i) for i in range(len(sections))]
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w", zipfile.ZIP_DEFLATED) as archive:
        if mimetype is not None:
            archive.writestr("mimetype", mimetype, compress_type=zipfile.ZIP_STORED)
        archive.writestr("version.xml", "<v/>")
        for name, body in zip(names, sections, strict=True):
            archive.writestr(name, body)
        for name, body in (extra or {}).items():
            archive.writestr(name, body)
    return buffer.getvalue()


def document(content: bytes, *, source_type: str = "HWPX") -> SourceDocument:
    return SourceDocument(
        document_id="curriculum-plan-synthetic",
        source_type=source_type,
        title="합성 문서",
        source_name="synthetic.hwpx",
        content=content,
    )


def parse(content: bytes, **options):
    return HwpxParser(**options).parse(document(content))


def refused(content: bytes, fragment: str, *, code=ParseFailureCode.PARSER_EXECUTION_FAILED):
    with pytest.raises(DocumentParseError) as caught:
        parse(content)
    assert caught.value.code is code
    assert fragment in str(caught.value), str(caught.value)
    return caught.value


def set_central_flag(content: bytes, name: str, bit: int) -> bytes:
    """Set a general-purpose flag bit in `name`'s central-directory header."""
    data = bytearray(content)
    position = data.find(b"PK\x01\x02")
    while position != -1:
        name_length = struct.unpack_from("<H", data, position + 28)[0]
        entry_name = bytes(data[position + 46 : position + 46 + name_length]).decode()
        if entry_name == name:
            flags = struct.unpack_from("<H", data, position + 8)[0]
            struct.pack_into("<H", data, position + 8, flags | bit)
            return bytes(data)
        position = data.find(b"PK\x01\x02", position + 4)
    raise AssertionError(f"no central entry {name}")


# ------------------------------------------------------------- parsing


def test_the_adapter_owns_exactly_hwpx() -> None:
    assert SUPPORTED_SOURCE_TYPES == frozenset({"HWPX"})
    assert HwpxParser().supported_source_types == frozenset({"HWPX"})


def test_a_well_formed_package_parses_into_one_section_boundary() -> None:
    xml = section_xml(text_para("첫 문단"), text_para("둘째 문단"))

    parsed = parse(package([xml]))

    assert parsed.document_id == "curriculum-plan-synthetic"
    assert parsed.source_type == "HWPX"
    assert parsed.text == "첫 문단\n둘째 문단"
    (boundary,) = parsed.boundaries
    assert boundary.boundary_type == "section"
    assert boundary.identity == 0
    assert boundary.stream == "Contents/section0.xml"
    assert boundary.paragraph_count == 2
    assert parsed.text[boundary.char_start : boundary.char_end] == parsed.text


def test_parsing_is_deterministic() -> None:
    content = package([section_xml(text_para("가"), text_para("나"))])
    assert parse(content) == parse(content)


def test_no_normalization_is_applied() -> None:
    parsed = parse(package([section_xml(text_para("  앞뒤  공백  "))]))
    assert parsed.text == "  앞뒤  공백  "


def test_empty_paragraphs_emit_no_line() -> None:
    xml = section_xml(text_para(""), text_para("가"), para(run(t())), text_para("나"))
    parsed = parse(package([xml]))
    assert parsed.text == "가\n나"
    assert parsed.boundaries[0].paragraph_count == 2


def test_a_package_with_no_text_is_an_empty_output_not_a_success() -> None:
    xml = section_xml(text_para(""), para(run()))
    with pytest.raises(DocumentParseError) as caught:
        parse(package([xml]))
    assert caught.value.code is ParseFailureCode.EMPTY_OUTPUT


# ------------------------------------------------------ inline (tail) text


def test_text_after_an_inline_child_is_kept() -> None:
    # The first real document: `Element.text` alone loses "가정통신문".
    xml = section_xml(para(run(t("", "<hp:titleMark/>가정통신문"))))
    assert parse(package([xml])).text == "가정통신문"


def test_text_around_several_inline_children_is_kept_in_order() -> None:
    xml = section_xml(
        para(run(t("앞", "<hp:markpenBegin/>중간", "<hp:markpenEnd/>뒤")))
    )
    assert parse(package([xml])).text == "앞중간뒤"


def test_tabs_line_breaks_and_non_breaking_spaces_stay_whitespace() -> None:
    xml = section_xml(
        para(run(t("가", "<hp:tab/>나", "<hp:lineBreak/>다", "<hp:nbSpace/>라", "<hp:fwSpace/>마")))
    )
    assert parse(package([xml])).text == "가\t나\n다 라 마"


def test_several_runs_and_text_elements_join_in_order() -> None:
    xml = section_xml(para(run(t("가"), t("나")), run(t("다"))))
    assert parse(package([xml])).text == "가나다"


# -------------------------------------------------------- reading order


def test_a_table_is_read_row_by_row_between_the_text_around_it() -> None:
    grid = table(
        (cell(text_para("구분")), cell(text_para("단계")), cell(text_para("주요 활동"))),
        (cell(text_para("학기 초")), cell(text_para("미도달"), text_para("예상")), cell(text_para("파악"))),
    )
    xml = section_xml(
        text_para("표 앞"),
        para(run(t("머리말"), grid, t("꼬리말"))),
        text_para("표 뒤"),
    )

    parsed = parse(package([xml]))

    # The paragraph holding the table ends its line before the first cell, and
    # the text after the table opens a new line — nothing is glued to a cell.
    assert parsed.text.split("\n") == [
        "표 앞", "머리말", "구분", "단계", "주요 활동",
        "학기 초", "미도달", "예상", "파악", "꼬리말", "표 뒤",
    ]


def test_a_nested_table_keeps_document_order() -> None:
    inner = table((cell(text_para("안쪽 1")), cell(text_para("안쪽 2"))))
    outer = table((cell(text_para("바깥 1")), cell(para(run(inner)), text_para("바깥 1-끝"))), (cell(text_para("바깥 2")),))
    xml = section_xml(para(run(outer)))
    assert parse(package([xml])).text.split("\n") == [
        "바깥 1", "안쪽 1", "안쪽 2", "바깥 1-끝", "바깥 2",
    ]


def test_a_table_is_not_reordered_into_one_flat_list_of_texts() -> None:
    # A cell paragraph that precedes the table's trailing text in the XML must
    # precede it in the output, whatever tag it is wrapped in.
    grid = table((cell(text_para("셀")),))
    xml = section_xml(para(run(grid, t("뒤"))), text_para("다음"))
    assert parse(package([xml])).text.split("\n") == ["셀", "뒤", "다음"]


# ----------------------------------------------------------- sections


def test_sections_are_numeric_and_not_lexical_and_each_is_a_boundary() -> None:
    count = 12  # section10 and section11 sort before section2 lexically
    sections = [section_xml(text_para(f"S{i}")) for i in range(count)]
    names = [SECTION_STREAM.format(index=i) for i in range(count)]
    shuffled = list(reversed(range(count)))

    parsed = parse(
        package([sections[i] for i in shuffled], names=[names[i] for i in shuffled])
    )

    assert parsed.text.split("\n") == [f"S{i}" for i in range(count)]
    assert [b.identity for b in parsed.boundaries] == list(range(count))
    assert [b.stream for b in parsed.boundaries] == names
    for boundary in parsed.boundaries:
        body = parsed.text[boundary.char_start : boundary.char_end]
        assert body == f"S{boundary.identity}"


def test_a_missing_middle_section_is_refused_not_silently_dropped() -> None:
    sections = [section_xml(text_para("가")), section_xml(text_para("다"))]
    refused(
        package(sections, names=["Contents/section0.xml", "Contents/section2.xml"]),
        "not contiguous",
    )


def test_a_package_without_section_zero_is_refused() -> None:
    refused(
        package([section_xml(text_para("가"))], names=["Contents/section1.xml"]),
        "not contiguous",
    )


def test_a_non_canonical_section_name_is_refused() -> None:
    refused(
        package([section_xml(text_para("가"))], names=["Contents/section00.xml"]),
        "non-canonical section name",
    )


def test_a_section_name_with_a_trailing_newline_is_not_a_section() -> None:
    # `$` would match before a trailing newline; the boundary stream is built from
    # the index, so such a name must not be accepted as `section0.xml`.
    refused(
        package([section_xml(text_para("가"))], names=["Contents/section0.xml\n"]),
        "no Contents/section{n}.xml",
    )


def test_a_package_without_any_section_is_refused() -> None:
    refused(package([], names=[]), "no Contents/section{n}.xml")


def test_entries_that_are_not_sections_are_not_read_as_text() -> None:
    parsed = parse(
        package(
            [section_xml(text_para("본문"))],
            extra={"Contents/header.xml": section_xml(text_para("머리글")).encode()},
        )
    )
    assert parsed.text == "본문"


# ------------------------------------------------------ package integrity


def test_bytes_that_are_not_a_zip_are_refused() -> None:
    refused(b"not a zip at all", "not a readable ZIP package")


def test_an_ole2_hwp_file_labelled_hwpx_is_refused() -> None:
    refused(b"\xd0\xcf\x11\xe0\xa1\xb1\x1a\xe1" + b"\x00" * 512, "not a readable ZIP package")


def test_a_truncated_package_is_refused() -> None:
    content = package()
    refused(content[: len(content) // 2], "not a readable ZIP package")


def test_a_corrupted_section_entry_is_refused() -> None:
    content = bytearray(package([section_xml(text_para("가나다라마바사" * 40))]))
    # Flip a byte inside the section's deflate stream, past the local header.
    position = bytes(content).find(b"Contents/section0.xml") + len("Contents/section0.xml") + 4
    content[position] ^= 0xFF
    with pytest.raises(DocumentParseError) as caught:
        parse(bytes(content))
    assert caught.value.code is ParseFailureCode.PARSER_EXECUTION_FAILED
    assert "hwpx:" in str(caught.value)


def test_a_wrong_mimetype_is_refused() -> None:
    refused(package(mimetype=b"application/vnd.oasis.opendocument.text"), "mimetype is not")


def test_a_missing_mimetype_is_refused() -> None:
    refused(package(mimetype=None), "missing 'mimetype'")


def test_a_trailing_newline_after_the_mimetype_is_tolerated() -> None:
    assert parse(package(mimetype=HWPX_MIMETYPE + b"\n")).text == "본문"


# ----------------------------------------------------------- ZIP bombs


def test_too_many_entries_are_refused() -> None:
    extra = {f"BinData/e{i}.bin": b"x" for i in range(MAX_ENTRIES + 1)}
    refused(package(extra=extra), "entries exceed the limit")


def test_a_high_compression_ratio_is_refused_before_it_is_decompressed() -> None:
    # 2 MiB of zeros deflates to ~2 KiB: a ratio far above the limit.
    refused(package(extra={"BinData/bomb.bin": bytes(2 * 1024 * 1024)}), "compression ratio")


def test_a_small_highly_compressible_entry_is_not_a_bomb() -> None:
    assert parse(package(extra={"BinData/pad.bin": bytes(64 * 1024)})).text == "본문"


def test_an_oversized_section_is_refused(monkeypatch) -> None:
    monkeypatch.setattr(hwpx, "MAX_SECTION_BYTES", 200)
    xml = section_xml(text_para("가" * 300))
    refused(package([xml]), "declares")


def test_the_total_section_size_is_bounded(monkeypatch) -> None:
    xml = section_xml(text_para("가" * 50))
    size = len(xml.encode())
    monkeypatch.setattr(hwpx, "MAX_TOTAL_SECTION_BYTES", size + 10)
    refused(package([xml, xml]), "in total")


def test_the_declared_total_uncompressed_size_is_bounded(monkeypatch) -> None:
    monkeypatch.setattr(hwpx, "MAX_TOTAL_UNCOMPRESSED_BYTES", 100)
    refused(package(), "declared uncompressed size")


def test_an_oversized_package_is_refused(monkeypatch) -> None:
    monkeypatch.setattr(hwpx, "MAX_PACKAGE_BYTES", 100)
    refused(package(), "package exceeds")


def test_an_encrypted_entry_is_refused() -> None:
    content = set_central_flag(package(), "Contents/section0.xml", 0x1)
    refused(content, "encrypted entry")


def test_duplicate_entry_names_are_refused() -> None:
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w") as archive:
        archive.writestr("mimetype", HWPX_MIMETYPE)
        archive.writestr("Contents/section0.xml", section_xml(text_para("첫째")))
        with pytest.warns(UserWarning, match="Duplicate name"):
            archive.writestr("Contents/section0.xml", section_xml(text_para("둘째")))
    refused(buffer.getvalue(), "duplicate entry name")


def test_an_unsupported_compression_method_is_refused() -> None:
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w") as archive:
        archive.writestr("mimetype", HWPX_MIMETYPE)
        archive.writestr(
            "Contents/section0.xml", section_xml(text_para("가")), compress_type=zipfile.ZIP_BZIP2
        )
    refused(buffer.getvalue(), "unsupported compression method")


# --------------------------------------------------------------- XML


def test_malformed_xml_is_refused() -> None:
    refused(package([f'{PROLOGUE}<hs:sec xmlns:hs="{HS}" xmlns:hp="{HP}"><hp:p>']), "not well-formed")


def test_an_empty_section_file_is_refused() -> None:
    refused(package([b""]), "not well-formed")


def test_a_wrong_root_element_is_refused() -> None:
    xml = f'{PROLOGUE}<hp:p xmlns:hp="{HP}"><hp:run><hp:t>x</hp:t></hp:run></hp:p>'
    refused(package([xml]), "not hs:sec")


def test_a_document_type_declaration_is_refused() -> None:
    xml = f'<!DOCTYPE hs:sec [<!ENTITY a "x">]><hs:sec xmlns:hs="{HS}" xmlns:hp="{HP}"/>'
    refused(package([xml]), "<!DOCTYPE")


def test_an_entity_declaration_is_refused() -> None:
    # A billion-laughs shape. It is refused on the marker, not expanded.
    xml = (
        f'{PROLOGUE}<!ENTITY lol "lol"><hs:sec xmlns:hs="{HS}" xmlns:hp="{HP}">'
        f"{text_para('&lol;')}</hs:sec>"
    )
    refused(package([xml]), "<!ENTITY")


def test_a_non_utf8_declaration_is_refused() -> None:
    xml = f'<?xml version="1.0" encoding="EUC-KR"?><hs:sec xmlns:hs="{HS}" xmlns:hp="{HP}"/>'
    refused(package([xml]), "declares encoding 'EUC-KR'")


def test_utf16_xml_is_refused() -> None:
    xml = section_xml(text_para("가")).encode("utf-16")
    refused(package([xml]), "not UTF-8")


def test_invalid_utf8_bytes_are_refused() -> None:
    xml = section_xml(text_para("x")).encode() + b"\xff\xfe\xfa"
    with pytest.raises(DocumentParseError) as caught:
        parse(package([xml]))
    assert caught.value.code is ParseFailureCode.PARSER_EXECUTION_FAILED


def test_excessive_nesting_is_refused(monkeypatch) -> None:
    monkeypatch.setattr(hwpx, "MAX_XML_DEPTH", 10)
    deep = "<hp:p><hp:run>" * 8 + t("x") + "</hp:run></hp:p>" * 8
    refused(package([section_xml(deep)]), "nests deeper")


def test_too_many_elements_are_refused(monkeypatch) -> None:
    monkeypatch.setattr(hwpx, "MAX_XML_ELEMENTS", 20)
    refused(package([section_xml(*[text_para("x")] * 10)]), "more than 20 elements")


# ------------------------------------------------------ failure boundary


def test_a_foreign_source_type_is_an_unsupported_source_type() -> None:
    with pytest.raises(DocumentParseError) as caught:
        HwpxParser().parse(document(package(), source_type="HWP"))
    assert caught.value.code is ParseFailureCode.UNSUPPORTED_SOURCE_TYPE


def test_every_failure_is_a_parser_system_failure() -> None:
    with pytest.raises(DocumentParseError) as caught:
        parse(b"garbage")
    # §31: a parse failure is attributed to the parser, never to the evidence.
    assert isinstance(caught.value, SystemFailure)
    assert caught.value.component is FailedComponent.PARSER


def test_an_exceeded_deadline_is_a_timeout(monkeypatch) -> None:
    clock = iter(range(0, 10_000, 1_000))

    class Clock:
        @staticmethod
        def monotonic() -> float:
            return float(next(clock))

    monkeypatch.setattr(hwpx, "time", Clock)
    with pytest.raises(DocumentParseError) as caught:
        parse(package(), timeout_seconds=5)
    assert caught.value.code is ParseFailureCode.PARSER_TIMEOUT


def test_the_deadline_is_also_checked_while_a_section_is_being_parsed(monkeypatch) -> None:
    # The per-section check passes; only the check inside the XML event loop can fire.
    ticks = itertools.chain([0.0, 0.0], itertools.repeat(100.0))

    class Clock:
        @staticmethod
        def monotonic() -> float:
            return next(ticks)

    monkeypatch.setattr(hwpx, "time", Clock)
    monkeypatch.setattr(hwpx, "_DEADLINE_STRIDE", 1)
    with pytest.raises(DocumentParseError) as caught:
        parse(package(), timeout_seconds=5)
    assert caught.value.code is ParseFailureCode.PARSER_TIMEOUT


@pytest.mark.parametrize("bad", [0, -1, math.inf, math.nan, True, None, "5"])
def test_the_timeout_must_be_a_finite_positive_number(bad) -> None:
    with pytest.raises(ValueError, match="timeout_seconds"):
        HwpxParser(timeout_seconds=bad)
