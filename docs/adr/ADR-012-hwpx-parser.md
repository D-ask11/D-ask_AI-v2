# ADR-012 — HWPX Parser

# 1. Status

```
Decision status: Proposed (2026-10-12). 설계 방향은 사용자가 확정했으나 이 본문은 최종 리뷰 후 Accepted로 올린다.
Implementation status: 파서, composite, wiring, 청킹·인용 연결, 테스트, 문서 갱신을 구현했다. 커밋하지 않았다.
                       school-v1 manifest, raw/, held/, 운영 설정은 바꾸지 않았다. 문서를 등록하지 않았다.
```

- 범위: **서빙 프로세스와 사전 검증(`corpus_check`, preflight)이 HWPX 문서를 읽는 방법.** 어떤 코드가 읽는가, 무엇을 신뢰하지 않는가, 인용에서 무엇을 말하고 말하지 않는가.
- 이 ADR은 `corpus-manifest-spec.md`의 어떤 정의도 바꾸지 않는다. `source_type` enum(M3)에는 이미 `HWPX`가 있고, parser 지원 여부는 그 문서의 Non-Goal이다(§10). 멤버십, M-series, `sha256` 의미, `supersedes`는 그대로다.
- **이 ADR은 문서를 corpus에 등록하지 않는다.** `held/raw/9819587/`의 2026학년도 2학기 학점이수 안내 HWPX를 `raw/`로 복사하고 manifest에 한 줄을 넣는 것은 이 ADR이 가능하게 만드는 **별도 변경**이다(§3.9).
- 이 ADR은 [ADR-006](ADR-006-runtime-packaging.md) §3.3의 "HWPX 지원하지 않음"을 **갱신**한다. ADR-006의 결정 이력은 지우지 않는다(ADR-006 §3.3에 이 ADR을 가리키는 주석을 추가했다).
- 평가 경로(Golden v1, P0/C0/S0, Phase 1·2 benchmark, 기존 runner, Pilot corpus)는 대상이 아니다(§3.3, §3.9).

---

# 2. Context

확인된 사실:

- 현재 운영 파서는 `P0CompatibleParser`이며 PDF(`pdftotext`)와 HWP(pyhwp)만 읽는다. HWPX는 `UNSUPPORTED_SOURCE_TYPE`이다(ADR-006 §3.3, `docs/m2-service-baseline.md`). P0는 벤치마크 대조군이며 채택된 운영 파서가 아니다(ADR-002, retrieval-benchmark-plan §5.1).
- 운영 번들 부트스트랩은 all-or-nothing이다. 지원하지 않는 형식의 문서가 서빙 대상에 하나라도 있으면 서비스가 시작되지 않는다(ADR-011 §2). 그래서 manifest에 HWPX를 올리려면 지금은 제외 정책(`UNSUPPORTED_SOURCE_TYPE`)이 필요하다.
- school-v1의 보류 문서 중 `H-HWPX` 1건이 이 때문에 등록되지 않았다(`candidate-survey.md` §8.2, ADR-010 §3.6): 2026학년도 2학기 학점이수 인정기준 및 최소 성취수준 보장 예방지도 안내(`held/raw/9819587/`, 142,834 bytes). 이 문서는 P0 항목(2학기 학점이수·최소 성취수준 안내)에 해당한다.
- 이 문서의 구조(2026-10-12 직접 확인): ZIP 컨테이너, mimetype `application/hwp+zip`, 12개 entry, 본문은 `Contents/section0.xml` 1개(문단 119개, 표 4개, 셀 54개), 이미지 2개는 학교 로고이며 정보를 담지 않는다. 압축률은 약 9:1이다.
- `hp:t` 안에 `hp:titleMark`가 있고 그 뒤 텍스트는 자식 요소의 **tail**에 있다. `Element.text`만 읽으면 "가정통신문" 5자가 빠진다. tail을 처리한 추출(빈 문단 줄 포함 1,979자)은 한컴이 저장한 `Preview/PrvText.txt`(앞부분 726자)와 접두로 정확히 일치했다.
- 이 머신의 LibreOffice 7.3.7.2는 이 HWPX를 열지 못했다(`source file could not be loaded`). `libhwplo`는 HWP5 바이너리용이다.
- HWPX parser 지원을 `corpus-manifest-spec.md`는 정하지 않는다(Non-Goal). 형식 지원은 파서 쪽 결정이다.

---

# 3. Decision

## 3.1 별도의 `HwpxParser`를 표준 라이브러리만으로 구현한다

`src/dask/infrastructure/parsing/hwpx.py`. `zipfile`과 `xml.etree.ElementTree`만 쓴다. **새 의존성이 없다**: `requirements`, `pyproject.toml`, `uv.lock`, 배포 패키징이 바뀌지 않는다. ADR-006 §3.3이 "packaging이 아니라 parser selection/implementation과 그 evidence를 먼저 해결"하라고 한 조건을 이 ADR(선택)과 합성 HWPX 테스트(구현 증거)로 충족한다.

## 3.2 PDF 변환과 공식 PDF 재요청 대신 직접 파서를 선택한 근거

| 선택지 | 판단 | 근거 |
|---|---|---|
| A. HWPX → PDF 변환 후 등록 | 기각 | (1) 등록되는 PDF의 바이트는 공식 게시글 첨부와 달라 `source_url` + `source_attachment_name` + `sha256`으로 재수집·검증할 수 없다(M10). 파생 계보를 적을 manifest 필드도 없다. (2) AGENTS.md §9.5가 변환을 "provenance를 보존하는 명시적 결정" 없이는 금지한다. (3) 이 환경에서 변환 자체가 실패했다. 변환기는 승인되지 않은 새 의존성이다. (4) 변환 충실도는 별도로 검증해야 한다 |
| B. HWPX 직접 파서 | **선택** | 원본 바이트와 `source_type=HWPX`를 그대로 유지한다. M3·M10을 바꾸지 않는다. 의존성이 없다. 추출을 한컴 미리보기와 구조로 검증할 수 있다 |
| C. 학교에 PDF/HWP 요청 | 기각(대체 수단 아님) | 학교가 보낸 파일은 공식 게시글의 첨부가 아니라서 마찬가지로 M10의 재수집 조건을 채우지 못한다. 응답 시점도 통제할 수 없다. 학교가 같은 게시글에 PDF/HWP를 추가하면 그 파일은 별도 문서로 등록할 수 있으며 이 ADR과 충돌하지 않는다 |

## 3.3 `P0CompatibleParser`는 변경하지 않는다. 선택은 `CompositeDocumentParser`가 한다

- `P0CompatibleParser`는 "P0의 관측 가능한 동작의 재현"으로 정의되어 있고, 지원 형식이 `{PDF, HWP}`임이 특성 테스트로 고정되어 있다(`tests_app/test_parsing.py`). HWPX를 넣으면 이름과 동작이 어긋난다. P0는 HWPX를 지원한 적이 없으므로 HWPX 출력은 **P0 재현이 아니라 새 동작**이며, 같은 클래스에 섞지 않는다.
- `src/dask/infrastructure/parsing/composite.py`의 `CompositeDocumentParser`가 `source_type`별 소유 어댑터에 문서를 **그대로** 넘기고 결과와 실패를 **그대로** 돌려준다. 그러므로 PDF/HWP의 파싱 결과는 `P0CompatibleParser`의 결과와 바이트 단위로 같다. 한 형식을 두 어댑터가 주장하면 구성 단계에서 `ValueError`로 거부한다.
- `wiring.build_parser`가 `Composite([P0CompatibleParser(...), HwpxParser(...)])`를 반환한다. `ChatRuntime.parser`는 `DocumentParserPort`다. 런타임, `scripts/deploy/corpus_check.py`, preflight가 모두 이 `build_parser`를 쓴다.
- **preflight.** 새 검사 `HWPX parser`는 운영 파서가 HWPX를 지원하는지 보고하고, `corpus` 검사는 **서빙 대상 문서의 형식을 운영 파서가 모두 읽을 수 있는지** 확인한다. 읽을 수 없는 문서가 있으면 서비스 시작이 아니라 preflight에서 문서 ID와 형식을 대고 실패한다.
- **알려진 영향(평가 기록).** 평가 runner(`scripts/phase2_runner.py` 등)는 `stack.parser`의 클래스 이름을 run 기록에 남긴다. 이 변경 이후의 새 run은 `P0CompatibleParser` 대신 `CompositeDocumentParser`를 기록한다. 기존 결과 파일과 `controls_record`의 하드코딩된 P0 항목은 바뀌지 않는다. PDF/HWP 출력이 같다는 점은 composite와 P0의 실파일 비교 테스트(`tests_app/test_composite_parser.py`)로 고정했다. 새 run을 만들기 전에 이 기록 차이를 프로토콜 소유 문서에서 다뤄야 한다(§5).

  **기존 결과와 새 결과의 구분(2026-10-12 검토에서 확인).** 프로토콜 문서(`phase2-hybrid-benchmark-protocol.md`, `phase2-final-retrieval-benchmark-protocol.md`)는 parser를 `P0CompatibleParser`로 고정해 적는다. 이 ADR은 그 문서, 동결된 manifest·결과 JSON, `scripts/phase2_runner.py`·`phase2_final_runner.py`를 **바꾸지 않는다.** 확인한 사실과 구분 방법은 다음과 같다.

  - 어떤 validator도 parser 클래스 이름을 고정 비교하지 않는다. 기록만 한다. 과거 manifest는 기록된 `source_revision`의 blob으로 검증되므로 이 변경이 과거 결과의 검증을 깨지 않는다.
  - 새 run의 `retrieval.parser`는 `...composite:CompositeDocumentParser`가 되고, 같은 결과 JSON의 `controls.parser.implementation`은 runner에 하드코딩된 `P0CompatibleParser`로 남는다. **한 산출물 안에서 두 기록이 어긋난다.** 새 benchmark run 전에 프로토콜 소유 문서와 runner가 이 어긋남을 다뤄야 한다(이 ADR의 범위 밖).
  - 새 run의 C0 `version`(`git-blob` of `chunking.py`)은 동결 기록(`b8b7ce0…`)과 달라진다. PDF/HWP 청킹 동작은 같고 동결 C0 payload 비교 테스트가 통과하지만, blob 값 자체는 같지 않다.
  - 구분 규칙(제안): `retrieval.parser`가 `P0CompatibleParser`이고 `source_revision`이 ADR-012 병합 커밋보다 앞이면 **동결 Phase 1·2 기준 run**이다. `CompositeDocumentParser`이면 **ADR-012 이후 환경의 run**이며, 프로토콜 개정 없이는 동결 run과 같은 비교표에 섞지 않는다. 새 run용 환경 식별자(예: parser adapter 라벨)는 프로토콜 개정에서 정한다.
  - 현재 pilot(PDF 6, HWP 1)과 school-v1(PDF 9, HWP 5)에는 HWPX 문서가 없으므로 문서 단위의 파싱 결과는 변하지 않는다. 바뀌는 것은 기록과 `version` 값뿐이다.

## 3.4 HWPX Citation의 page는 `null`이다

- 확인한 HWPX 패키지에는 물리 페이지의 번호나 경계를 나타내는 정보가 없다(`pagePr`은 용지 크기 설정이다). 관측되지 않는 페이지는 HWP와 같은 이유로 만들어 넣지 않는다(§24, NFR-AI01). 이 판단도 샘플 하나에 근거한다(§4.2).
- 내부 위치는 기존 `SectionLocation`을 재사용한다: `section = n`, `stream = "Contents/section{n}.xml"`. 새 위치 타입을 만들지 않는다. `assistant_result._page`는 HWPX에 `SectionLocation`을 요구하고 `None`을 돌려준다. 다른 위치 타입이나 PDF의 `PageLocation`이 오면 거부한다. 생성 프롬프트는 HWP처럼 stream을 `위치=`로 보여 준다(쪽 표시 없음).
- `docs/product/api-specification.md` §6.2를 갱신했다(HWPX → `null`). HTML의 location은 여전히 미결정이며 거부한다.

## 3.5 추출 규칙

- **섹션 경계.** `Contents/section{n}.xml`마다 `section` 경계 하나, `identity = n`(0부터), `stream`은 읽은 entry 이름. 번호는 **숫자순**이고(`section10`은 `section9` 뒤) 0부터 빈틈이 없어야 한다. 중간 섹션이 없으면 텍스트가 조용히 사라지므로 거부한다. 숫자가 정규 형태가 아닌 이름(`section00.xml`)도 거부한다.
- **청킹.** 기존 C0를 그대로 쓴다: 800자, overlap 0, 경계 안에서만 자름, `chunk_id` 규칙 동일. `chunking.py`는 HWPX를 `section` 경계로 매핑하고 stream 검증을 형식별로 한다(HWP는 `BodyText/Section{n}`, HWPX는 `Contents/section{n}.xml`). 한 형식의 stream을 다른 형식이 달고 오면 거부한다. 동결된 C0 기록과 pilot의 159 chunk 비교 테스트는 그대로 통과한다.
- **읽기 순서.** 문단(`hp:p`)을 문서 순서로 한 줄씩 낸다. 문단이 다른 문단을 품으면(표 셀, 글상자, 각주) 바깥 문단은 안쪽 문단 앞에서 줄을 끝낸다. 표는 앞뒤 텍스트 사이에서 행 순서·셀 순서로 읽힌다. `hp:t`를 전부 한 리스트로 모으는 방식은 쓰지 않는다. 빈 문단은 줄을 만들지 않는다.
- **인라인 텍스트.** `hp:t`는 혼합 콘텐츠다. 자식 요소의 tail을 읽는다. `tab`, `lineBreak`, `nbSpace`, `fwSpace`, `hyphen`은 공백류 문자로 보존해 단어가 붙지 않게 하고, 그 밖의 자식(`titleMark` 등)은 tail만 기여한다.
- 정규화, 오탈자 교정, 표 재구성은 하지 않는다(P0와 같은 방침).
- 본문 `hp:t` 밖의 텍스트(수식 스크립트, 도형 속성 등)는 읽지 않는다. 글상자·각주 안의 문단은 읽는다.

## 3.6 원본 보존과 보안 검증 정책

**원본 보존.** 파서는 바이트를 **읽기만** 한다. 변환, 재저장, 추출물 저장을 하지 않는다. 등록되는 `sha256`·`size_bytes`는 항상 원본 HWPX 바이트의 값이다(spec 변경 없음). 추출 텍스트는 인덱싱 시점의 파생물이며 어디에도 기록하지 않는다.

**신뢰할 수 없는 입력.** 패키지는 프로세스 밖에서 온다. 비용을 치르기 전에 다음을 검사하며 모두 `PARSER_EXECUTION_FAILED`(detail이 `hwpx:`로 시작하고 위반한 규칙을 이름으로 적는다)다. 시간 초과만 `PARSER_TIMEOUT`이다. 건너뛰고 계속하는 경로는 없다.

| 규칙 | 한도 |
|---|---|
| 패키지 크기 | 100 MiB (`corpus_tools` fetch 상한과 같다) |
| ZIP entry 수 | 1024 |
| 선언된 압축 해제 총량 | 512 MiB |
| 섹션 XML 하나 / 섹션 XML 전체 (실제로 읽은 바이트) | 32 MiB / 64 MiB |
| 압축률 | entry가 1 MiB를 넘으면 100:1 이하 |
| 암호화 entry, 중복 entry 이름 | 거부 |
| 압축 방식 | stored·deflate만 |
| mimetype | `application/hwp+zip` entry 필수(뒤 개행만 허용) |
| XML 인코딩 | UTF-8만. 선언·BOM·바이트가 아니면 거부 |
| DTD·엔티티 선언 | `<!DOCTYPE`, `<!ENTITY`가 있으면 거부(OWPML에는 없다. 라이브러리의 방어에 기대지 않고 클래스 자체를 제거한다) |
| XML 요소 수 / 중첩 깊이 | 2,000,000 / 128 |
| 루트 요소 | `hs:sec` |
| 시간 | `parse_timeout_seconds`(기존 설정). 이벤트 4096개마다, 섹션마다 확인 |

한도는 실제 문서(143 KB, 섹션 83 KB, 압축률 9)보다 훨씬 위의 천장이지 측정된 예산이 아니다. 인프로세스 파싱이라 zlib·expat의 단일 호출은 중간에 끊을 수 없다. 그래서 한도를 호출 **전에** 검사하고, 시간 확인은 호출 사이에서 한다. P0 도구처럼 자식 프로세스로 격리하지는 않는다(§4.2).

## 3.7 업로드 경로는 넓히지 않는다

`dask.knowledge.source_type.detect_source_type`은 PDF·HWP만 알아본다. HWPX 업로드는 이전처럼 415다. HWPX 파서는 manifest의 `source_type`을 쓰는 corpus 부트스트랩을 위한 것이며, Document API가 HWPX를 받는 것은 `api-specification.md` §4.4의 계약 변경이라 이 ADR의 범위가 아니다.

## 3.8 표 평탄화의 한계

표는 재구성하지 않는다. 셀 문단이 행·열 순서로 한 줄씩 나올 뿐 행 제목과 값의 대응(예: 과목 ↔ 예방지도 방법 ↔ 운영 시수 5)은 텍스트에 구조로 남지 않는다. 이는 P0 HWP·PDF의 표 처리와 같은 한계다. 표의 관계를 묻는 질문은 검색과 답변에서 약할 수 있고, 이 파서는 그 품질을 측정하지 않았다(§5).

실제 문서(`held/raw/9819587/`)에서 확인한 구체적 위험: 표 3의 `관계 기술 향상 프로그램` 셀은 `rowSpan=6`으로 여섯 과목 행 전체에 걸친 병합 셀이다. 평탄화된 텍스트에서는 이 문구가 첫 과목(공통국어2) 행에만 나타나고 나머지 다섯 과목 행에는 없다. 모델이 "정서지원 프로그램은 공통국어2에만 적용된다"고 잘못 답할 수 있다. 또한 열 머리글(`예방지도 방법`, `예방지도 운영 시수` 등)과 값(`5`)이 구조 없이 줄로만 이어져 값이 어느 열인지 텍스트만으로는 알 수 없다. 병합 셀을 모든 행에 복제하는 것은 표 재구성이며 이 ADR이 하지 않는 결정이다. **이 문서를 corpus에 등록하기 전에** 표 질문에 대한 답변 품질을 측정하거나(G6) 위험을 수용한다고 기록해야 한다.

## 3.9 이 ADR이 바꾸지 않는 것

Pilot manifest·raw, Golden Dataset, Benchmark Artifact, `scripts/c0_chunker.py`, `scripts/p0_parser.py`, `P0CompatibleParser`, `corpus-manifest-spec.md`와 validator, school-v1의 manifest·raw·held·`index-exclusions.jsonl`·`serving-policy.json`, 운영 설정. 문서 등록 시 따로 할 일: 원본을 `held/`에서 `raw/9819587/`로 **복사**(이동하지 않는다, `archive-plan.md` §0.2), manifest 한 줄 추가, `corpus_tools.py validate`와 `corpus_check`, ADR-010 §3.5의 서빙 수치(9문서/169 chunk 등)와 `archive-plan.md` 해시 갱신, G6(신규 서빙 문서 품질 미측정) 수용 기록. 파서가 먼저 병합되면 `index-exclusions.jsonl`과 D(`serving-policy.json`), 운영 핀은 바뀌지 않는다.

---

# 4. Consequences

## 4.1 얻는 것

- 원본 바이트와 공식 출처를 그대로 둔 채 HWPX를 검색 가능한 문서로 만들 수 있다.
- 새 의존성, 새 외부 도구, 새 배포 단계가 없다.
- PDF/HWP의 파싱·청킹·인용 결과가 바뀌지 않는다는 점을 테스트로 고정했다.
- 런타임, `corpus_check`, preflight가 같은 파서·같은 지원 형식을 쓰고, 읽을 수 없는 서빙 문서는 시작 전에 드러난다.

## 4.2 비용과 알려진 한계

- **샘플이 하나다.** 실제 HWPX 구조는 이 문서 하나에서만 확인했다(섹션 1개, 표 4개, `titleMark`). 머리글·꼬리말·각주·여러 섹션·탭이 있는 다른 문서는 합성 테스트로만 검증했다.
- **인프로세스 파싱.** 한도와 시간 확인으로 막지만 자식 프로세스 격리만큼 강하지 않다. 단일 C 호출은 중간에 끊을 수 없다.
- **표 구조가 평탄화된다**(§3.8).
- **추출 검증의 한계.** 한컴 미리보기는 앞부분만 있어(약 절반) 전체를 대조할 수 없다. 한컴 프로그램으로 본 시각 대조는 이 환경에서 하지 못했다.
- 평가 run 기록의 parser 클래스 이름이 바뀐다(§3.3).
- `Composite`가 모든 번들 문서의 진입점이 된다. 위임만 하므로 추가 실패 경로는 "소유자 없음"뿐이다.

## 4.3 대안으로 검토한 것

- `P0CompatibleParser`에 HWPX를 추가: 이름과 동작이 어긋나고 특성 테스트가 깨진다(§3.3).
- lxml·defusedxml·python-hwpx 같은 외부 파서: 승인되지 않은 의존성이다. 표준 라이브러리로 충분함을 이 구현이 보였다.
- 이미지의 OCR: 이 문서의 이미지는 로고뿐이다. 범위 밖이다.
- 자식 프로세스에서 파싱: 격리는 좋아지지만 새 실행 경로와 직렬화 비용이 생긴다. 한도로 막히는 위험의 크기에 비해 크다고 판단했다. 재검토 조건에 둔다.

---

# 5. Residual Risks & 재평가 조건

잔여 위험:

1. 단일 샘플 기반의 추출 규칙. 다른 학교 문서에서 요소 구조가 다르면 텍스트가 빠질 수 있다. 빠지는 경우는 조용한 누락이므로 문서를 등록할 때마다 §3.5의 규칙과 한컴 미리보기·원문 육안 대조를 해야 한다.
2. 새 서빙 문서의 품질은 측정되지 않았다. 이 문서를 평가할 Golden 문항이 없다(ADR-010 G6).
3. 평가 runner의 parser 기록 차이(§3.3). 새 benchmark run 전에 프로토콜 문서가 composite를 반영해야 한다. 기록 어긋남과 구분 규칙은 §3.3.
4. 인프로세스 파싱의 서비스 거부 여지(§4.2).

다음이면 이 ADR을 다시 연다:

- 다른 HWPX 문서에서 추출 누락·순서 오류가 확인될 때
- 표 구조를 보존해야 하는 질문이 중요해질 때(표 재구성은 P0·C0 비교성과 함께 결정해야 한다)
- Document API가 HWPX 업로드를 받기로 할 때(§3.7)
- 비신뢰 HWPX를 대량으로 받게 되어 자식 프로세스 격리가 필요해질 때
- 한 섹션이 매우 커져 인프로세스 파싱의 시간 한도가 자주 걸릴 때
- ADR-002가 파서를 `Accepted`로 정할 때(P0 외의 어댑터와의 관계를 함께 정리한다)
