# ADR-013 — TXT Source Type and Parser

# 1. Status

```
Decision status: Proposed (2026-10-12; 2026-10-13 갱신). 2026-10-13 프로젝트 최종 설계 책임자가 §10의 일곱 방향을 채택했다.
                 이 문서를 Accepted로 바꾸는 일은 이 구현의 리뷰와 병합에 맞춰 별도로 한다(여기서 바꾸지 않았다).
Implementation status: `TXT` enum 값(spec M3, `corpus_tools`, 런타임 validator), `TxtParser`, composite 연결, 청킹·인용 연결, preflight 검사, 테스트를 구현했다.
                       학교알리미 직접 파일 다운로드의 검증(§7)을 리뷰하고 보강했다.
                       `dormitory-life-2026` 한 건이 이 형식으로 manifest에 등록되어 있으나 `POLICY_HOLD`로 **서빙하지 않는다**(§8).
                       운영에는 적용하지 않았다.
```

- 범위: **corpus의 `source_type`에 `TXT`를 더하고, 서빙 프로세스와 사전 검증(`corpus_check`, preflight)이 그 문서를 읽는 방법.** 어떤 코드가 읽는가, 무엇을 신뢰하지 않는가, 인용에서 무엇을 말하고 말하지 않는가.
- 이 ADR은 `corpus-manifest-spec.md`의 `source_type` enum과 M3에 `TXT`를 더한다(§3.1). 멤버십, 나머지 M-series, `supersedes`, `sha256` 의미는 바꾸지 않는다.
- [ADR-012](ADR-012-hwpx-parser.md)와 같은 방식을 따른다: 새 어댑터를 `CompositeDocumentParser`에 더하고 `P0CompatibleParser`는 바꾸지 않는다.
- **업로드 경로는 넓히지 않는다**(§3.8). **평가 경로(Golden v1, P0/C0/S0, Phase 1·2 benchmark, `pilot-v0.1`)는 대상이 아니다**(§3.8).
- **Updated 2026-12-09 (M7 HTML 본문 수집: 첨부가 있는 게시글의 본문).** 프로젝트 설계 책임자의 승인으로 `TXT`의 적용 범위를 "첨부파일이 없는 게시글의 본문"에서 "**공식 게시글의 본문 snapshot**(게시글의 첨부 유무와 무관)"으로 넓혔다. `source_attachment_name: null`은 이제 "이 record의 source가 첨부가 아니라 게시글 본문이다"를 뜻하며 게시글에 첨부가 없다는 뜻이 아니다. 본문 snapshot은 첨부의 내용을 포함하지 않고, 같은 게시글의 첨부는 각자의 PDF·HWP·HWPX record로 따로 등록한다. 근거: 학교 게시글은 대부분 첨부가 있고, 본문에만 있는 정보(일정·대상·방법)를 "첨부가 있다"는 이유로 코퍼스에서 빼면 확보할 수 있는 데이터가 줄어든다. 바뀐 정본은 `corpus-manifest-spec.md` §4.1(`source_type` TXT 설명, `source_attachment_name`, `raw/` 보존 문단)과 M10의 문구다. **규칙의 형태("`null`은 `TXT`일 때만, 빈 문자열은 오류")는 그대로라 두 validator·`TxtParser`·청킹·인용·업로드 코드는 바뀌지 않는다.** 수집 도구는 `scripts/dsmhs_posts.py`(`EXPORT_POSTS_WITH_ATTACHMENTS = True`). 알려진 영향: 같은 게시글의 본문 TXT와 첨부 record에 비슷한 내용이 있으면 검색 결과에 중복으로 나올 수 있다(retrieval·reranker는 바꾸지 않았다, `evaluation/crawl/html-posts.md`). 같은 표현을 담은 `AGENTS.md` §4, `Claude.md`, `api-specification.md` §6.1의 `source_name` 설명, 두 validator·`TxtParser`·`bootstrap._source_name`의 주석도 같은 의미로 맞췄다(동작·오류 문구 변경 없음). 이 갱신은 Status를 Accepted로 바꾸지 않는다.
- **Updated 2026-12-15 (M7 정적 웹페이지: `TXT`의 대상을 공식 정적 웹페이지 본문까지).** 프로젝트 소유자가 방법 (a)를 선택했다: `TXT`는 "공식 게시글의 본문 snapshot"에 더해 "**공식 정적 웹페이지의 본문 snapshot**"에 쓴다(§10.10). HTML 전용 인덱싱 파서는 도입하지 않고, 원본 HTML과 정규화한 TXT를 모두 보존한다(HTML은 corpus `raw/` 밖, manifest 밖). OCR은 이 결정의 범위 밖이다. **규칙의 형태는 그대로다**("`null`은 `TXT`일 때만, 빈 문자열은 오류"), 그래서 두 validator의 판정 로직·`TxtParser`·청킹·인용·업로드 코드는 바뀌지 않았다. 바뀐 것은 정본 문구(`corpus-manifest-spec.md` §4.1 `source_type`·"정적 웹페이지 snapshot"·`source_url`·`source_attachment_name`·`raw/` 보존 문단·§8.3·M10), `AGENTS.md` §4·§6, `Claude.md`, `api-specification.md` §6.1, 두 validator의 오류 문구(`TXT post-body snapshot` → `TXT page-body snapshot (post or static page)`)와 주석, 그 문구를 검사하는 시험이다. 수집·승인·내보내기 도구는 `scripts/dsmhs_site.py`(`approve`·`export`). **실제 수집한 18개 정적 페이지는 이용 조건이 확인되지 않아 격리 상태이며, 이 갱신은 그것들의 승인·내보내기·인덱싱을 허용하지 않는다**(§10.10 (6)). 이 갱신은 Status를 Accepted로 바꾸지 않는다.

---

# 2. Context

확인된 사실(2026-10-12):

- school-v1의 `dormitory-life-2026`(2026학년도 우정관 생활 안내)은 로그인이 필요한 기숙사 게시판의 **본문만 있는 게시글**이다. 첨부가 없다. 처음 확보한 사본은 웹페이지를 `Microsoft Print To PDF`로 인쇄한 PDF였고, 글꼴이 0개라 텍스트 레이어가 없다. 운영 파서가 `EMPTY_OUTPUT`을 내서 `UNPARSEABLE_SCAN`으로 서빙에서 제외했다(ADR-011).
- 같은 게시글의 본문을 UTF-8 텍스트로 복사한 파일(17,534 bytes)이 있다. 이 TXT를 인쇄 PDF 7쪽과 항목별로 대조했다(§6). 차이는 조회수(PDF 466, TXT 469, 복사 시점의 차이)뿐이다.
- (이 ADR 이전) corpus의 `source_type` enum은 `PDF | HTML | HWP | HWPX`였다(spec M3). 운영 파서는 PDF·HWP(`P0CompatibleParser`)와 HWPX(ADR-012)만 읽는다. `HTML`은 enum에 있지만 파서가 없다.
- `AGENTS.md` §4는 새 형식이 필요하면 "canonical schema와 M3를 함께 갱신하고, 형식을 잘못 표기하지 않는다"고 한다.

---

# 3. Decision

## 3.1 `TXT`를 `source_type` enum에 더한다

`corpus-manifest-spec.md` §4.1과 M3의 enum이 `PDF | HTML | HWP | HWPX | TXT`가 된다. `scripts/corpus_tools.py`의 `TYPES`와 `src/dask/composition_root/corpus_package.py`의 `_TYPES`가 같은 값을 가진다(두 validator의 동치 시험이 고정한다).

`TXT`는 원본 bytes가 실제로 UTF-8 평문일 때만 쓴다. `HTML`로 표기하지 않는다: 바이트가 HTML이 아니고, 표기를 틀리게 하는 것은 HWP를 HWPX로 적는 것과 같은 잘못이다.

## 3.2 PDF·HTML 변환 대신 직접 파서를 선택한 근거

| 선택지 | 판단 | 근거 |
|---|---|---|
| A. TXT를 enum에 더하고 직접 파서 | **선택** | 원본 바이트와 `source_type`이 사실 그대로다. 변환이 없어 파생 계보가 필요 없다. 의존성이 없다 |
| B. TXT → PDF로 만들어 등록 | 기각 | 만들어 낸 PDF에는 실제 페이지가 없다. 존재하지 않는 `page`를 인용에 쓰게 된다(§24). 공식 게시글에서 재수집할 수도 없다 |
| C. TXT를 `HTML`로 표기 | 기각 | 오표기다. 게다가 `HTML`을 읽는 파서가 없어 서빙할 수 없다 |
| D. 인쇄 PDF를 OCR | 기각 | OCR은 범위 밖으로 기록되어 있고(`candidate-survey.md` §8.2, ADR-012 §4.3), 표를 다시 틀리게 읽을 수 있다. 사용자가 텍스트 본문을 직접 확보했다 |

## 3.3 `TxtParser`, 그리고 `P0CompatibleParser`는 바꾸지 않는다

`src/dask/infrastructure/parsing/txt.py`. 표준 라이브러리만 쓴다. `wiring.build_parser`가 `Composite([P0CompatibleParser(...), HwpxParser(...), TxtParser()])`를 반환한다. PDF·HWP·HWPX의 결과는 이 변경으로 바뀌지 않는다(composite는 소유 어댑터에 그대로 넘긴다). `scripts/deploy/preflight.py`에 `TXT parser` 검사를 더했다. `corpus` 검사는 서빙 대상 문서의 형식을 운영 파서가 모두 읽는지 이미 확인한다.

**추출 규칙.**

- 텍스트 = 비어 있지 않은 줄들을 **그대로** `\n`으로 이은 것. 공백만 있는 줄은 버린다. 웹 페이지를 텍스트로 복사하면 문단마다 빈 줄(또는 공백 한 칸 줄)이 생긴다. 텍스트가 아니고, 남기면 C0의 800자 예산을 낭비한다. 그 밖의 정규화는 없다. 줄 끝은 `\r\n`·`\r`·`\n`을 `\n`으로 통일한다. form feed·vertical tab·유니코드 줄 구분자는 줄 끝이 아니라 텍스트의 문자다.
- 경계 = 전체 텍스트를 덮는 **`section` 하나**(identity 0, `stream="text"`, `paragraph_count`=남은 줄 수).

## 3.4 TXT Citation의 page는 `null`이다

평문은 페이지를 저장하지 않으므로 존재하지 않는 `page`를 만들지 않는다. 내부 표현은 `SectionLocation(section=0, stream="text", span=...)`이고, 외부 citation의 `location`은 `null`이다(HWP·HWPX와 같다). 인용이 말하는 것은 `title`, `source_name`, `source_type=TXT`, `source_uri`(공식 게시글 URL), `excerpt`다.

- 프롬프트의 근거 블록은 TXT에 위치 라벨을 붙이지 않는다. `text`라는 stream은 독자에게 아무것도 말하지 않는다. PDF의 `N쪽`, HWP·HWPX의 stream 라벨은 그대로다.
- `assistant_result._page`는 TXT에 `SectionLocation`을 요구한다. 다른 위치 클래스는 거부한다(잘못된 쌍이 미결정 형식 가드를 우회하지 못하게 하는 기존 규칙).
- **장·절 인용은 하지 않는다.** 문서의 장 제목(Ⅰ~Ⅸ)을 citation 필드로 내보내려면 외부 API의 citation 스키마(`api-specification.md` §6)를 바꿔야 한다. 이 ADR은 그 계약을 바꾸지 않는다. 장 제목은 `excerpt`에 그 청크가 담은 만큼만 보인다.

## 3.5 경계는 하나다. 장 제목으로 나누지 않는다

경계는 원본 도구가 구분한 것이어야 한다(`dask.knowledge.parsing`). 평문은 아무것도 구분하지 않는다. 제목처럼 보이는 줄에서 나누는 것은 파서가 만든 경계다.

**실험으로 확인했다.** 장 제목(`Ⅰ.`~`Ⅸ.`) 줄에서 나눈 경계를 임시 하니스에서만 시험했다(저장소에 두지 않았다). 같은 질문 7개, 같은 검색 설정에서 정답 문구가 검색된 청크 안에 든 질문 수는 다음과 같다.

| 검색 모드 | 경계 1개(채택) | 장 단위 경계(시험) |
|---|---|---|
| DENSE | 5/7 | 4/7 |
| HYBRID | 4/7 | 5/7 |

일관된 개선이 아니다. 고정 800자 슬라이싱이 사실을 가르는 한계는 경계를 장에 맞춰도 남는다. 일관된 이득 없이 파서가 구조를 추측하게 하지 않는다.

## 3.6 표는 복원하지 않는다. 평탄화된 표의 위험을 기록한다

웹 표를 복사한 텍스트는 셀마다 한 줄이다. 이 파서는 행·열·병합 셀을 되살리지 않는다(HWPX §3.8과 같다). **TXT 쪽의 위험은 HWPX보다 크다**: 병합된 셀(rowspan)의 값이 **병합 구간의 첫 행 뒤에 한 번만** 나온다. `dormitory-life-2026`의 벌점 표(Ⅷ.1)에서 `공동생활 방해`의 점수가 이렇다.

```
기숙사 기본예절 위반 …            ← 1점 구간의 첫 항목
1점                              ← 이 점수가 아래 항목 6개에도 적용된다
다른 호실 출입(소등시간 이전) … 신청기간 이후 잔류·외박 사항 변경 시    ← 모두 1점
부착된 게시물을 훼손하거나 낙서 등을 한 경우                           ← 3점 구간의 첫 항목
3점                              ← 아래 항목 2개에도 적용된다
```

텍스트만 보면 `1점`이 첫 항목 하나의 점수로, `3점`이 그 위의 항목 여럿의 점수로 읽힌다.

원본 PDF 인쇄본의 표 구조로 확인한 병합 구간은 다음과 같다. 점수는 구간의 **모든** 항목에 적용된다.

| 벌점 표의 분류 | 병합 점수 | 구간의 항목 수 |
|---|---|---|
| 공동생활 방해 | 1점 | 7 (기본예절 위반 … 신청기간 이후 잔류·외박 사항 변경 시) |
| 공동생활 방해 | 3점 | 3 (게시물 훼손·낙서, 소등 후 다른 호실 출입·취침, 사용제한시간 전자기기) |
| 복장·위생 불량 | 1~2점 | 2 (호실 정리정돈 불량, 침·쓰레기) |
| 이성교제 | 3~5점 | 2 (단둘이 있는 경우, 과도한 스킨십). 세 번째 항목은 `명령 퇴사` |
| 위험행동 | 10점 | 2 (출입금지·이성 구역 출입, 외부인 동반). 절도는 15점 |
| 기물파손 | 3~10점 | 3 |
| 기타 | 1~10점 | 2 |
| 다벌점 교육 | 내용 한 칸 | `1OUT`·`2OUT`·`3OUT` 세 행이 같은 내용을 공유 |

항목마다 점수가 따로 있는 행(지각, 노트북 게임, 무단이탈, 반입금지물품 등)은 평탄화돼도 점수가 그 항목 바로 뒤에 온다. **이 ADR은 원문을 고치지 않는다**(원본은 공식 게시글 본문의 사본이다). 이 위험은 §5의 재평가 조건에 둔다.

## 3.7 신뢰하지 않는 입력과 실패

파일은 프로세스 밖에서 온다. 읽기 전에 검사한다: 크기(1 MiB 이하), UTF-8 유효성, NUL 바이트 없음. **UTF-8 BOM은 거부한다**(조용히 벗기면 파싱된 텍스트가 등록된 bytes와 흔적 없이 달라진다). 모든 실패는 `PARSER_EXECUTION_FAILED`이고 detail이 `txt:`로 시작하며 어긴 규칙을 말한다. 줄이 하나도 남지 않으면 `EMPTY_OUTPUT`이다. 아무것도 조용히 고치거나 건너뛰지 않는다.

## 3.8 이 ADR이 바꾸지 않는 것

- **업로드(`api-specification.md` §4.4).** `detect_source_type`은 여전히 PDF·HWP만 알아본다. TXT는 corpus 부트스트랩의 `source_type`(manifest)으로만 들어온다. 업로드 계약의 변경은 별도 결정이다.
- **C0 청킹(800/0).** TXT는 같은 슬라이싱을 쓴다. 한 문서의 TXT 청크는 ordinal만 다르다(경계가 하나다). 청커는 TXT가 정확히 section 0 하나만 갖도록 요구한다. 동결 C0 payload 시험은 그대로 통과한다.
- **검색.** 문서당 대표 청크 하나라는 기존 동작(ADR-009 §2)을 바꾸지 않는다. §4.2가 그 영향을 적는다.
- **평가 경로.** `pilot-v0.1`, Golden v1, Benchmark Artifact, runner는 TXT를 알지 못한다. 알려진 영향은 ADR-012 §3.3과 같다: `chunking.py`의 git blob(C0 `version` 기록)이 다시 달라진다. PDF·HWP·HWPX 청킹 동작은 같다.
- `source_type`이 TXT인 문서가 corpus에서 서빙되려면 ADR-011의 서빙 정책을 그대로 거친다.
- **TXT는 corpus 파서에서만 지원한다.** 사용자 업로드 API(`api-specification.md` §4.4)에는 추가하지 않는다. 업로드는 바이트의 서명으로 형식을 정하는데(`detect_source_type`) 평문에는 서명이 없어, 임의의 텍스트 파일을 TXT로 받아들이는 길이 열린다. 시험이 이를 고정한다(어떤 평문도 `None`).

---

# 4. Consequences

## 4.1 얻는 것

- 텍스트 레이어가 없는 인쇄본 대신 **공식 게시글 본문 그대로**를 근거로 검색·인용할 수 있다. 원본 바이트와 `source_type`이 사실과 맞는다.
- 새 의존성이 없다. PDF·HWP·HWPX 경로는 바뀌지 않는다.

## 4.2 비용과 알려진 한계

- **검색은 문서당 청크 하나만 올린다.** 7,598자 문서(청크 10개)는 질문마다 최고 점수 청크 하나로만 대표된다. 사실이 청크 경계 너머에 있으면 검색 깊이(`top_k` 10)나 하이브리드·재순위를 써도 못 잡는다. 실제 검색에서 7개 질문 중 5개가 정답 청크를 올렸고, 2개(`23시 10분` 휴대폰·노트북 반납 시간)는 올리지 못했다. 이는 동결된 기반 검색 설계의 한계이며 파서나 등록의 결함이 아니다.
- C0 슬라이싱은 문장·표를 중간에서 자른다(`반납하며 아|이후에 가져갈 수 있습니다`). 인용의 `excerpt`가 문장 중간에서 시작할 수 있다.
- 표 평탄화(§3.6).
- 로그인이 필요한 게시글의 본문 snapshot은 `corpus_tools fetch`로 복원할 수 없다. 로컬 사본이 유일한 사본이고, `fetch`는 닫힌 채 실패한다(조용히 다른 것을 받지 않는다).
- 원본 텍스트에 출처의 오류가 있을 수 있다. `dormitory-life-2026`의 "저녁점호 이후부터 19시까지 취식 및 정리"는 저녁점호(21:00)가 19시보다 늦어 앞뒤가 맞지 않는다. 파서는 고치지 않고, 이 ADR도 의도를 추측하지 않는다.

## 4.3 대안으로 검토한 것

§3.2(변환·오표기·OCR)와 §3.5(장 단위 경계)가 이 ADR이 검토한 대안이다.

---

# 5. Residual Risks & 재평가 조건

1. **벌점 표의 병합 점수(§3.6).** 학생에게 틀린 벌점을 말할 수 있는 위험이다. 텍스트를 항목마다 점수가 붙는 행 단위로 바로잡은 사본을 학교 본문의 정정 사본으로 쓰려면, 원본 보존 정책(provenance를 보존하는 변환의 명시적 결정)이 필요하다. 그 결정 전에는 원문을 고치지 않는다.
2. **문서당 청크 하나(§4.2).** 큰 TXT 문서의 정답이 대표 청크 밖에 있을 때 검색이 못 찾는다. 청커·검색을 바꾸는 결정은 Phase 2 이후 평가와 함께 이뤄져야 한다. 이 ADR의 범위가 아니다.
3. **재평가 조건:** 두 번째 TXT 문서가 들어올 때(경계 규칙이 한 문서에만 맞는지 확인), 업로드 계약이 TXT를 받게 될 때, 외부 citation 스키마에 장·절 같은 위치 정보가 들어갈 때, 평탄화된 표 때문에 실제 오답이 보고될 때.

---

# 6. 검증 기록 (2026-10-12)

`dormitory-life-2026`의 TXT를 같은 게시글의 PDF 인쇄본(7쪽, 원본은 `held/raw/9660688/`에 보존)과 대조했다.

- 9개 장(Ⅰ~Ⅸ)이 모두 있고 순서가 같다.
- 시설 이용 시간(학습실 `23:10`, 나온·다온실 `22:50`, 세탁실 평일 `20:30~23:00`·`06:40~07:40`), 외박 신청 마감(목 22시)·귀사(토 20:30, 일 21:30), 주말 외출(토 12:30~20:00, 일 12:30~17:00), 저녁·아침 점호, 학년별 식사 집합, 휴대폰·노트북 반납(23:10), 음식물 반입 표, 상점·벌점 점수, 다벌점 단계(경고 1~3단계 15·20·25점, 1~3OUT 35·45·60점), 주말 생활 규정이 모두 일치했다.
- 차이는 조회수(PDF 466, TXT 469)뿐이다.
- 표의 셀 순서는 행 단위로 일관된다(`구분, 호실, 학습실 및 공용 공간` 순). 다만 병합 셀의 값은 구간의 첫 행 뒤에 한 번만 나온다(§3.6).
- 원본의 오류로 보이는 곳(`천자 반성문`, `저녁점호 이후부터 19시까지`)은 PDF에도 같은 글자로 있다. TXT가 틀린 것이 아니다.
- 7개 질문의 실제 검색 결과(Kanana 임베딩, RTX 4090, 인메모리 인덱스, LLM 호출 없음): 7개 모두 1위가 `dormitory-life-2026`이고 citation의 `source_uri`가 공식 게시글이다. 정답 문구가 검색된 청크 안에 든 질문은 DENSE 5/7, HYBRID 4/7, HYBRID_RERANK 4/7이다(`top_k` 5. DENSE·HYBRID를 `top_k` 10으로 올려도 같다).

---

# 7. 학교알리미 직접 파일 다운로드 (2026-10-13 리뷰)

`corpus_tools fetch`는 게시글 페이지에서 첨부 링크를 찾는 경로 외에, `DIRECT_FILE_SOURCES`에 등재된 공식 파일 URL(현재 `www.schoolinfo.go.kr` · `/servlets/EiFileDownLoad.do`)을 바로 내려받는다(spec §4.1 마지막 문단). 등록된 `student-conduct-rules-20250626` 같은 학교알리미 공시본이 대상이다. 이 기능은 TXT와 별개로 이 브랜치에서 들어왔다. 관련 코드가 이 ADR의 범위가 아니었으므로 근거와 보안 제약을 여기에 기록한다.

**근거(확인된 사실).** school-v1에 등록된 학교알리미 공시본은 게시글 페이지가 없고 파일 URL만 있어 기존 경로(페이지 → 첨부 링크)로 재수집할 수 없다. 이 기능이 없으면 해당 문서는 `fetch`로 복원되지 않는다. **저장소에서 이 호스트를 허용한다는 별도의 승인 기록은 찾지 못했다**(미확인). 그래서 §10에 승인 항목으로 둔다.

**리뷰 결과.**

| 관점 | 확인한 동작 | 결과 |
|---|---|---|
| 최초 URL 검증 | 정확한 (host, path) 일치, `https`, 기본 포트, 자격 증명·fragment 없음. look-alike host, `..`, 다른 포트, http는 거부 | 충족 |
| 형식이 잘못된 URL | 최초 URL의 숫자가 아닌 포트(`:abc`)는 직접 URL이 아닌 것으로 닫힌 채 거부한다. 리다이렉트의 잘못된 host/port 구문은 다운로드 전에 `CorpusError`로 거부한다 | 충족 |
| 리다이렉트 | 해석된 대상에 최초 URL과 같은 scheme·host·port·credentials·fragment 제약을 적용한다. 같은 host의 `https`·기본 포트이며 credentials와 fragment가 없는 대상만 따라간다. 받은 뒤에도 같은 검사를 반복한다 | 충족 |
| 무결성 | 파일 서명(PDF `%PDF-`, HWP OLE2, HWPX `PK`)이 `source_type`과 맞아야 하고, 이어 `size_bytes`·`sha256`이 manifest와 같아야 한다. 하나라도 어긋나면 `raw/`와 manifest는 바뀌지 않는다(임시 파일 → `os.replace`). 기존 파일은 `--force`에도 나쁜 내려받기로 덮이지 않는다 | 충족. 서명은 약한 검사(HWPX의 `PK`는 모든 zip)이고 **실제 무결성 기준은 `sha256`**이다 |
| 크기·시간 | 100 MiB 상한, 30초 제한 | 충족 |
| 형식 제한 | `PDF`·`HWP`·`HWPX`만. `TXT`·`HTML`은 거부(TXT는 URL이 서빙하는 파일이 아니라 게시글 본문 snapshot) | 충족 |

**보안 제약(유지할 규칙).**

- 허용 목록은 코드에 있다(`DIRECT_FILE_SOURCES`). manifest의 기록이 새 호스트를 허용하지 못한다. 새 출처는 도구·시험·spec을 함께 고치는 검토된 변경이다.
- `sha256`이 진본의 기준이다. 서명·호스트 검사는 사고를 일찍 잡는 장치일 뿐이다. manifest의 `sha256`은 공식 출처에서 처음 확보한 바이트에서 나온 것이어야 한다.
- 리다이렉트는 같은 호스트의 `https`·기본 포트만 허용하고 credentials와 fragment를 거부한다. 완화하려면 이 ADR을 고친다.
- 실패는 항상 닫힌 채 실패한다(`CorpusError`). 조용히 다른 것을 받거나 건너뛰지 않는다.
- 이 변경으로 게시글 페이지 경로(`get(url)` 기본 동작)는 바뀌지 않았다. 그 경로의 리다이렉트 처리는 이 리뷰의 범위 밖이며 예전과 같다.

시험(`tests/test_corpus_tools.py`)은 위 표의 동작을 고정한다: 정확한 URL만 직접, 정상적인 같은-host 상대 리다이렉트, 다른 host·http·다른/잘못된 port·credentials·fragment·형식이 깨진 `Location`(예: 닫히지 않은 IPv6) 리다이렉트의 사전 거부(실제 opener에서 두 번째 요청이 발생하지 않음을 확인), 서명·무결성 불일치 시 파일·manifest 불변, `--force`에서도 나쁜 내려받기가 기존 파일을 덮지 못함.

---

# 8. `dormitory-life-2026`은 서빙하지 않는다 (POLICY_HOLD, 2026-10-13)

`dormitory-life-2026`을 `index-exclusions.jsonl`에 `POLICY_HOLD`로 더했다(ADR-011 기존 코드, "위 셋에 해당하지 않는 정책상 보류". 새 코드를 만들지 않았다). 이유는 `note`에도 있다.

1. **공개 서빙 권한 미확인.** 이 문서는 로그인이 필요한 기숙사 게시판의 본문 snapshot이다. 익명 학생 파일럿([ADR-005](ADR-005-public-pilot-access-boundary.md))에 공개해도 되는지에 대한 학교의 승인이 확인되지 않았다(미확인).
2. **벌점표 평탄화(§3.6).** 병합 점수가 구간의 첫 항목 뒤에 한 번만 나와 학생에게 틀린 벌점을 말할 수 있다. 실제 LLM 평가(M7-1)에서 오답이 확인되었다.

**유지하는 것.** 원본 TXT와 manifest 등록은 그대로다(공개 서빙 여부와 corpus 멤버십은 다른 문제다. AGENTS.md §6). `TxtParser`·`corpus_check`의 TXT 읽기 시험은 원본을 직접 읽어 계속 통과한다. 서빙에서 빠지므로 `corpus_check`는 이 문서를 parse하지 않고 `EXCLUDED (POLICY_HOLD)`로 보고한다.

**보류 해제 조건.** (1) 학교가 이 본문의 익명 공개를 확인하고, (2) 벌점표를 항목마다 점수가 붙는 형태로 다루는 결정(§5의 1: 원문을 고치는 정정 사본은 provenance 보존 결정이 필요)이 승인되었을 때. 해제하면 F의 한 줄을 지우고 D와 핀이 함께 바뀐다.

§4.1·§6의 검색·서빙 서술은 서빙하던 때(2026-10-12)의 측정 기록이며, 지금 서빙 상태를 말하지 않는다.

---

# 9. 서빙 구성

POLICY_HOLD는 3개다: `academic-calendar-2026-0618`(ADR-010 §3.5), `student-conduct-rules-20250626`, `dormitory-life-2026`. 2025학년도 5개는 `STALE_ACADEMIC_YEAR`다. 숫자는 `corpus_check`가 출력한 것이다(ADR-010·ADR-011).

```
documents=16; excluded=8; active=13; superseded=3; served=5     (active-only 켜짐, chunk 93)
documents=16; excluded=8; active=16; superseded=0; served=8     (active-only 꺼짐, chunk 150)
```

---

# 10. 채택된 설계 결정과 근거 (2026-10-13)

프로젝트 최종 설계 책임자가 아래 일곱 방향을 채택했다. 이 절은 각 결정의 근거와 기각한 대안, 그리고 구현 위치를 기록한다. 결정 전의 승인안 비교(특히 `source_attachment_name`의 A안 `null` 허용과 B안 별도 필드)는 이 절의 근거로 남긴다. Golden v1, `pilot-v0.1`, 기존 Frozen Benchmark와 Run Manifest는 이 결정으로 변경하지 않는다.

## 10.1 TXT는 corpus 수집·파싱 전용이다 (업로드 API는 TXT를 받지 않는다)

- **결정:** `TXT`는 corpus manifest의 `source_type`과 운영 corpus parser에서만 쓴다. 사용자 업로드 API의 허용 형식(PDF/HWP)과 `detect_source_type`은 바꾸지 않는다.
- **근거:** 평문에는 서명이 없어 bytes로 형식을 판정하는 업로드 계약(`api-specification.md` §4.4)과 맞지 않는다. TXT의 출처는 공식 게시글이고 manifest가 `source_url`·`sha256`으로 provenance를 소유한다. 업로드는 caller가 보낸 임의의 평문을 받게 되어 신뢰 경계가 달라진다. corpus 멤버십·parser 지원·업로드 지원은 서로 다른 질문이다(AGENTS.md §6).
- **기각한 대안:** TXT를 corpus 밖 보존 자료로만 두기(검색·인용 불가), PDF/HTML로 변환해 등록하기(실제 바이트와 형식 표기를 왜곡, §3.2).
- **정본 반영:** `AGENTS.md` §4·§6(enum에 `TXT`, 업로드 허용 형식과의 구분), `corpus-manifest-spec.md` §4.1·M3, `api-specification.md` §1.2·§4.4·§6.1. 코드는 두 validator의 `TYPES`/`_TYPES`, `TxtParser`, 청킹·preflight. 업로드 거부는 `test_document_api.py`의 `notice.txt` 415와 `test_txt_parser.py`의 서명 없음 시험이 고정한다.

## 10.2 첨부파일 없는 게시물의 `source_attachment_name`은 `null`을 허용한다

> **2026-12-09 갱신(§1 Updated 참조):** `null`의 범위가 "첨부파일이 없는 게시글의 본문"에서 "게시글 본문 snapshot(첨부 유무와 무관)"으로 넓어졌다. 아래 결정의 형태(TXT일 때만 `null`, 생성 파일명 금지, `fetch` 거부, citation은 게시글 `title`)는 그대로다.

- **결정:** 필드는 계속 REQUIRED(키는 항상 있다)이고 타입은 `string | null`이다. `null`은 첨부파일이 없는 공식 게시글 본문 snapshot에 한하며, 현재 그 형식은 `TXT`뿐이므로 `null`은 `source_type = TXT`일 때만 유효하다(M10). 빈 문자열·숫자 등은 모든 형식에서 여전히 오류다. 생성한 파일명을 첨부파일명으로 쓰지 않는다. `dormitory-life-2026`의 값은 `null`이 되었다.
- **근거(A안 채택):** 보존 파일명은 이미 `local_path`가 소유하므로 필드를 하나 더 두면 같은 사실의 중복이 된다. 이 필드의 의미는 "게시글에서 다시 선택할 첨부의 표시 이름"이고, 첨부가 없으면 그 값은 존재하지 않는다 — 생성한 파일명을 넣으면 검증은 통과하지만 사실과 다른 provenance가 된다. `target_academic_year`의 `null = N/A`와 같은 의미 구조다.
- **기각한 대안(B안):** `snapshot_file_name` 같은 별도 필드를 추가하면 attachment와 snapshot이 명시적으로 구별되지만, `local_path`와 중복되고 FIELDS·두 validator·런타임 타입·fixture·모든 manifest reader를 확장해야 하며, 알 수 없는 필드를 거부하는 reader가 깨진다. 이득에 비해 계약 면적이 크다.
- **소비 경로의 결과:** (1) 두 validator는 같은 규칙을 적용하고 `test_corpus_package.py`의 동치 시험이 고정한다. (2) `fetch`는 `null`인 record를 **네트워크 요청 없이** 거부하며 기존 파일을 바꾸지 않는다(로컬 사본이 유일한 사본). 로컬 사본이 온전하면 `OK`다. (3) 직접 파일 URL record는 `local_path` 파일명과 같은 string을 계속 요구한다. (4) citation의 `source_name`은 항상 비어 있지 않은 문자열이어야 하므로(외부 JSON 구조 불변), `null`이면 공식 게시글 `title`을 쓴다(`bootstrap._source_name`). 파일명을 지어내지 않는다. **이 (4)는 설계 책임자의 결정문이 직접 정하지 않은 구현 선택이며 확인이 필요하다**(§10.9).
- **하위 호환성:** PDF/HWP/HWPX record와 `pilot-v0.1`은 string 그대로이며 동작이 같다. `null`을 처리하지 못하는 외부 reader는 TXT record에서 실패할 수 있다.

## 10.3 Schoolinfo 직접 다운로드는 명시 허용한 HTTPS host·path에 한정한다

- **결정:** 최초 URL의 정확한 `(host, path)`가 코드의 `DIRECT_FILE_SOURCES`(현재 `www.schoolinfo.go.kr`, `/servlets/EiFileDownLoad.do`)와 일치할 때만 직접 재수집한다. `https`, 기본 포트, credentials·fragment 없음이 필수다. 리다이렉트는 같은 host의 `https`·기본 포트이고 credentials·fragment가 없을 때만 따라가며, 그 외는 **다운로드 전에** 거부한다. 형식이 깨진 URL/port/`Location`도 `ValueError`가 아니라 `CorpusError`다. 이어서 파일 서명과 manifest의 `size_bytes`·`sha256`을 검증한다.
- **근거:** manifest의 기록이 새 호스트를 허용하면 안 된다(허용 목록은 검토된 코드 변경). `sha256`이 진본의 기준이고 호스트·서명 검사는 사고를 일찍 잡는 장치다. 이 경로는 기존 게시글→첨부 링크 경로를 바꾸지 않는다.
- **기각한 대안:** 자동 재수집 미지원(복원성이 낮다), host 전체의 임의 path 허용(범위가 불필요하게 넓다).
- **구현·시험:** §7. 실제 opener에서 악성 리다이렉트 뒤 두 번째 요청이 나가지 않음을 `tests/test_corpus_tools.py`가 확인한다.

## 10.4 TXT Citation은 기존 JSON 구조를 유지하며 `source_type=TXT`, `location=null`을 허용한다

- **결정:** TXT 문서가 서빙되면 citation은 필드 구조와 nullability를 바꾸지 않고 `source_type: "TXT"`, `location: null`을 낸다. API 명세의 enum 불일치(§1.2 owner 표, §6.1)를 고쳐 corpus enum을 다시 선언하지 않고 `TXT` 포함 사실과 업로드와의 구분을 적었다. `CitationResponse` docstring을 같은 계약으로 맞췄다.
- **근거:** 평문에는 페이지가 없으므로 `location`은 알 수 없다는 사실 그대로 `null`이다(HWP·HWPX와 같다). 형식을 다른 값으로 표기하면 provenance를 왜곡한다. 임의 문자열을 처리하는 client는 호환되며, 닫힌 enum으로 복제한 client만 새 값을 처리해야 한다.
- **기각한 대안:** API 버전을 올려 새 enum 도입(구조가 같으므로 과도함), TXT를 계속 비노출(이 결정은 계약만 정하며 노출 여부는 §10.7이 정한다).

## 10.5 C0 구현 식별자가 바뀐 신규 실험은 별도의 동일 버전 비교 단위로 실행한다

- **결정:** 기존 Frozen Benchmark·Run Manifest는 역사적 artifact로 그대로 둔다. 새 C0 구현 식별자(`controls.chunking.implementation`/`version`)를 쓰는 실험은 새 series이며, 그 안에서 필요한 method 전체를 같은 식별자와 `config`로 실행한다. 식별자가 다른 series 사이의 직접 비교와 혼합을 하지 않는다. 규칙의 정본 서술은 `run-manifest-spec.md` RM6 "C0 구현 식별자가 바뀐 경우"다.
- **확인된 사실:** 기존 Phase 2 manifest는 C0를 `dask.knowledge.chunking:chunk_document`, `version: git-blob:b8b7ce0a…`(commit 47f07cc)로 기록한다. HWPX 커밋 437e563이 이미 이 파일의 blob을 `dabc171…`로 바꿨고 과거 artifact는 기록된 blob 기준으로 유지된다. 이 변경은 blob을 다시 바꾼다. `scripts/run_manifest.py`의 RM6 collection validator는 이미 `controls.chunking` 전체를 비교하므로 새 blob은 기존 series와 섞일 수 없다(시험 추가).
- **변경 전후 동치(실측):** 현재 `chunking.py`와 HEAD의 `chunking.py`를 같은 파싱 결과에 적용해 pilot-v0.1과 school-v1의 PDF 16건·HWP 6건(HWPX 문서는 corpus에 없음)에서 **453 chunk 전수**가 `chunk_id`·`content`·offset까지 동일했다. 159개 pilot frozen payload 시험(`test_chunking.py`)과 대표 HWPX fixture도 통과한다. 그럼에도 식별자 자체가 다르므로 cross-version 비교는 같은 series로 보지 않는다.
- **기각한 대안:** TXT 검사를 C0 파일 밖으로 옮겨 기존 blob 보존(런타임 경계가 복잡), 입증된 동작 동치를 같은 C0로 취급하는 규칙(`version`을 구현 식별자로 기록하는 현행 관행을 약화).
- **주의:** 새 series의 run은 **커밋된** 구현의 blob을 기록해야 한다. 이 브랜치의 미커밋 blob은 실험 identity가 아니다. `retrieval-benchmark-plan.md`는 Stage 1 provenance가 해시를 고정하므로 수정하지 않았다.

## 10.6 `dormitory-life-2026`은 `POLICY_HOLD`를 유지한다

- **결정:** §8의 보류를 유지한다. 이번 계약 정합화는 이 문서를 서빙하지 않는다. 원본 TXT·manifest 등록·`index-exclusions.jsonl`의 항목과 PIN(선언 SHA-256 `85f3c74a…`)은 바뀌지 않았다. 해제 조건은 §8 그대로다(학교의 익명 공개 확인, 벌점표 평탄화 해결).
- **영향 확인:** manifest의 `source_attachment_name`이 `null`이 되어 `manifest.jsonl`의 바이트가 바뀌었지만 serving policy PIN은 `index-exclusions.jsonl`과 선언 파일을 고정하므로 PIN은 `matched`다.

## 10.7 이 결정이 하지 않는 것

- TXT 업로드를 추가하지 않는다(향후 추가하려면 API 명세 소유자의 별도 결정이 필요하다).
- 운영 배포, 서빙 구성 변경, `dormitory-life-2026` 공개를 하지 않는다.
- 평가 산출물(Golden v1, `pilot-v0.1`, Frozen Benchmark, Run Manifest)을 수정하지 않는다.

## 10.8 정본 반영 위치

| 결정 | 정본/문서 | 코드 | 시험 |
|---|---|---|---|
| 10.1 | AGENTS.md §4·§6, corpus-manifest-spec §4.1·M3, api-specification §1.2·§4.4·§6.1 | `TYPES`/`_TYPES`, `TxtParser`, `source_type.py` | `test_corpus_package`, `test_txt_parser`, `test_document_api` |
| 10.2 | corpus-manifest-spec §4.1·M10, AGENTS.md §6, Claude.md | `corpus_tools.validate/fetch_one`, `corpus_package`, `bootstrap._source_name`, school-v1 manifest | `test_corpus_tools`, `test_corpus_package`, `test_school_v1_serving_policy` |
| 10.3 | corpus-manifest-spec §4.1 | `DIRECT_FILE_SOURCES`, `_SameHostHttps`, `get`, `fetch_direct` | `test_corpus_tools` |
| 10.4 | api-specification §1.2·§6.1·§6.2, `schemas.py` docstring | `assistant_result`, `prompt` | `test_assistant_result` |
| 10.5 | run-manifest-spec RM6 | (기존 `run_manifest.py` 동작 명문화) | `test_run_manifest_v03` |
| 10.6 | §8 | — | `test_school_v1_serving_policy` |
| 10.10 | corpus-manifest-spec §4.1 "정적 웹페이지 snapshot"·§8.3·M10, AGENTS.md §4·§6, api-specification §6.1 | `scripts/dsmhs_site.py`(`approve_page`·`export`), 두 validator의 문구 | `test_dsmhs_site`, `test_dsmhs_site_pipeline`, `test_corpus_tools`, `test_corpus_package` |

## 10.9 남은 확인 사항 (결정문이 정하지 않은 것)

- citation `source_name`의 `null` 대체값을 공식 게시글 `title`로 구현했다(§10.2 (4)). 다른 값을 원하면 `bootstrap._source_name` 한 곳과 API 명세 §6.1의 문장을 바꾼다.
- 이 문서의 Status는 Proposed로 두었다.
- 새 C0 식별자 series에서 실제 비교 실험은 아직 실행하지 않았다(규칙의 문서화와 validator 확인까지).

## 10.10 정적 웹페이지의 본문 snapshot도 `TXT`다 (2026-12-15)

- **결정(방법 (a)):** `TXT`는 UTF-8 평문 snapshot이며 대상은 (1) 공식 게시글의 본문, (2) 공식 정적 웹페이지(로그인 없이 공개하는 소개·안내 페이지)의 본문 영역이다. 정적 페이지의 record는 `source_type = TXT`, `source_attachment_name = null`, `source_url` = 페이지 URL, `title` = 페이지가 표시한 제목이다.
- **근거:** (1) 텍스트 snapshot을 `HTML`로 표기하면 바이트가 HTML이 아니라서 표기를 틀리게 한다(§3.1). (2) 원본 HTML을 `HTML`로 등록하려면 운영 파서가 읽지 못하는 형식을 코퍼스에 들이고 HTML 인덱싱 파서(메뉴·장식 제거, 표 처리 규칙)를 새로 정해야 한다. 정적 페이지의 본문 추출은 이미 게시글 본문과 같은 성격의 수집 단계 작업이고, 코퍼스에 들어가는 바이트가 평문이면 `TxtParser`·C0 청킹·인용이 그대로 쓰인다. (3) `source_attachment_name = null`의 의미("이 record의 source는 첨부가 아니라 본문 snapshot")가 정적 페이지에서도 같다.
- **(1) 추적:** manifest에 필드를 더하지 않았다(§10.2 B안 기각 이유와 같다: 계약 면적). 정적 페이지의 추적 정보는 수집 도구의 provenance record가 소유한다: 페이지 URL, 제목, **breadcrumb 경로**, 수집 시각, **원본 HTML의 SHA-256·크기**, **정규화 TXT의 SHA-256**(= manifest `sha256`), 정규화한 제목+본문의 `content_sha256`(변경 감지), 출처 검증 결과, 이용 조건 상태. `export`가 `proposals.jsonl`의 `provenance`로 내보낸다.
- **(2) 두 가지 보존:** 정규화 TXT는 corpus `raw/`의 manifest record다. 원본 HTML은 corpus `raw/` **밖**(`source-html/`와 수집 저장소의 내용 주소형 `raw/`)에 두고 manifest에 등록하지 않는다. M10은 `raw/` 아래 등록되지 않은 파일을 ERROR로 보기 때문이다. HTML을 나중에 `HTML` record로 등록하기로 하면 원본과 SHA-256이 이미 있으므로 재요청이 필요 없다(별도 결정이다).
- **(3) 날짜와 학년도:** 정적 페이지는 대개 게시일을 보여 주지 않는다. `published_at`은 페이지가 신뢰할 수 있는 날짜를 보여 줄 때만 쓰고 아니면 `null`이다. 수집 시각·HTTP 헤더·푸터의 저작권 연도는 게시일이 아니다. `target_academic_year`도 페이지가 밝히지 않으면 `null`이다. 도구는 두 값을 만들지 않고 `needs_human`에 `target_academic_year`를 남긴다.
- **(4) 시간 구별(M7)과 변경:** 정적 페이지는 날짜가 없어 서로를 시간으로 구별할 수 없다. 그래서 서로 다른 정적 페이지는 서로 다른 `topic_slug`를 갖고, 같은 페이지의 내용이 바뀐 새 snapshot은 새 record로 등록해 이전 record를 `supersedes`로 직접 잇는다(시험이 두 validator에서 고정한다). 같은 `source_url`의 두 snapshot은 co-published가 아니다(§8.3은 게시글 전용으로 명시했다). 내용이 같으면 새 record를 만들지 않는다.
- **(5) 하위 호환:** 바뀐 것은 문구뿐이다. PDF·HWP·HWPX record, 게시글 본문 TXT, `pilot-v0.1`·`school-v1` manifest는 판정이 같다. 시험: `null` 첨부 이름이 PDF·HWP·HWPX·HTML에서 여전히 ERROR이고, 게시글 본문 TXT와 정적 페이지 TXT가 한 패키지에서 두 validator를 통과하며, 두 manifest의 record 검사가 그대로다. 오류 문구가 바뀌었으므로 그 문구를 문자열로 읽는 외부 도구가 있으면 영향을 받는다(저장소 안에서 그 문구를 문자열로 검사한 시험은 `test_corpus_tools` 하나였고 함께 고쳤다).
- **(6) 이용 조건 확인 전에는 승인·내보내기 없음:** 학교 저작권보호정책은 공공누리(KOGL) 표시가 있는 저작물만 자유이용으로 두고, 표시가 없으면 사전 협의를 요구한다. 수집한 18개 페이지에서 표시를 찾지 못했다. `approve`는 **사람이 명령줄로 준 이용 허락 기록**(`granted_by`, `granted_on`, `reference`)이 모두 있어야 하고 어느 값도 기본값이 없다. `export`는 승인에 그 기록이 남아 있는지 다시 확인하고 없으면 닫힌 채 실패한다. 18개 페이지는 승인 0건이며 이 변경은 운영 인덱스를 바꾸지 않는다. 승인과 export가 있다고 서빙되는 것은 아니다: 코퍼스 반영은 사람이 `document_id`·`topic_slug`·`target_academic_year`·`supersedes`를 정하고 `corpus_tools validate`를 통과시킨 뒤, ADR-011의 서빙 정책을 거친다.
- **(7) 제목·breadcrumb을 검색에 쓰는 방안 — 검토만 했고 구현하지 않았다.**
  - *사실:* 임베딩 입력은 청크 본문뿐이고 reranker 입력은 질의와 대표 청크 본문뿐이다("no title", `transformers_bge.py`; 비교 계약이다). 제목은 `SourceRef`로 인용에만 전달된다(`indexing.py`). 수집한 18개 중 **9개가 다른 페이지와 제목이 같고**(학과별 "교육과정"·"직무"·"교육 및 육성 목표" 각 3개), 그 9개 중 **2개는 본문에 학과 이름이 없다**(인공지능소프트웨어과의 "직무", "교육과정"). 인용의 `source_name`은 `null` 첨부 이름일 때 페이지 제목이라(§10.2 (4)) 인용에서도 세 문서가 같은 이름이 된다.
  - *A. snapshot 첫 줄에 `breadcrumb › 제목`을 넣는다.* 검색·rerank 계약을 바꾸지 않고 청크 본문에 학과 이름이 들어간다. 대가: snapshot이 "본문"이 아니라 "본문 + 머리말"이 되어 스펙의 TXT 정의와 `sha256` 의미를 바꾸고, 문서당 대표 청크 하나라는 동작(ADR-009 §2)에서 첫 청크가 대표가 되는 문서에만 확실히 도움이 된다.
  - *B. 색인 입력에 제목(과 breadcrumb)을 더한다.* 모든 문서 형식에 효과가 있다. 대가: Phase 1·2의 동결된 임베딩/reranker 비교 계약을 바꾸므로 비교 실험이 다시 필요하다. 이 작업의 범위가 아니다.
  - *C. manifest `title`에 breadcrumb을 합성한다*(예: "소프트웨어개발과 교육과정"). 인용 이름은 구별된다. 대가: `title`은 "source에 표시된 문서 제목"이고 합성 제목은 표시된 적이 없다. 스펙 §4.1이 정적 페이지의 `title` 합성을 금지한다.
  - *권고:* 지금은 어느 것도 적용하지 않는다. 제목·학과명으로 묻는 질의 세트로 현재 동작을 먼저 측정한다(`evaluation/crawl/html-posts.md` 한계 1과 같은 방법). 결과가 나쁘면 코퍼스 서빙 전에 A(코퍼스 쪽 변경, 비교 계약 불변)를 먼저 검토하고, B는 별도 benchmark 결정으로 둔다. breadcrumb은 provenance에 이미 남아 있어 어느 쪽이든 재수집이 필요 없다.
- **이 결정이 하지 않는 것:** 업로드 API(`api-specification.md` §4.4)에 TXT를 더하지 않는다. OCR을 하지 않는다(이미지 전용 페이지 10개는 수집되지 않는다). 급식·시간표·NEIS 일정 페이지를 corpus로 넓히지 않는다(AGENTS.md §3). robots.txt와 `permission` 정책을 바꾸지 않는다(정적 페이지 수집기는 허가 파일을 받지 않는다). 청킹·검색·rerank·평가 경로를 바꾸지 않는다.
