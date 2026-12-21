# corpus-manifest-spec

# 1. Purpose & Scope

## 1.1 이 문서가 소유하는 것

이 문서는 다음 항목의 **single source of truth**다.

- corpus package directory/binding contract
- `corpus-scope.yaml` field contract
- `manifest.jsonl` field contract
- `document_id` naming / immutability rule
- `topic_slug` grouping contract
- `source_type` enum
- `published_at` semantics
- `target_academic_year` semantics
- `supersedes` relation
- `is_superseded` derived rule
- corpus membership과 benchmark eligibility의 구분
- corpus-level temporal identifiability
- manifest validation invariants

## 1.2 이 문서가 소유하지 않는 것

다음 항목은 이 문서에서 결정하지 않는다.

- Golden Dataset의 `evidence_groups`, partial, hard-negative semantics
- `temporal_conflict` label semantics
- Golden Dataset V6-A의 label-level validation
- parser 선택
- parse 결과 / `parse_status`
- benchmark eligibility
- benchmark run configuration
- embedding / search store / chunking
- retrieval metric 및 aggregation

이 항목들은 Golden Dataset Specification, Retrieval Benchmark Plan, ADR, Run Manifest 등 별도 owner가 소유한다.

---

# 2. Directory & Binding

Pilot corpus는 하나의 corpus package directory로 관리한다.

```
evaluation/
└─ corpus/
   └─ {corpus_version}/
      ├─ corpus-scope.yaml
      ├─ manifest.jsonl
      └─ raw/
```

예:

```
evaluation/corpus/pilot-v0.1/
├─ corpus-scope.yaml
├─ manifest.jsonl
└─ raw/
```

## 2.1 Physical Binding

`corpus-scope.yaml`, `manifest.jsonl`, `raw/`는 동일한 `evaluation/corpus/{corpus_version}/` 디렉터리 아래에 존재함으로써 하나의 corpus package로 결합된다.

`manifest.jsonl` 각 record에는 `corpus_version`을 반복 저장하지 않는다.

## 2.2 Corpus Version Ownership

`corpus_version`의 유일 owner는 `corpus-scope.yaml`이다.

```
corpus-scope.yaml
→ corpus_version canonical owner

manifest.jsonl
→ corpus_version NOT STORED

directory path
→ scope + manifest + raw physical binding
```

---

# 3. corpus-scope.yaml Contract

최소 구조:

```yaml
corpus_version: pilot-v0.1

in_scope_topics:
  - ...

known_absent_topics:
  - ...
```

## 3.1 `corpus_version`

- REQUIRED
- 해당 corpus package의 버전을 식별한다.
- `manifest.jsonl`에 중복 저장하지 않는다.

## 3.2 `in_scope_topics`

해당 corpus가 의도적으로 포함하는 정보 영역을 기록한다.

이 값은 Golden Dataset 질문을 만들 때 corpus boundary의 입력으로 사용한다.

## 3.3 `known_absent_topics`

학교 도메인에 속하지만 해당 corpus에는 의도적으로 존재하지 않는 정보 영역을 기록한다.

예:

```
기숙사 / 생활관
급식
시간표
```

이 값은 corpus에 답이 없는 unanswerable 질문을 의도적으로 설계할 때 근거로 사용할 수 있다.

`known_absent_topics`는 "수집 실수로 빠진 문서"와 "의도적으로 corpus 밖인 영역"을 구분하기 위한 scope contract다.

---

# 4. manifest.jsonl Field Contract

`manifest.jsonl`은 **문서별 canonical metadata record stream**이다.

각 줄은 하나의 document를 나타낸다.

## 4.1 Canonical Fields

```
document_id
topic_slug
title
source_type
source_url
source_attachment_name
published_at
target_academic_year
local_path
sha256
size_bytes
supersedes
```

### `document_id`

- REQUIRED
- string
- lowercase kebab-case
- corpus 내부 unique
- 생성 후 immutable
- Golden Dataset의 canonical document anchor와 동일한 ID를 사용한다.

### `topic_slug`

- REQUIRED
- string
- lowercase kebab-case
- 동일한 정보 주제 또는 문서 family를 명시적으로 식별하는 canonical grouping key
- `document_id`에서 역파생하지 않는다.
- M7 same-topic family 판정의 canonical input이다.

예:

```
academic-calendar
admission-guide
curriculum-plan
afterschool-fee
```

### `title`

- REQUIRED
- source에 표시된 문서 제목
- metadata 정정에 따라 수정 가능하다.

### `source_type`

- REQUIRED
- enum:

```
PDF
HTML
HWP
HWPX
TXT
```

지원되는 source format과 현재 benchmark에서 실제 parsing 가능한 format은 동일한 개념이 아니다.

`TXT`는 UTF-8 평문 파일이다. 공식 웹 페이지의 본문을 텍스트로 보존한 snapshot에 쓴다. 대상은 둘이다: (1) **공식 게시글의 본문**(HTML 본문 영역), (2) **공식 정적 웹페이지**의 본문 영역(아래 "정적 웹페이지 snapshot"). 어느 쪽이든 메뉴·머리글·바닥글·인쇄/공유 버튼 같은 페이지 장식은 snapshot에 넣지 않는다. 게시글에 첨부파일이 있어도 쓸 수 있으며, 이때 snapshot은 첨부파일의 내용을 포함하지 않는다(첨부는 각자의 record로 등록한다). 정적 웹페이지가 링크한 파일도 같다. 이 값은 원본 bytes가 실제로 평문일 때만 쓴다. HTML이나 PDF를 텍스트로 바꿔 놓은 파일을 `HTML`/`PDF`로 표기하지 않고, 평문 snapshot을 `HTML`로 표기하지도 않는다. 평문에는 페이지가 없으므로 어떤 소비자도 페이지 번호를 만들지 않는다. 이 값은 웹 페이지 본문 snapshot이라 직접 파일 URL 재수집 대상이 아니며(아래), `source_url`의 페이지가 로그인을 요구하면 `fetch`로 복원할 수 없다. 이때 로컬 사본이 유일한 사본이다. 이런 record의 `source_attachment_name`은 `null`이다(아래).

`TXT`는 **corpus 수집·파싱 전용** source type이다. 사용자 업로드 API가 받는 형식은 이 enum과 별개의 계약이며 `docs/product/api-specification.md`가 소유한다(TXT 업로드는 받지 않는다). corpus 멤버십과 업로드 지원은 같은 개념이 아니다.

#### 정적 웹페이지 snapshot

공식 정적 웹페이지는 게시글이 아닌, 학교 공식 사이트가 로그인 없이 공개하는 소개·안내 페이지(학교 현황, 학과 소개, 교육과정, 전형요강 등)다. 다음을 **모두** 만족할 때만 corpus 후보가 된다: corpus scope가 허용한 공식 host의 페이지이고, 로그인·접근 제한 없이 열리며, 수집 시점의 robots.txt가 그 URL을 허용한다. 급식·시간표·NEIS `SchoolSchedule`처럼 구조화 조회 데이터로 제공되는 페이지는 corpus가 아니다(corpus scope가 소유).

- record: `source_type = TXT`, `source_attachment_name = null`, `source_url` = 그 페이지를 식별하는 공식 URL(페이지를 가르는 질의 문자열을 포함한다), `title` = 페이지가 표시한 제목이다. breadcrumb 같은 주변 정보로 `title`을 지어내거나 합성하지 않는다. 같은 제목의 페이지가 여럿 있을 수 있으며(예: 학과별 "교육과정"), 구별은 `source_url`·`document_id`·`topic_slug`가 한다.
- `published_at`: 페이지가 신뢰할 수 있는 게시·발행일을 보여 줄 때만 date다. 정적 페이지는 대개 보여 주지 않으므로 `null`이다. **수집 시각, HTTP 응답 헤더, 페이지 푸터의 저작권 연도는 publication date가 아니다.** `target_academic_year`도 페이지가 명시하지 않으면 `null`이다. 둘 다 추정하지 않는다.
- 보존: 정규화한 TXT가 `local_path`의 파일이며 `sha256`·`size_bytes`는 이 TXT의 값이다. 서버가 보낸 **원본 HTML bytes는 corpus `raw/` 밖에 보존하고 manifest에 등록하지 않는다**(M10은 등록되지 않은 `raw/` 파일을 ERROR로 본다). manifest는 `HTML`을 쓰지 않는다. 원본 HTML의 SHA-256·크기, 정규화 TXT의 SHA-256, 수집 시각, breadcrumb, 수집 도구가 확인한 출처 검증 결과는 manifest 필드가 아니라 **수집 도구의 provenance record**가 소유한다. 이 문서는 그 필드를 추가하지 않는다.
- 변경: 정적 페이지는 같은 URL의 내용이 바뀐다. 같은 `source_url`에서 내용이 다른 snapshot은 **서로 다른 record(version)**이며 co-published가 아니다. 새 snapshot이 이전 snapshot을 대체한다고 검증되면 `supersedes`로 직접 잇고, 서로 다른 정적 페이지는 서로 다른 `topic_slug`를 가진다(M7). 내용이 같으면 새 record를 만들지 않는다.
- 이용 조건: 공식 사이트의 이용 조건(저작권 정책 등)은 corpus 멤버십과 별개이며 이 문서가 결정하지 않는다. 수집 도구는 조건이 확인되기 전의 snapshot을 manifest 후보로 내보내지 않는다.

### `source_url`

- REQUIRED
- 원본 source를 식별하고 재수집할 수 있는 공식 게시글, 공식 정적 웹페이지 또는 파일 URL

### `source_attachment_name`

- REQUIRED field (key는 항상 있어야 한다)
- type: string | null
- 첨부파일이 있는 `source_url`(게시글): 재수집할 첨부파일의 표시 이름. 비어 있지 않은 string이다.
  게시글에 첨부파일이 여러 개 있어도 정확한 source를 선택할 수 있어야 한다.
- `source_url`이 직접 파일 URL인 경우(아래): 선택할 첨부가 없으므로 `local_path`의 파일명과 같은 string이어야 한다.
- `null`: **이 record의 source가 첨부파일이 아니라 공식 게시글 또는 공식 정적 웹페이지의 본문 snapshot**일 때에 한한다. 이 record에 선택할
  첨부가 없다는 뜻(N/A)이며, 그 게시글·페이지에 첨부파일이 있는지와는 무관하다. "첨부가 source인데 이름을 모른다"는 뜻이 아니고,
  첨부파일의 내용이 이 record에 포함되었다는 뜻도 아니다. 현재 본문 snapshot의 유일한 형식은 `TXT`이므로
  `null`은 `source_type = TXT`일 때만 허용한다(M10). 다른 형식에서는 첨부 식별이 재수집과 provenance의 근거이므로 `null`이 아니다.
- 생성한 파일명은 첨부파일명이 아니다. 본문 snapshot을 보존한 파일의 이름은 `local_path`가 소유하며
  이 필드에 복제하지 않는다. 소비자는 `null`일 때 파일명을 지어내지 않는다(예: citation의 출처 이름은 공식 게시글 `title`).
- `null`인 record는 첨부 링크를 선택해 재수집할 수 없다. 로컬 사본이 유일한 사본이며, fetch 도구는
  네트워크 요청 없이 닫힌 채 실패하고 기존 파일을 바꾸지 않는다.

**직접 파일 URL.** 게시글 페이지 없이 파일을 바로 내려받는 공식 URL은 `scripts/corpus_tools.py`의 `DIRECT_FILE_SOURCES`에 등재된 (host, path) 쌍과 정확히 일치할 때만 직접 재수집한다(현재 `www.schoolinfo.go.kr` · `/servlets/EiFileDownLoad.do`). 조건은 `https`, 기본 포트, 자격 증명·fragment 없음이다. 다른 host로 redirect되거나, 받은 bytes가 `source_type`의 파일 서명(PDF·HWP·HWPX)과 다르거나, `size_bytes`·`sha256`과 다르면 fail-closed한다. 이때 `raw/`와 manifest는 바뀌지 않는다. 새 출처를 허용하려면 이 목록을 도구와 테스트와 함께 고친다.

### `published_at`

- REQUIRED field
- type: date | null

의미:

```
date
→ 신뢰 가능한 게시/발행일을 확인할 수 있음

null
→ 신뢰 가능한 publication date를 확인할 수 없음
```

field 자체를 누락하지 않는다.

`null`은 parsing failure를 의미하지 않는다.

### `target_academic_year`

- REQUIRED field
- type: int | null

의미:

```
2027
→ 문서가 2027학년도를 명시적 적용 대상으로 함

null
→ 특정 학년도 귀속이 적용되지 않음 (N/A)
```

중요:

```
null = NOT APPLICABLE
null ≠ UNKNOWN
```

title 또는 `published_at` 연도에서 자동 파생하지 않는다.

사람이 문서의 실제 적용 범위를 확인하여 annotation한다.

### `local_path`

- REQUIRED
- corpus package의 `raw/` 원본 파일 또는 로컬 source snapshot 위치를 가리킨다.

### `sha256`

- REQUIRED
- 원본 raw bytes의 lowercase SHA-256 hex digest
- fetch 및 validation 시 내려받은 source가 등록 당시와 byte-level로 동일한지 검증한다.

### `size_bytes`

- REQUIRED
- 0보다 큰 integer
- 원본 raw 파일의 byte 크기
- SHA-256 검증 전에 truncated/changed download를 빠르게 탐지한다.

`raw/`를 버전 관리에서 제외하는 corpus package는 `source_url`,
`source_attachment_name`(첨부가 있는 문서), `sha256`, `size_bytes`와 재수집/검증 도구를 함께 제공해야 한다.
본문 snapshot(게시글 또는 정적 웹페이지, `source_attachment_name = null`)은 corpus `fetch` 도구로 재수집할 수 없으므로 로컬 사본을 보존해야 한다.
URL의 존재만으로는 원본 bytes의 재현성을 보장하지 않는다.

### `supersedes`

- OPTIONAL / nullable
- type: `document_id | null`
- 현재 문서가 대체하는 이전 document를 가리킨다.

방향:

```
new_document.supersedes = old_document
```

`is_superseded`를 별도로 저장하지 않는다.

---

# 5. document_id Naming & Immutability

기본 구조:

```
{topic_slug}-{target-year?}-{variant?}
```

`topic_slug`를 먼저 canonical grouping key로 정하고, `document_id`는 이를 semantic prefix로 사용한다.

필요하지 않은 segment는 생략 가능하되, 동일 corpus 안에서 document를 안정적으로 구별할 수 있어야 한다.

예:

```
academic-calendar-2026-0312
academic-calendar-2026-0409
admission-guide-2027
curriculum-plan-2026
afterschool-fee-2026-s1
```

## 5.1 Naming Rules

- lowercase kebab-case
- canonical `topic_slug`를 semantic prefix로 사용
- 적용 학년도가 존재하면 target academic year를 반영
- 동일 topic/year 문서가 둘 이상이면 variant로 구별
- revision document는 publication/revision date를 variant로 우선 사용

## 5.2 Immutability

```
title
→ mutable

metadata
→ corrigible

document_id
→ immutable
```

Golden Dataset에서 `document_id`를 canonical anchor로 사용하므로, 한 번 발급된 ID는 title이나 metadata 정정 때문에 변경하지 않는다.

## 5.3 Topic Slug

`topic_slug`는 manifest에 **명시적으로 저장하는 canonical field**다.

`document_id`에서 문자열 규칙으로 역파생하지 않는다.

이유:

- topic boundary를 문자열 휴리스틱으로 복원하면 ambiguous parsing이 발생할 수 있음
- M7의 same-topic family 판정이 이 값에 의존함
- validation trigger의 입력은 결정론적이어야 함

원칙:

```
topic_slug
→ canonical grouping key

document_id
→ topic_slug를 semantic prefix로 사용

same-topic family
→ topic_slug equality로 판정
```

---

# 6. Derived / NOT STORED Fields

다음 값은 canonical manifest record에 저장하지 않는다.

## 6.1 `is_superseded`

loader가 전체 manifest를 스캔하여 파생한다.

```
is_superseded(document_id) =
∃ record x:
x.supersedes == document_id
```

## 6.2 `parse_status`

저장하지 않는다.

이 값은 document의 속성이 아니라 특정 parser/run의 실행 결과다.

```
parser A → FAILED
parser B → SUCCESS
```

처럼 run에 따라 달라질 수 있으므로 run-level owner가 소유한다.

## 6.3 `benchmark_eligible`

저장하지 않는다.

Benchmark eligibility는 특정 benchmark run과 parser capability에 따라 결정되므로 run-level owner가 소유한다.

## 6.4 `corpus_version`

manifest record에 저장하지 않는다.

`corpus-scope.yaml`이 유일 owner다.

---

# 7. Corpus Membership ≠ Benchmark Eligibility

Corpus에 등록된 문서와 특정 benchmark run에서 실제 사용하는 문서는 동일하지 않을 수 있다.

```
Corpus membership
≠
Benchmark eligibility
```

예를 들어 HWP/HWPX 문서는:

```
manifest.jsonl
→ 등재 가능

raw/
→ 원본 보존

현재 parser가 HWP/HWPX 미지원
→ 해당 benchmark run에서는 제외 가능
```

이 제외 상태를 `manifest.jsonl`에 `parse_status` 또는 `benchmark_eligible`로 저장하지 않는다.

Benchmark inclusion/exclusion과 실행 결과는 Run Manifest / Benchmark Plan이 소유한다.

---

# 8. Corpus-Level Temporal Identifiability

## 8.1 목적

Temporal confusion 가능성이 corpus 구조만으로 이미 드러나는 문서군은 Golden Dataset 라벨링 이전에 서로 구별 가능한 temporal anchor를 가져야 한다.

이 규칙은 미래의 `temporal_conflict` hard-negative label을 미리 추측하지 않는다.

즉 다음과 같은 순환을 만들지 않는다.

```
manifest 작성
→ 아직 존재하지 않는 Golden Dataset hard-negative label에 의존
→ validation
```

대신 manifest 작성 시점에 판정 가능한 정보만 사용한다.

## 8.2 Manifest-Local Trigger

다음 중 하나라도 만족하는 문서는 temporal identifiability 대상이다.

```
A. supersedes ≠ null

OR

B. 동일 `topic_slug` 값을 가진 다른 document가 corpus에 존재
```

두 조건 모두 manifest/corpus scan만으로 판정 가능하다.

### A. Revision Chain

`supersedes != null`이면 해당 문서는 revision/version relation에 참여한다.

예:

```
academic-calendar-2026-0409
supersedes:
academic-calendar-2026-0312
```

### B. Same-Topic Document Family

같은 `topic_slug` 값을 공유하는 여러 문서는 연도, 학기, 개정 시점 등에서 서로 혼동 가능한 후보가 될 수 있다. Same-topic family 판정은 `document_id` 문자열 추론이 아니라 `topic_slug` equality로 수행한다.

예:

```
admission-guide-2025
admission-guide-2027
```

이는 향후 temporal hard negative가 될지를 확정하는 label이 아니라, **등록 시점에서 temporal 구별 가능성을 선보장하기 위한 proxy**다.

## 8.3 Reliable Temporal Anchor Requirement

위 trigger에 걸린 same-topic document family 또는 revision chain은 **서로 pairwise temporal distinguishable**해야 한다.

Same-topic family의 임의의 두 문서 `d_i`, `d_j`에 대해 다음이 성립해야 한다.

```
∀ d_i, d_j ∈ family, i ≠ j
→ distinguishable(d_i, d_j) = true
```

즉 family 전체에 anchor 하나만 존재하는 것으로는 충분하지 않다.

각 문서는 자신의 temporal scope/version position을 나타내는 유효한 reliable temporal anchor를 가져야 하거나, `supersedes` chain 등 관계 정보만으로 두 문서의 version ordering이 결정 가능해야 한다.

사용 가능한 anchor의 예:

```
target_academic_year
published_at
supersedes relation
explicit revision/version metadata
기타 신뢰 가능한 corpus metadata
```

### Anchor Availability

Anchor field가 schema에 존재하는 것만으로는 유효한 temporal anchor로 보지 않는다.

실제 **non-null / usable value**가 존재해야 한다.

예:

```
published_at = null
→ published_at anchor unavailable

target_academic_year = null
→ target_academic_year anchor unavailable
```

따라서 특정 문서의 `target_academic_year`, `published_at`, `supersedes`, revision metadata 등이 모두 temporal 위치를 구별하는 데 사용할 수 없다면, 해당 family는 temporal identifiability를 만족하지 않는다.

특정 하나의 field를 전역적으로 필수화하지 않는다.

필요한 것은 특정 column의 존재가 아니라:

```
family 내 모든 relevant document pair의
temporal scope/version을 구별할 수 있는
reliable non-null/usable anchor 또는 ordering relation
```

이다.

### Co-published Records (같은 게시글의 본문과 첨부)

한 공식 게시글의 본문 snapshot(`TXT`, `source_attachment_name = null`)과 그 게시글의 첨부파일들은 서로를 대체하는 version이 아니라 **함께 게시된 보완 문서**다. 같은 게시 시점에 속하므로 temporal anchor로 서로를 구별할 수 없고, 구별할 필요도 없다. 두 record가 다음을 **모두** 만족하면 co-published pair이며, 그 pair는 pairwise temporal distinguishability 판정에서 구별 가능한 것으로 본다.

```
co_published(d_i, d_j) =
    d_i.source_url == d_j.source_url                          (같은 공식 게시글, 문자열 그대로)
  ∧ d_i.source_attachment_name != d_j.source_attachment_name  (서로 다른 source. null = 본문도 하나의 값)
  ∧ d_i.published_at = d_j.published_at ≠ null                (같은 게시 시점이 확인됨)
```

- **같은 source의 두 record는 version이다.** 본문 snapshot 둘(둘 다 `null`), 또는 같은 첨부 이름 둘은 co-published가 아니며 기존 규칙(`target_academic_year`, `published_at`, `supersedes`)으로 구별되어야 한다. 게시글 수정으로 생긴 새 본문·새 첨부는 `supersedes`로 이전 record에 잇는다.
- 첨부가 여러 개여도 같다: 본문과 각 첨부, 첨부끼리 모두 co-published다.
- 이 예외는 공식 게시글에만 쓴다. 정적 웹페이지 snapshot은 대개 `published_at`이 `null`이라 해당하지 않으며, 같은 `source_url`의 다른 snapshot은 version이다(§4.1 "정적 웹페이지 snapshot").
- 이 예외는 pair 판정 하나만 바꾼다. `supersedes`의 의미, M5·M6, `is_superseded` 파생, 서빙의 active selection은 바뀌지 않는다. co-published record끼리는 `supersedes`로 잇지 않는다(대체 관계가 아니다).
- 남는 위험: 게시글 수정 때 첨부 **이름이 바뀐** 대체 파일은 이름이 달라 co-published로 판정된다. 대체라면 등록하는 사람이 `supersedes`를 명시해야 한다.

## 8.4 Golden Dataset V6-A와의 역할 분리

`corpus-manifest-spec`과 Golden Dataset Specification V6-A는 서로 다른 layer를 검증한다.

```
Corpus Manifest Spec
→ corpus-level 선보장
→ 혼동 가능한 document family가 temporal하게 구별 가능한가?

Golden Dataset Spec V6-A
→ label-level 검증
→ 특정 hard-negative의 temporal_conflict=true 라벨이
  available anchor로 정당화되는가?
```

즉:

```
corpus-level identifiability
→ corpus-manifest-spec owner

hard-negative annotation justification
→ golden-dataset-spec V6-A owner
```

이 분리로 Golden Dataset 라벨링 결과에 manifest validation이 역으로 의존하는 순환을 피한다.

---

# 9. Validation Invariants

편의를 위해 manifest validation 규칙을 M-series로 정의한다.

## M1. Document ID Uniqueness

동일 corpus package 안에서 `document_id`는 unique해야 한다.

중복은 ERROR다.

## M2. Document ID Immutability

한 번 Golden Dataset 또는 기타 evaluation artifact에서 참조된 `document_id`는 title/metadata 정정을 이유로 변경하지 않는다.

변경이 필요한 경우 기존 ID의 의미를 재사용하지 않고 migration/versioning 절차를 별도로 적용한다.

## M3. Source Type Validity

`source_type`은 다음 enum 중 하나여야 한다.

```
PDF | HTML | HWP | HWPX | TXT
```

## M4. target_academic_year Null Semantics

`target_academic_year = null`은 N/A만 의미한다.

"모름", "아직 확인 안 함", parsing 실패를 나타내는 값으로 사용하면 ERROR다.

## M5. Supersedes Referential Integrity

`supersedes`가 non-null이면 해당 `document_id`는 동일 corpus package의 manifest에서 resolve되어야 한다.

자기 자신을 `supersedes`할 수 없다.

## M6. Supersedes Cycle Prohibition

`supersedes` relation은 cycle을 만들 수 없다.

예:

```
A supersedes B
B supersedes A
```

는 ERROR다.

## M7. Temporal Identifiability

다음 trigger에 걸린 document/document family:

```
supersedes ≠ null
OR
same topic_slug document exists
```

는 **pairwise temporal distinguishability**를 만족해야 한다.

Same-topic family의 임의의 두 문서 `d_i`, `d_j`는 서로의 temporal scope 또는 version ordering을 구별할 수 있어야 한다.

다음 중 하나 이상으로 구별 가능해야 한다.

- 각 문서의 non-null / usable `target_academic_year`
- 각 문서의 non-null / usable `published_at`
- `supersedes` chain
- explicit revision/version metadata
- 기타 신뢰 가능한 corpus metadata

family에 anchor가 단 하나 존재한다는 이유만으로는 통과하지 않는다.

단, §8.3의 co-published pair(같은 `source_url`, 서로 다른 `source_attachment_name`, 같은 non-null `published_at`)는 구별 가능한 것으로 본다. 같은 source의 두 record(본문 snapshot 둘, 같은 첨부 이름 둘)는 여기에 해당하지 않는다.

두 문서 중 하나 이상의 temporal position을 판별할 수 없어 pairwise 구별이 불가능하면 ERROR다.

## M8. Derived-State Non-Duplication

다음 run-/derived-level 상태를 canonical manifest에 중복 저장하지 않는다.

```
is_superseded
parse_status
benchmark_eligible
corpus_version
```

## M9. Topic Slug Consistency

`topic_slug`는 lowercase kebab-case여야 한다.

`document_id`는 해당 `topic_slug`를 semantic prefix로 사용해야 한다.

Same-topic family 판정은 `document_id` 문자열 추론이 아니라:

```
record_a.topic_slug == record_b.topic_slug
```

로 수행한다.

`topic_slug` 값이 비어 있거나 naming contract와 일치하지 않으면 ERROR다.

## M10. Raw Source Integrity & Recoverability

각 manifest record의 `local_path`는 존재하는 raw source와 1:1로 대응해야 한다.
로컬 source가 존재하면 실제 byte 크기와 SHA-256은 각각 `size_bytes`, `sha256`과 일치해야 한다.

`raw/`를 버전 관리에서 제외하는 경우 다음 값과 동작이 모두 제공되어야 한다.

- 재수집 가능한 공식 `source_url`
- 첨부 source를 결정론적으로 선택하는 `source_attachment_name`. 단, 게시글 또는 정적 웹페이지의 본문 snapshot
  (`source_type = TXT`, 첨부 유무와 무관)은 `null`이며 재수집 대상이 아니다. `null`은 `TXT` 외의 `source_type`에서는 ERROR다.
  비어 있지 않은 string도 null도 아닌 값(빈 문자열, 숫자 등)은 모든 형식에서 ERROR다.
- byte identity를 검증하는 `sha256`과 `size_bytes`
- 다운로드 후 integrity mismatch에서 fail-closed하는 fetch/validation 도구

누락 파일, 미등록 raw 파일, size mismatch, checksum mismatch, 모호하거나 찾을 수 없는 첨부파일은 ERROR다.

---

# 10. Non-Goals

Corpus Manifest Specification은 다음을 목표로 하지 않는다.

- Golden Dataset evidence semantics 정의
- hard-negative / partial / sufficient role 결정
- `temporal_conflict` label 결정
- parser capability 결정
- HWP/HWPX/TXT parsing 지원 여부 결정
- benchmark run 포함 문서 결정
- embedding/search/chunking 기술 선택
- retrieval metric 결정
- difficulty/challenge label 저장
- parser execution result를 canonical corpus metadata로 저장

---

# Open Authoring Tasks

아래 항목은 실제 pilot corpus 값을 채우면서 검증하거나 후속 결정한다.

- [ ]  `document_id` naming rule을 실제 pilot 문서 전체에 적용해 충돌 여부 확인
- [ ]  실제 pilot 문서 전체에 `topic_slug`를 부여하고 family grouping이 의도와 일치하는지 확인
- [ ]  `corpus-scope.yaml` 실제 값 작성
- [ ]  `manifest.jsonl` 실제 document records 작성
- [ ]  3.12 / 4.09 학사일정의 `supersedes` 관계 확인
- [ ]  같은 topic-slug를 공유하는 연도별 문서군 확인
- [ ]  M7 temporal identifiability를 실제 corpus로 검증
- [x]  multi-group 후보 원문 확인: 2025 여름방학 공사 안내 가정통신문은 `2025-07-24` 종업식만 명시하여 여름방학 시작일의 독립 sufficient evidence로 채택하지 않음. 2026 일정 변경 안내의 본문은 `2026-07-24` 여름방학 시작을 명시하지만 첨부 원본은 가정통신문이 아닌 `2026.06.18` 개정 연간 학사일정이므로 `academic-calendar` 개정본으로 분류함.
- [ ]  Run Manifest에서 benchmark eligibility / parser result contract 작성
