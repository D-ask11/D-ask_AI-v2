# Golden Dataset Specification

# 1. Purpose & Scope

## 1.1 이 문서가 소유하는 것

이 문서는 다음 항목의 **single source of truth**다.

- `GoldenItem` canonical schema
- `question_type` taxonomy / allowed values
- `evidence_groups` semantics
- `evidence_group = minimal sufficient set`
- group 간 OR
- group 내부 implicit AND
- evidence anchor tier
    - `document_id` canonical
    - `page`, `quote` conditional locator
- `evidence_form`
- `partial_evidence_items`
- `hard_negatives`
- `temporal_conflict`
- `scope_mismatch_note`
- `query_temporal_resolution`
- `answerable` derived rule
- K와 독립적인 `sufficient(retrieved_document_ids)` predicate
- dataset validation invariants
- dataset versioning / re-baseline rule

## 1.2 이 문서가 소유하지 않는 것

다음 항목은 이 문서에서 결정하지 않는다.

- `K`
- `Sufficiency@K` aggregation
- Document Recall@K
- MRR
- Quote Hit@K aggregation
- embedding model
- search store
- parser
- chunking strategy
- benchmark execution configuration
- run manifest values
- difficulty grade
- retrieval challenge score
- system EvidenceDecision threshold
- Agent / Tool Calling evaluation

이 항목은 각각 Retrieval Benchmark Plan, ADR, Run Manifest 등의 별도 문서가 소유한다. Difficulty / challenge score는 다음과 같이 명시적으로 분리한다.

```
정의와 산출 규칙       → Retrieval Benchmark Plan
실제 item별/aggregate 값 → Benchmark Result Artifact
Golden Dataset 저장     → 금지
Run Manifest 저장        → 금지
```

---

# 2. GoldenItem Schema

```
GoldenItem
├─ id
├─ query
├─ question_type
├─ query_temporal_resolution
├─ diagnostic_tags[]?
│
├─ evidence_groups[]
│   └─ items[]
│       ├─ document_id
│       ├─ page?
│       ├─ quote?
│       ├─ semantic_note?
│       └─ evidence_form
│
├─ partial_evidence_items[]?
│   └─
│       ├─ document_id
│       ├─ page?
│       ├─ quote?
│       ├─ semantic_note?
│       └─ evidence_form
│
├─ hard_negatives[]?
│   └─
│       ├─ document_id
│       ├─ temporal_conflict
│       └─ scope_mismatch_note?
│
├─ reference_answer
├─ required_facts[]
└─ forbidden_claims[]
```

## 2.0 v1 JSON representation contract

실행 가능한 구조 계약은 [Golden v1 JSON Schema](../../evaluation/schemas/golden-dataset-v1.schema.json)다.
이 문서의 canonical 의미를 JSON Schema Draft 2020-12로 표현한다.

- 모든 canonical 문자열은 JSON string이며 공백 아닌 문자를 최소 하나 포함한다. enum은 해당 정의를 따른다.
- 명시적 `null`은 모든 Golden canonical field에서 금지한다. required field는 유효한 non-null 값이 필수이며 optional 값이 없으면 key를 생략한다.
- GoldenItem, evidence group, sufficient/partial evidence, hard negative object는 모두 `additionalProperties: false`다. v1에는 임의 metadata extension object가 없다.
- `id`, `query`, `reference_answer`는 필수 문자열이다. `question_type`은 §2.1 enum의 필수 문자열이고 `query_temporal_resolution`은 필수 boolean이다.
- `evidence_groups`, `required_facts`, `forbidden_claims`는 필수 배열이다. `diagnostic_tags`, `partial_evidence_items`, `hard_negatives`는 선택 배열이며 생략과 빈 배열 모두 허용한다.
- 위 배열은 모두 빈 배열을 허용한다. 단, 존재하는 evidence group의 필수 `items` 배열은 최소 1개 evidence object를 포함한다.
- `required_facts`, `forbidden_claims`, `diagnostic_tags`의 원소는 문자열이다. diagnostic vocabulary를 새 enum으로 제한하지 않으며 §2.4의 파생 상태 금지는 semantic inspector가 검사한다.
- evidence object의 `document_id`는 필수 문자열, `evidence_form`은 필수 §4.3 enum이다. `quote`와 `semantic_note`는 문자열이며 required 여부는 §4.4/§4.5를 따른다.
- hard negative의 `document_id`는 필수 문자열, `temporal_conflict`는 필수 boolean, `scope_mismatch_note`는 선택 문자열이다. §V6-B의 조건부 필수 검사는 semantic inspector가 소유한다.

Schema는 shape/type/enum/문자열/배열과 §4.4의 구조적 locator 조건을 검사한다.
Semantic inspector는 V1–V9, document 참조, 실제 locator 정확성, temporal justification과 source review를 소유한다.
기존 직접 호출용 inspector의 representation guard는 방어적 호환 검사로 유지하며 별도 계약 owner가 아니다.
Schema 통과는 canonical publication 승인이 아니다.

## 2.1 `question_type`

`question_type`은 질문이 답을 요구하는 **학교 업무·정보 영역(subject domain)**을
나타내는 필수 단일 라벨이다. 이 taxonomy와 허용값의 canonical owner는 이 문서다.
v1의 허용값은 다음과 같다.

| 값 | 의미 | 포함 기준 |
|---|---|---|
| `ACADEMIC_SCHEDULE` | 학교의 연간 학사 운영과 행사 일정 | 학사일정에 속하는 시험, 캠프, 방학, 등교·퇴소 등의 시기 또는 변경 내용이 질문의 주 대상 |
| `ADMISSION` | 신입생 입학전형과 입학 관련 행사 | 지원·서류 제출·전형·합격 발표·입학 전 오리엔테이션이 질문의 주 대상 |
| `CURRICULUM` | 정규 교육과정 편성과 교과 이수 | 교과목, 학점, 학년·학기 배정 등 정규 교육과정이 질문의 주 대상 |
| `AFTERSCHOOL_PROGRAM` | 방과후학교 프로그램의 운영과 비용·지원 | 방과후 강좌, 수강료, 운영 상태, 자유수강권이 질문의 주 대상 |
| `STUDENT_LIFE` | 학생의 일상생활과 생활시설 운영 | 기숙사·생활관의 일과, 생활 규칙 또는 시설 이용이 질문의 주 대상 |

라벨은 답의 **주 대상(subject)**으로 선택한다. 질문 문구의 의문사, 답변 값의 자료형,
근거 문서의 파일 종류나 corpus `topic_slug`만으로 선택하지 않는다. 여러 문서가 서로
다른 topic에 속하더라도 질문이 요구하는 답의 주 대상이 하나라면 그 영역을 사용한다.
예를 들어 학사일정과 입학전형 요강이 모두 최종 합격자 발표일을 뒷받침해도 주 대상은
입학전형 결과이므로 `ADMISSION`이다.

한 질문이 서로 독립적인 두 영역의 답을 동시에 요구하여 주 대상을 하나로 정할 수
없다면 `OTHER` 또는 임의의 복합 label을 만들지 않는다. 질문을 의미를 보존하는 독립
GoldenItem으로 분리할 수 있는지 검토하고, 분리할 수 없으면 authoring review 대상으로
남긴다. 단순히 날짜·시각·장소처럼 한 사건의 여러 속성을 함께 묻는 것은 영역이 여러
개인 것이 아니다. 현재 enum에 없는 새로운 학교 업무 영역도 `STUDENT_LIFE`에 포괄하지
않고 taxonomy의 versioned additive change가 필요한지 검토한다.

### Boundary

`question_type`은 다음 축을 저장하지 않으며 이들로부터 파생되지 않는다.

- `evidence_form` (`PROSE | TABLE | LIST`)
- `query_temporal_resolution` 또는 `hard_negatives[].temporal_conflict`
- answerability, partial evidence, hard negative 존재 여부
- difficulty/challenge, lexical 특성, retrieval 성능
- single/multi-document 또는 evidence group 구조
- parser, chunking, search store 같은 구현 정보

Benchmark는 `question_type`별 결과를 diagnostic slice로 집계할 수 있다. 다만 slice의
aggregation과 사용 규칙은 Retrieval Benchmark Plan이 소유하며, small-n slice를 후보
탈락·선정의 독립적 근거로 사용하지 않는 제한도 그대로 적용한다.

## 2.2 `query_temporal_resolution`

질문 자체가 상대적 시간 표현의 해소를 요구하는지를 나타내는 수동 라벨이다.

예:

```
"다음 주"
"올해"
"이번 학기"
"이번 달"
```

이 필드는 **query-side temporal interpretation**만 나타낸다.

Corpus에 존재하는 다른 연도/개정본과의 충돌은 `hard_negatives[].temporal_conflict`에서 표현한다.

---

## 2.3 `required_facts`

v1에서는 generation evaluation용 flat list로 둔다.

각 fact와 특정 `evidence_group` 또는 evidence item을 연결하는 provenance mapping은 v1에서 강제하지 않는다.

Judge / generation evaluation architecture가 확정된 이후 별도 확장을 검토한다.

---

## 2.4 `diagnostic_tags`

`diagnostic_tags`는 다른 canonical field에서 **기계적으로 파생할 수 없는 수동 diagnostic observation**만 저장할 수 있다.

다음과 같이 이미 다른 canonical field에서 파생 가능한 상태는 저장하지 않는다.

```
ANSWERABLE
UNANSWERABLE
HAS_PARTIAL_EVIDENCE
HAS_HARD_NEGATIVE
TEMPORAL_CONFUSION
```

예를 들어 `partial_evidence_items != []`에서 이미 알 수 있는 상태를 다시 `PARTIAL_EVIDENCE` tag로 저장하지 않는다.

원칙:

```
diagnostic_tags MUST NOT duplicate
a state mechanically derivable from canonical fields.
```

---

## 2.5 `difficulty`

v1 canonical field로 저장하지 않는다.

다음은 benchmark output 또는 derived analysis view다.

```
difficulty
challenge_features
retrieval_characteristics
lexical_overlap_score
```

이 값들의 정의와 산출 규칙은 Retrieval Benchmark Plan이 소유하고, 실제 산출값은 Benchmark Result Artifact에 저장한다. Golden Dataset과 Run Manifest의 canonical field로 저장하지 않는다.

---

# 3. Evidence Semantics

## 3.1 Minimal Sufficient Set

`evidence_group` 하나는 하나의 **minimal sufficient set**이다.

즉 해당 group의 모든 evidence document가 존재하면 그 group만으로 질문에 답하는 데 필요한 근거가 충분하다.

---

## 3.2 Group 내부 관계

group 내부 item은 모두 암묵적 AND 관계다.

```
G = {A, B}

의미:

A AND B
```

별도의 `mode` 필드는 존재하지 않는다.

---

## 3.3 Group 간 관계

여러 `evidence_group`은 OR 관계다.

```
G1 = {A, B}
G2 = {C}
```

의미:

```
(A AND B) OR C
```

따라서 하나의 group만 완전히 만족해도 sufficient하다.

---

## 3.4 `ANY` mode를 사용하지 않는 이유

minimal sufficient set 정의상 group 내부 `ANY`는 필요 없다.

```
{A, B}, ANY
```

는 다음과 동일하다.

```
{A}
OR
{B}
```

따라서 v1 schema에는 group-level `mode`를 두지 않는다.

---

## 3.5 Partial Evidence

`partial_evidence_items`는 다음을 의미한다.

- 질문과 관련된 정보를 제공함
- 현재 문서 하나만으로는 sufficient하지 않음
- 어떤 `evidence_group`에도 소속되지 않음

중요:

```
partial_evidence_items 존재
≠
answerable=false
```

Partial evidence는 answerable item에서도 존재할 수 있다.

예:

```
evidence_groups:
  - {C}

partial_evidence_items:
  - A
```

여기서 `C`는 완전한 alternative sufficient set이고, `A`는 다른 답 경로의 불완전한 관련 문서일 수 있다.

따라서 다음 파생은 금지한다.

```
partial exists
→ answerable = false
```

---

## 3.6 Hard Negative

`hard_negative`는 질문과 높은 관련성을 가지지만, 해당 질문의 **target scope에서 evidence로 안전하게 채택할 수 없는 문서**다.

판단 기준은 다음이다.

```
이 문서가 질문의 target scope에 대해
안전하게 올바른 정보를 기여하는가?
```

### Partial

질문의 target scope에 대해 올바른 정보를 기여하지만 단독으로 sufficient하지 않으면:

```
partial_evidence
```

### Hard Negative

문서에 temporal/entity/scope mismatch가 존재하여 이를 evidence로 사용하면 잘못되거나 오도하는 답을 만들 위험이 있으면:

```
hard_negative
```

대표적인 scope mismatch:

```
다른 학년도
다른 개정판
다른 학과
다른 대상 학년
다른 모집 전형
```

---

## 3.7 Partial vs Hard Negative Tiebreak

한 문서가 일부 동일한 정보를 공유하더라도 target scope mismatch가 존재하면 **hard_negative를 우선한다.**

예:

```
질문:
"2027학년도 입학전형 원서 제출 방법은?"

문서:
2025학년도 입학전형 요강
```

일부 제출 절차가 동일하더라도 문서 전체의 적용 범위가 2025학년도라면:

```
hard_negative
temporal_conflict = true
```

로 라벨링한다.

원칙:

```
"맞는 문장이 일부 존재하는가?"
보다

"이 문서를 현재 query의 evidence로
안전하게 채택할 수 있는가?"
를 우선한다.
```

애매할 경우:

```
hard_negative 우선
```

---

# 4. Anchor Tiers

## 4.1 Canonical Anchor

`document_id`만 canonical evidence anchor다.

```
document_id
= REQUIRED
= canonical
```

다음은 v1 canonical ground truth로 사용하지 않는다.

```
chunk_id
parsed char span
parser-specific offset
```

---

## 4.2 Conditional Locators

### `page`

```
OPTIONAL
```

type은 positive integer이며 minimum은 1이다. 원본 source container에서 evidence가 위치한
1-based physical page index를 의미한다. 예를 들어 PDF의 세 번째 물리 페이지는 `page: 3`이다.
인쇄된 쪽번호나 `"iii"`, `"3-4"`, `"appendix-a"` 같은 문자열은 저장하지 않는다.
신뢰할 수 있는 physical page 위치를 확인할 수 없는 source에서는 필드를 생략한다.
이것은 locator 표현 계약이며 page 확인 방법이나 parser 구현 전략을 결정하지 않는다.

### `quote`

```
CONDITIONAL
```

원문 evidence를 사람이 검증하거나 quote-based diagnostic을 수행하기 위한 locator다.

### `semantic_note`

```
CONDITIONAL
```

quote로 안정적으로 표현하기 어려운 evidence를 사람이 식별할 수 있도록 돕는 locator다.

---

## 4.3 `evidence_form`

v1 기본 값:

```
PROSE
TABLE
LIST
```

향후 pilot 결과에 따라 확장 가능하다.

---

## 4.4 Sufficient Evidence Locator Rules

### PROSE / LIST

```
document_id      REQUIRED
evidence_form    REQUIRED
quote            REQUIRED
page             OPTIONAL
semantic_note    OPTIONAL
```

### TABLE

```
document_id      REQUIRED
evidence_form    REQUIRED
quote            OPTIONAL
page             OPTIONAL
semantic_note    REQUIRED
```

TABLE에 quote를 강제하지 않는다.

이유:

- table serialization 방식은 parser에 따라 달라질 수 있음
- parser가 아직 결정되지 않음
- Golden Dataset이 특정 table serialization을 선가정하면 ADR-002보다 먼저 parser semantics를 결정하는 결과가 됨

따라서 TABLE에서는 `semantic_note`를 필수 텍스트 locator로 사용한다.

---

## 4.5 Partial Evidence Locator Rules

```
document_id      REQUIRED
evidence_form    REQUIRED
page             OPTIONAL
quote            OPTIONAL
semantic_note    OPTIONAL
```

---

# 5. Sufficiency Predicate

> 이 섹션에는 `K`가 들어가지 않는다.
> 

입력:

```
retrieved_document_ids
```

정의:

```
sufficient(retrieved_document_ids) = true

iff

∃ evidence_group g:
doc_ids(g) ⊆ retrieved_document_ids
```

즉 Golden Dataset의 evidence group 중 하나라도 retrieved document set에 완전히 포함되면 sufficient하다.

이 predicate는 다음을 결정하지 않는다.

```
Top-K
K 값
ranking metric
system EvidenceDecision
classifier threshold
```

`Sufficiency@K`는 Retrieval Benchmark Plan에서 이 predicate에 Top-K document set을 입력하여 정의한다.

---

# 6. Derived Properties

Derived property는 canonical dataset에 중복 저장하지 않는 것을 원칙으로 한다.

---

## 6.1 `answerable`

```
answerable =
evidence_groups.length > 0
```

즉:

```
evidence_groups != []
→ answerable = true

evidence_groups == []
→ answerable = false
```

`answerable`을 별도 수동 field로 저장하지 않는다.

---

## 6.2 Partial Evidence와 Answerability

다음 파생은 존재하지 않는다.

```
partial_evidence_items != []
→ answerable = false
```

Partial evidence는 answerable item과 unanswerable item 모두에 존재할 수 있다.

---

## 6.3 `evidence_count`

필요 시 loader가 파생한다.

```
evidence_count =
min(|doc_ids(group)|)
```

---

## 6.4 `confusable_documents`

```
confusable_documents =
hard_negatives가 비어 있지 않음
```

---

## 6.5 `temporal_confusion`

```
temporal_confusion =
∃ hard_negative:
temporal_conflict == true
```

---

## 6.6 `is_superseded`

Corpus manifest의 `supersedes` 관계에서 loader가 파생한다.

별도 canonical field로 저장하지 않는다.

---

## 6.7 Difficulty / Challenge Characteristics

다음 값은 canonical dataset에 저장하지 않는다.

```
difficulty
challenge_features
retrieval_characteristics
lexical_overlap_score
```

Benchmark 분석 단계에서 Retrieval Benchmark Plan의 규칙에 따라 파생하며, 실제 값은 Benchmark Result Artifact에 저장한다. Golden Dataset과 Run Manifest에는 저장하지 않는다.

---

# 7. Validation Invariants

편의를 위해 다음 집합을 정의한다.

```
S =
union(all evidence_group document_ids)

P =
set(partial_evidence_items.document_id)

H =
set(hard_negatives.document_id)
```

---

## V1. No Subset

어떤 evidence group도 다른 evidence group의 부분집합이어서는 안 된다.

```
G_i ⊆ G_j
```

이며 두 집합이 동일하지 않다면 `G_j`는 minimal sufficient set이 아니다.

Validation error로 처리한다.

---

## V2. No Duplicate Evidence Groups

동일한 `document_id` 집합을 가진 evidence group을 중복 저장하지 않는다.

중복은 validation error 또는 normalization 대상으로 처리한다.

V2는 **group-level duplicate**만 소유한다. 역할 목록 내부의 `document_id` 중복은 V9가 소유한다.

---

## V3. Answerability Consistency

```
answerable
≡
evidence_groups가 비어 있지 않음
```

`answerable`은 저장 field가 아니라 derived property다.

---

## V4. Hard Negative Disjointness

hard negative는 sufficient evidence document와 겹칠 수 없다.

```
S ∩ H = ∅
```

동일 document가 한 GoldenItem에서 sufficient evidence와 hard negative 역할을 동시에 가질 수 없다.

Validation error다.

---

## V5. Partial Evidence Disjointness

partial evidence는 sufficient evidence document와 겹칠 수 없다.

```
S ∩ P = ∅
```

기존 다음 형태는 허용하지 않는다.

```
evidence_groups:
  - {A, B}

partial_evidence_items:
  - A
```

`A`의 evidence 역할은 이미 sufficient group 안에서 기록되어 있으므로 partial에 다시 기록하지 않는다.

Canonical partial scenario의 한 예:

```
이상적인 답에 A+B가 필요하지만
B가 corpus에 존재하지 않음

evidence_groups = []
partial_evidence_items = [A]

→ answerable = false
```

단, 이것은 partial의 유일한 시나리오가 아니다.

Answerable item에서도 group에 포함되지 않는 별도 partial document가 존재할 수 있다.

---

## V6. Hard Negative Justification

모든 hard negative는 왜 해당 query의 evidence로 안전하지 않은지 설명 가능해야 한다.

### V6-A. Temporal Hard Negative Validation

`temporal_conflict = true`인 hard negative에 대해 validator는 **사용 가능한 신뢰 가능한 temporal anchor가 존재하는 경우에만** machine validation을 수행한다.

Temporal conflict validation은 특정 하나의 metadata field가 반드시 존재한다고 가정하지 않는다.

대신 temporal relation을 정당화하거나 검증할 수 있는 **최소 하나 이상의 reliable temporal anchor**가 존재해야 한다.

사용 가능한 anchor의 예:

- document title
- `target_academic_year`
- `published_at`
- `supersedes` relation
- explicit revision/version metadata
- parser-produced text
- 기타 corpus metadata

Validation 결과는 다음 세 상태로 구분한다.

```
1. anchor available + temporal conflict confirmed
   → PASS

2. anchor available + temporal conflict not confirmed
   → WARNING

3. reliable temporal anchor unavailable
   → N/A
```

`WARNING`은 검증 입력이 존재했지만 temporal conflict를 확인하지 못했다는 의미다.

`N/A`는 검증에 필요한 신뢰 가능한 temporal anchor 자체가 없어 해당 machine check를 수행할 수 없다는 의미다.

따라서:

```
WARNING ≠ N/A
```

동일 학년도 내 개정본 conflict처럼 단순한 연도 token 차이가 존재하지 않는 경우가 있으므로, machine validation 실패만으로 annotation을 validation error로 처리하지 않는다.

quote-dependent validator를 별도로 사용하는 경우, 필요한 quote locator가 존재하지 않는 항목은 V7의 N/A 규칙을 따른다.

---

### V6-B. Non-Temporal Hard Negative

```
temporal_conflict = false
```

이면:

```
scope_mismatch_note
```

가 반드시 존재해야 한다.

```
temporal_conflict = false
AND
scope_mismatch_note is empty

→ ERROR
```

Non-temporal mismatch의 taxonomy는 v1에서 enum으로 강제하지 않는다.

---

### V6-C. `scope_mismatch_note` Authoring Rule

`scope_mismatch_note`는 문서 요약이 아니다.

다음만 최소한으로 기록한다.

```
query ↔ document 사이의 scope mismatch
```

좋은 예:

```
질문은 인공지능소프트웨어과 교육과정을 묻지만
이 문서는 임베디드소프트웨어과 교육과정이다.
```

```
질문은 2학년 대상 안내를 묻지만
이 문서는 1학년 대상이다.
```

나쁜 예:

```
이 문서는 1학년 대상이며 3월에 게시되었고
방과후학교 수강 신청 방법과 비용을 설명한다.
```

원칙:

```
Record the mismatch,
not a summary of the document.
```

---

## V7. TABLE Quote Diagnostic Availability

다음 item은:

```
evidence_form = TABLE
AND
quote is absent
```

quote-dependent diagnostic에서 `miss`가 아니라:

```
N/A
```

로 분류한다.

대상 예:

```
Quote Hit
quote-string-based temporal token validation
기타 quote-dependent diagnostic
```

원칙:

```
N/A ≠ miss
```

Benchmark loader는:

- TABLE-no-quote item을 quote diagnostic 분모에서 제외
- 제외된 item 수를 별도 보존
- quote coverage를 별도 계산 가능하게 유지

해야 한다.

구체적인 aggregation은 Retrieval Benchmark Plan이 소유한다.

---

## V8. Evidence Role Mutual Exclusivity

한 GoldenItem 안에서 document는 다음 역할 중 둘 이상을 동시에 가질 수 없다.

```
1. sufficient evidence
2. partial evidence
3. hard negative
```

따라서:

```
S ∩ P = ∅
S ∩ H = ∅
P ∩ H = ∅
```

즉 세 역할은 pairwise disjoint다.

### Ownership Note

V4가 소유하는 관계:

```
S ∩ H = ∅
```

V5가 소유하는 관계:

```
S ∩ P = ∅
```

다음 관계는 V4와 V5 어느 쪽에도 포함되지 않는다.

```
P ∩ H = ∅
```

따라서 `P ∩ H = ∅` 검증은 **V8이 유일하게 소유한다.**

V8은 단순히 V4/V5를 재진술하는 summary invariant가 아니다.

### Document-Level Role Invariance

한 `GoldenItem` 안에서 하나의 `document_id`는 정확히 하나의 역할만 가진다.

```
sufficient
OR
partial
OR
hard_negative
```

동일한 `document_id`가 서로 다른 `evidence_group`에 공유되는 것은 허용되지만, 그 공유는 **항상 sufficient 역할 내부에서만** 일어난다.

예:

```
G1 = {A, B}
G2 = {A, C}
```

에서 `A`는 두 alternative sufficient path의 공통 evidence로 사용될 수 있다.

반면 같은 GoldenItem 안에서:

```
"이 group에서는 sufficient evidence지만
다른 맥락에서는 hard negative다"
```

와 같은 역할 전환은 표현하지 않는다.

이 직관이 필요하다면 하나의 GoldenItem에 서로 다른 query semantics가 섞였다는 신호로 보고, 질문을 별도의 GoldenItem으로 분리한다.

---

## V9. Role-Internal Document Uniqueness

한 GoldenItem의 동일 역할 컨테이너 내부에서 같은 `document_id`가 중복되어서는 안 된다.

### V9-1. Evidence Group 내부

하나의 `evidence_group` 내부에서 동일 `document_id`는 한 번만 등장할 수 있다.

허용하지 않음:

```
G1 = {A, A, B}
```

### V9-2. Partial Evidence 목록 내부

`partial_evidence_items` 내부에서 동일 `document_id`는 한 번만 등장할 수 있다.

### V9-3. Hard Negative 목록 내부

`hard_negatives` 내부에서 동일 `document_id`는 한 번만 등장할 수 있다.

예를 들어 동일 문서를 temporal 사유와 non-temporal 사유로 별도 레코드 두 개에 중복 저장하지 않는다.

하나의 hard-negative document에 여러 justification 성격이 존재하더라도 document 기준 레코드는 하나다.

### Inter-Group Sharing

동일 `document_id`가 **서로 다른 evidence_group에 등장하는 것은 허용한다.**

예:

```
G1 = {A, B}
G2 = {A, C}
```

는 유효하다.

이는:

```
(A AND B) OR (A AND C)
```

를 나타내는 정상적인 multi-group 구조다.

V9는 `S` 전체 union의 유일성을 요구하지 않는다.

---

# 8. Versioning

## 8.1 v1.x

다음 semantics가 유지되는 동안 동일 major version을 사용할 수 있다.

```
minimal sufficient set 의미
groups OR
group 내부 AND
canonical document anchor
answerability semantics
sufficiency semantics
```

예약되어 있었지만 미정이던 canonical field의 authoring 계약을 최초로 완성하는 것은,
기존에 발행된 값의 의미를 바꾸지 않고 위 core semantics도 유지한다면 v1.x 범위다.
`question_type` taxonomy의 최초 정의는 아직 canonical Golden v1 artifact가 발행되기
전의 Open Authoring Task 완료이므로 v2.0 re-baseline을 요구하지 않는다.

향후 label의 의미 변경, 기존 label의 분할·병합·삭제 또는 동일 문자열의 의미 재사용으로
기존 item의 해석이 달라지면 annotation semantics 변경이므로 §8.2에 따라 major version을
올린다. 새 domain label의 additive 추가도 dataset version을 올리고 기존 benchmark와의
slice 비교 가능성을 검토해야 하며, 기존 label에 억지로 포함시키는 근거가 될 수 없다.

v1.x끼리는 regression comparison을 허용한다.

---

## 8.2 v2.0 Re-baseline

annotation 또는 metric ground-truth semantics가 변경되면 major version을 올린다.

예:

```
parser-stable char/span anchor를 canonical로 승격
table cell locator를 canonical contract로 승격
chunk-level ground truth 도입
fact ↔ evidence provenance 모델 변경
sufficiency 의미 변경
```

이 경우:

```
Golden Dataset v1.x
vs
Golden Dataset v2.0
```

점수를 직접 비교하지 않는다.

v2.0은 새로운 baseline이다.

---

# 9. Non-Goals

Golden Dataset v1은 다음을 목표로 하지 않는다.

- `chunk_id`를 canonical ground truth로 저장
- 특정 parser output char offset을 canonical하게 고정
- EASY / MEDIUM / HARD difficulty 저장
- retrieval benchmark의 `K` 결정
- embedding model 선택
- search store 선택
- parser 선택
- chunking strategy 선택
- benchmark runner 구현 방식 결정
- system EvidenceDecision threshold 결정
- Agent / MCP / Tool Calling 평가
- structured lookup 평가
- 급식 API 데이터를 RAG corpus에 포함
- 시간표 structured data를 RAG corpus에 포함
- NEIS 학사일정 JSON을 RAG corpus에 포함
- `required_facts`와 evidence item을 강제적으로 1:1 매핑
- non-temporal hard-negative taxonomy를 선제적으로 enum화
- corpus manifest field의 nullable/type contract를 정의
- `published_at`을 특정 조건에서 반드시 non-null로 강제
- `target_academic_year`, `published_at`, `supersedes` 중 특정 하나를 temporal anchor로 고정

### Corpus Manifest Ownership Note

Golden Dataset Specification은 temporal hard-negative validation이 **최소 하나 이상의 reliable temporal anchor에 접근 가능해야 한다**는 요구사항만 정의한다.

다음과 같은 corpus manifest 자체의 field contract는 별도 corpus manifest specification이 소유한다.

- `published_at`의 nullable 여부
- `target_academic_year`의 타입 및 `null` 의미
- `supersedes`의 타입 및 관계 규칙
- corpus-level temporal identifiability validation

즉 Golden Dataset Specification은 특정 metadata field 하나의 존재를 강제하지 않고, temporal validation이 가능한 수준의 신뢰 가능한 anchor가 존재해야 한다는 semantic requirement만 소유한다.

---

# Open Authoring Tasks

아래 항목은 아직 미정이며 pilot corpus 관찰 또는 별도 결정 후 작성한다.

- [x]  `question_type` taxonomy 정의 (§2.1)
- [x]  각 field JSON Schema 타입/constraint 작성 (§2.0 및 연결된 schema)
- [ ]  `diagnostic_tags` vocabulary 결정
    - [ ]  다른 canonical field에서 파생 가능한 상태를 tag로 중복 저장하지 않도록 검토
- [ ]  `evidence_form` 추가 유형 필요 여부 검토
- [ ]  TABLE `semantic_note` authoring guideline 예시 추가
- [ ]  `temporal_conflict` machine validation rule 구체화
    - [ ]  학년도 token
    - [ ]  게시일
    - [ ]  개정 관계
    - [ ]  `supersedes` relation 활용 여부
- [ ]  `scope_mismatch_note` pilot 사례 수집
- [ ]  non-temporal hard negative가 충분히 반복되는지 관찰
- [ ]  필요 시 future enum 승격 검토
- [ ]  GoldenItem complete example 작성
- [ ]  answerable=true + partial example 작성
- [ ]  answerable=false + partial example 작성
- [ ]  temporal hard-negative example 작성
- [ ]  non-temporal hard-negative example 작성
- [x]  실제 multi-group pilot 후보 확인 (`gd-005`: 서로 독립적인 singleton group 2개)
- [ ]  validator 구현 위치/실행 방식 결정
