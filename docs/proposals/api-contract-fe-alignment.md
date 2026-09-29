# Proposal — External API Contract FE 정렬 (Citation / Conversation / Owner)

```
Status: IMPLEMENTED (2026-09-29) — 이 문서는 decision history다
Canonical 아님. 현재 계약은 api-specification.md §4.8 / §4.9 / §6, System-Architecture §6 / §26 / §33,
functional-specification F-001 / F-008, m2-service-baseline §2.8.1이 소유한다
```

작성일: 2026-09-29
갱신일: 2026-09-29 (D1–D7 확정, B1 해소(A안), §26 개정 승인, 최종 consistency review)
갱신일: 2026-09-29 (구현 반영. title 소유 위치 재검토 — §4.1 "구현 시 개정")
갱신일: 2026-09-29 (merge review P1 — Chat turn_id idempotency, snapshot deep immutability. §16)

---

# 0. 이 문서의 지위

이 문서는 **결정 기록**이다. 결정은 §13의 owner 문서에 구현·schema·test와 같은 변경으로 반영되었다(AGENTS.md §9.6). 현재 계약의 유일한 정의는 canonical 문서이며, 이 문서와 canonical 문서가 다르면 canonical 문서가 맞다. 이 문서는 "왜 그렇게 정했는가"의 근거로 남긴다.

---

# 1. 최종 결정 표

| ID | 결정 | 확정 내용 | DEFER / 분리 |
|---|---|---|---|
| D1 | Assistant result snapshot | Assistant Message는 당시 반환한 결과를 복원하는 데 필요한 immutable, transport-independent result snapshot(`AssistantResult`)을 보존한다. Application이 만들고, Conversation은 해석하지 않고 보존하며, API Response Mapper가 외부 표현으로 변환한다. System-Architecture §6 / §26 / §33 / Invariant 25 개정(§5.3) | retrieval score·ranking·vector-store·execution-scoped id·FE 표시 필드는 저장하지 않는다 |
| D2 | Citation `excerpt` | 답변의 근거로 인용된 evidence chunk의 source-derived text 전체를 whitespace normalization한 plain text. v1 provisional `EXCERPT_MAX` = 800 code points. 현재 C0에서 `C0_CHUNK_SIZE ≤ EXCERPT_MAX`를 검증하며, API는 evidence를 자르지 않는다 | "모델이 실제로 사용한 span"의 의미는 부여하지 않는다. 질의 기반 발췌 DEFER |
| D3 | `X-Owner-Id` | anonymous ownership partition key. 권장 client 정책: `crypto.randomUUID()` → localStorage → header. Backend 규칙은 현재 그대로(누락/빈 값 400, 불투명 비교) | 형식 검증 DEFER |
| D4 | Citation 순서 / inline marker | `citations` 배열 순서 = presentation order. 한 응답 안에서 결정적, history에서 동일. client는 index + 1을 표시 번호로 쓸 수 있다. answer 본문에 marker 계약 없음 | inline marker / span / `citation_id` DEFER (F-012 marker adherence·citation correctness 평가 가능 시 재결정) |
| D5 | Conversation MVP | 기존 `POST` / `GET` 목록 / `GET` 단건 / `DELETE` 유지, 신규 `GET /conversations/{id}/messages`, Backend 소유 결정적 파생 `title`(LLM 호출 없음). title은 Conversation domain이 파생한다(§4.1 구현 시 개정) | pagination / `updated_at` / soft delete / LLM title / rename DEFER |
| D6 | Transport | Phase 1 Chat은 non-streaming JSON 유지 | SSE / WebSocket DEFER |
| D7 | Deployment concerns | persistence, Document API 인증, owner 비인증은 이 계약과 분리하여 deployment blocker 후보로 기록(§12) | 이 계약에서 해결하지 않는다 |

error envelope과 code enum은 변경하지 않는다(§7).

---

# 2. 입력과 현재 사실

Frontend M6-1/M6-2 구현에서 보고된 gap: inline citation, citation card(제목·출처·형식·위치·snippet·link), conversation sidebar·복원·삭제·title, owner 획득 정책, error 처리. Web repository는 이 작업 환경에서 발견되지 않았으므로 FE 측 사실은 보고 내용 기준이다(§15 Q4).

Backend에서 코드로 확인한 사실:

| 항목 | 현재 | 근거 |
|---|---|---|
| Conversation 목록 / 삭제 | 이미 계약·구현됨 | api-spec §4.6 / §4.7 |
| Message history / title | 없음 | api-spec §4.2, §9 |
| 저장된 Assistant Message | `content` 문자열만. result type·citation 미저장 | `conversation/models.py` `Message` |
| LLM 출력 | `{"answer", "evidence_ids"}`. 본문에 위치 참조 없음 | `ai/generation/prompt.py`, `parsing.py` |
| citation 순서 | `evidence_ids`를 retrieval 순서로 재정렬(모델 나열 순서 무시) | `parsing.py` `parse_generation_output` |
| retrieval 순서 | dense: score 내림차순, exact tie → `document_id`; HYBRID(RRF): fused score 내림차순, exact tie → `document_id`; 대표 chunk tie → 최소 `chunk_id` | `retrieval/rrf.py`, `fusion.py`, baseline §2.3.1 |
| 모델이 읽는 근거 | 각 evidence의 `content` 전체, verbatim | `prompt.py` `_evidence_block` |
| chunk | C0: 고정 800 code point, overlap 0, 정규화 없음, page/section 경계를 넘지 않음 | `knowledge/chunking.py` `C0_CHUNK_SIZE` |
| evidence content | 공백만으로 된 content는 `RetrievedEvidence`가 거부(`strip()` 검사) | `ai/retrieval/evidence.py` |
| `source_uri` | corpus 문서: manifest `source_url`(REQUIRED, 게시글 또는 파일 URL). 업로드 문서: 항상 null | corpus-manifest-spec, api-spec §4.4 |
| Conversation store | in-process dict. 재시작 시 전부 소실 | baseline §2.8 |

---

# 3. Citation

## 3.1 순서 — presentation order (D4)

근거:

1. **한 응답 안에서 결정적이다.** 인용 순서는 retrieval 순서로 재정렬되고(`parse_generation_output`), retrieval 순서는 dense·HYBRID 모두 exact tie까지 id 사전순으로 깨진다.
2. **history에서 안정적이다.** 순서는 `AssistantResult`에 고정 저장되므로 이후 retrieval 구성·index·embedding 변경과 무관하다.

계약 문언:

```
citations 배열 순서는 presentation order다.
- 한 응답 안에서 고정이며, 같은 답변을 history로 조회해도 같은 순서다.
- client는 index + 1을 표시 번호로 쓸 수 있다.
- 순서는 관련도·중요도 순위를 약속하지 않는다. 같은 질문을 다시 보냈을 때
  같은 순서가 나온다는 것도 약속하지 않는다(새 실행은 새 retrieval이다).
- 같은 문서의 서로 다른 위치가 별도 citation으로 여러 번 나올 수 있다.
```

## 3.2 Answer ↔ Citation mapping (D4)

answer는 plain text이며 citation marker를 포함한다는 보장이 없다. citation은 답변 단위로 연결된다(F-008 AC). client는 answer에서 `[n]`을 파싱하지 않고 답변 아래 ordered source list로 표시한다. 향후 inline marker를 채택하면 `[n]` = `citations[n-1]`로 정의하여 이 계약과 호환시킨다.

## 3.3 `excerpt` (D2)

```
excerpt   string (non-null, non-empty)
```

**의미.**

```
답변의 근거로 인용된 evidence chunk의 source-derived text.

- parser 출력에서 온 원문이다. 모델이 생성한 요약이 아니다.
- 인용된 evidence 전체다. API는 evidence를 잘라서 보내지 않는다.
- 모델이 그 evidence 안에서 실제로 사용한 정확한 문장·span을 뜻하지 않는다.
  시스템은 evidence 내부의 사용 span을 기록하지 않는다(§25, chunk-level citation).
- plain text다. markup이 아니며 client는 HTML로 해석하지 않는다.
```

**정규화.** Unicode whitespace(Python `str.split()` 정의)의 연속을 공백 1개로 접고 앞뒤 공백을 제거한다. 문자 내용은 바꾸지 않는다. 공백만으로 된 evidence는 citation에 도달하지 않으므로(`RetrievedEvidence` 검사, 같은 whitespace 정의) 결과는 항상 비어 있지 않다.

**Bound.**

```
EXCERPT_MAX   800 code points — v1 provisional bound
의미         현재 C0 chunk 최대 길이와 연결된 상한이다. 영구적인 API 의미가 아니다.
invariant   C0_CHUNK_SIZE ≤ EXCERPT_MAX
            → 현재 C0에서 citation evidence는 bound 때문에 잘리지 않는다.
위반 시     잘라서 내보내지 않는다. invariant가 깨지면(chunking 변경) excerpt policy를
            재검토한다. 런타임에서 bound를 넘는 evidence는 AssistantResult projection이
            System Failure로 거부한다(§5.2) — evidence 손실을 조용히 허용하지 않는다.
재검토 조건  chunking configuration 변경, Citation UI 요구, source 특성, evaluation 결과
```

invariant의 대상은 **service runtime의 C0**(`dask.knowledge.chunking.C0_CHUNK_SIZE`)다. benchmark C0(frozen M1 구현)는 excerpt를 생성하지 않으며, 두 구현의 동치는 기존 characterization test가 유지한다(baseline §2.2).

**표시와 손실의 구분.** client가 excerpt를 짧게 보여주고 더보기/접기를 제공하는 것은 presentation concern이다. API가 evidence를 잘라 전달하지 않는 것과 구분한다.

**내부 chunk 노출과의 관계.** api-spec §6.3의 비노출 원칙(chunk 경계, char span, `chunk_id`, 내부 표현)은 유지한다. excerpt는 정규화 규칙과 bound가 계약에 명시된 user-facing evidence 필드이며, chunk 경계나 offset을 계약으로 만들지 않는다.

**민감정보·로그.** 노출 대상 데이터 class는 늘지 않는다(공개 학교 문서, `source_uri`가 이미 원문을 가리킴). Document API 업로드 문서도 같은 경로로 노출되므로 DB2(§12)의 중요도가 올라간다. excerpt는 로그에 남기지 않는다(NFR-S05).

## 3.4 `source_uri`

```
string   원본을 얻은 공식 위치. 게시글 URL일 수도, 파일 URL일 수도 있다
null     확인된 원본 위치가 없다. Document API 업로드 문서는 항상 null
```

null은 오류가 아니며 link 없는 citation으로 표시한다. `source_name`·`title`에서 URL을 만들어내지 않는다. "다운로드" 의미를 약속하지 않는다.

## 3.5 `location`

| source_type | location | 의미 |
|---|---|---|
| PDF | `{"type":"page","page":n}` | 파일의 물리 페이지 순번(1부터). 인쇄된 쪽 번호와 다를 수 있다. chunk가 page를 넘지 않으므로 citation 하나 = page 하나 |
| HWP | `null` | 외부에 표시할 위치가 알려져 있지 않다. 페이지를 추정하지 않는다 |
| HTML / HWPX | 미결정 | parser 미지원으로 citation에 도달하지 않는다. 도달하면 projection이 거부한다 |

`type`은 discriminator다. client는 모르는 `type`을 만나면 위치 표시만 생략하고 citation은 표시한다.

---

# 4. Conversation (D5)

## 4.1 Title — Backend 소유, 결정적 파생

```
title   string | null
        첫 USER Message(sequence 최소)의 content에서
        Unicode whitespace 연속을 공백 1개로 접고, 앞뒤 공백을 제거하고, 앞 40 code point
        USER Message가 없으면 null
```

~~저장하지 않고 API Response Mapper가 읽을 때 파생한다.~~

**구현 시 개정 (2026-09-29).** 저장하지 않고 **Conversation domain(`Conversation.title`)이 파생**하며, API는 그 값을 노출만 한다. 구분:

```
1. 의미 / 파생 정책   "첫 사용자 질문 기반의 결정적 title" — Conversation의 성질. domain 소유
2. API 표현          title: string | null — mapper는 값을 옮길 뿐이다
3. UI 표시 자르기      더 줄여 보여주기 — client의 presentation 문제
```

40 code point는 3이 아니라 1에 속한다 — title 자체의 정의이며, mapper에 두면 API 밖의 consumer(로그, export, 관리 도구)가 같은 규칙을 다시 구현해야 한다. 의미 결정이 transport layer에 있게 되어 §26의 "mapper는 새 의미 결정을 하지 않는다"와도 어긋난다. Message는 immutable이며 삭제는 Conversation 단위이므로 파생값은 안정적이다. LLM 호출 없음. 첫 turn이 AI 실패로 끝나도 User Message는 저장되므로(§33) title은 생긴다. 40은 잠정 표시 길이다.

## 4.2 Message history — `GET /conversations/{id}/messages`

§4.2(conversation 식별 정보)를 확장하지 않고 하위 collection으로 둔다. §4.2 응답과 §4.6 목록 항목이 같은 view라는 현재 성질을 유지한다.

## 4.3 목록 / 조회 / 삭제

목록·조회 응답에 `title`만 추가한다. 순서(created_at 내림차순)와 영구 삭제 의미는 그대로다. 삭제 범위에 `AssistantResult`가 포함된다.

---

# 5. Assistant result snapshot (D1)

## 5.1 모델

```
AssistantResult                         Conversation 모듈의 value type. primitive만. immutable
├─ result_type   GROUNDED_ANSWER | INSUFFICIENT_EVIDENCE
└─ sources[]     순서 = presentation order
   ├─ title
   ├─ source_name
   ├─ source_type
   ├─ source_uri       str | None
   ├─ page             int | None      사용자에게 의미 있는 위치(PDF 물리 페이지). 없으면 None
   └─ evidence_text    str             인용된 evidence의 source-derived text (verbatim)
```

**저장하는 것은 의미(semantics)이고, 표현(formatting)이 아니다.**

- `evidence_text`는 evidence content 그대로다. whitespace normalization은 외부 표현 규칙이므로 mapper가 한다(§5.2).
- `page`는 숫자다. `"2쪽"`·`"p.2"` 같은 label을 저장하지 않는다.

**저장하지 않는 것:**

```
retrieval implementation   retrieval score, rank / fused score, retrieval mode, 대표 chunk 선택 정보,
                           vector-store 정보, prompt / model 정보
internal identity          evidence_id(execution-scoped), chunk_id, document_id,
                           char span, parser section / stream
FE presentation            display number, formatted page label, card / button / link 표현
```

`chunk_id`를 저장하지 않아도 F-008 AC("Citation이 가리키는 Chunk **또는 Source**를 시스템 내부에서 추적")는 source 필드로 충족된다.

**불변식.**

```
ASSISTANT Message ⇔ AssistantResult 존재. USER Message에는 없다
GROUNDED_ANSWER → sources ≥ 1,  INSUFFICIENT_EVIDENCE → sources = 0   (§30)
AssistantResult는 Conversation Context에 들어가지 않는다 — Context Selection(§42.2)과
contextualization 입력은 지금처럼 Message content만 쓴다
```

## 5.2 책임 분리

```
AIExecutionResult ──Application: projection──▶ AssistantResult ──Conversation: 보존
                                                     │
                                                     └──API Response Mapper──▶ ChatResponse (live)
                                                                            ──▶ MessageListResponse (history)
```

| 층 | 책임 | 하지 않는 것 |
|---|---|---|
| Application | `AIExecutionResult`에서 `AssistantResult`를 만든다. `result_type`과 user-facing source evidence semantics를 결정한다: 어떤 위치가 사용자에게 의미 있는가(PDF page / HWP 없음 / 미결정 형식 거부), evidence text가 v1 bound 안에 있는가(넘으면 System Failure) | FE 표시 필드, 외부 field 이름, JSON 형태 |
| Conversation | `AssistantResult`를 해석하지 않고 immutable historical result로 Assistant Message와 함께 보존한다 | retrieval / vector-store / ranking / Citation 의미를 알지 않는다. `dask.ai`를 import하지 않는다 |
| API Response Mapper | live result 또는 stored snapshot을 외부 표현으로 변환한다: field 이름, `{"type":"page"}` 형태, excerpt whitespace normalization, `result_type` 외부 이름 (title은 domain 값을 옮긴다 — §4.1 구현 시 개정) | 표시 결정(위치 의미, bound)을 새로 하지 않는다 |

**live 응답의 입력.** live Chat 응답에서 mapper가 받는 "live result"는 **이번 turn에 방금 만들어 저장한 `AssistantResult`**다. mapper는 citation을 만들기 위해 `AIExecutionResult`를 다시 읽지 않는다. 그래서 live와 history가 **같은 값을 같은 함수로** 변환하며, 두 경로의 citation이 같다는 것이 구조로 보장된다.

**부수 효과.** 외부 표시 결정(미결정 location 거부, bound 검사)이 Assistant Message 저장 **전**의 projection으로 이동하므로, api-spec §4.3이 기록한 "mapping 실패 → 500이지만 Assistant Message는 이미 저장됨" 경로가 사라진다. mapper는 유효한 `AssistantResult`에 대해 실패할 결정을 갖지 않는다.

## 5.3 System-Architecture 개정 문안 (확정)

**§6 Conversation**

구조도:

```
Conversation
├─ conversation_id
├─ owner_id
└─ Message[]
      └─ (ASSISTANT) AssistantResult   당시 반환한 결과의 immutable historical result
```

책임에 추가:

```
- Assistant Message가 사용자에게 반환된 결과를 복원할 수 있도록
  Application이 만든 AssistantResult를 Message의 일부로 보존한다
```

"몰라야 하는 것" 목록은 그대로 두고 다음 문단을 추가한다.

```
AssistantResult는 이 목록의 예외가 아니다. 그것은 "당시 사용자에게 무엇을 반환했는가"라는
과거 사실의 transport-independent 기록이며, Conversation은 그 값을 해석하지 않고 보존만 한다.
Conversation은 여전히 Citation의 내부 의미(evidence_id, §25), retrieval 결과 구조(§22–§23),
판정 과정(§28–§29), vector store와 ranking을 알지 못한다.
AssistantResult에는 retrieval 구현 정보(score, ranking state, vector-store 정보),
execution-scoped id, chunk/document 식별자, FE 표시용 필드를 저장하지 않는다.
```

**§26 API Citation** — 현재 "비정규화 지점은 API Response Mapper 하나" 문언을 다음으로 교체한다.

```
사용자에게 반환되는 결과의 의미는 한 번만 결정된다.

Application
  AIExecutionResult로부터 transport-independent AssistantResult를 만든다.
  result_type과 user-facing source evidence semantics(사용자에게 의미 있는 위치,
  인용 evidence text, 순서)를 여기서 결정한다. FE 표시 필드는 만들지 않는다.

Conversation
  AssistantResult를 해석하지 않고 immutable historical result로 보존한다.

API Response Mapper
  live result 또는 stored snapshot(AssistantResult)을 외부 API representation으로 변환한다.
  field 이름, JSON 형태, 표시용 정규화 같은 transport/presentation-specific formatting만 담당하며
  새로운 의미 결정을 하지 않는다. 구체 필드 집합은 api-specification.md §6이 소유한다.

evidence_id 등 execution-scoped 내부 ID는 외부로 내보내지 않으며 AssistantResult에도 저장하지 않는다.
```

**§33 UC-001**

sequence diagram의 `App->>Conv: Assistant Message 저장` 두 곳을 `App->>Conv: Assistant Message + AssistantResult 저장`으로 바꾼다. Message Persistence Rule에 추가한다.

```
Assistant Message 저장
= content와 AssistantResult를 하나의 append로 저장한다.
  나눠 저장하지 않는다 — 그 사이 실패가 source 없는 GROUNDED_ANSWER를
  history에 남기면 §30 cardinality가 관측상 깨진다.

AssistantResult projection은 저장의 전제 조건이다.
  projection이 실패하면(외부 표현이 미결정인 location, v1 bound를 넘는 evidence)
  그것은 System Failure이며 Assistant Message는 저장되지 않는다.
  User Message만 남는 기존 실패 상태와 같다.

API response mapping은 여전히 저장 이후의 transport 단계다.
```

**§37 Invariant 25** 교체:

```
25. 내부 Citation은 정규화한다. 사용자에게 반환되는 결과의 의미는 Application이 AssistantResult로
    한 번 결정하고 Conversation이 보존한다. API/Logging View는 그 결과를 표현으로만 변환한다.
```

---

# 6. `X-Owner-Id` (D3)

Backend 계약 변경 없음(누락 / 빈 값 → `INVALID_REQUEST` 400, 그 외 값은 불투명 문자열로 비교).

```
X-Owner-Id는 anonymous ownership partition key다.
authentication credential이 아니며 authorization 근거도 아니다.
Backend는 값을 발급하지 않고, 형식을 해석하지 않고, 같은지만 비교한다.

권장 client 정책 (계약 요구가 아닌 권장)
  최초 방문 시 crypto.randomUUID()로 생성 → localStorage에 보관 → Conversation/Chat 요청마다 전송
```

명시할 결과: 값을 아는 누구나 그 partition의 Conversation을 읽고 삭제할 수 있다. 저장소 삭제·다른 브라우저에서는 이전 Conversation에 접근할 수 없다. 다른 브라우저에서 연 `/chat/:id`는 `CONVERSATION_FORBIDDEN`(403)이다.

---

# 7. Error

envelope `{error: {code, message, request_id}}`와 code enum은 변경하지 않는다. 신규 endpoint도 기존 code만 쓴다. client는 HTTP status가 아니라 `code`로 분기한다.

| code | status | caller가 알 수 있는 사실 | 재시도 |
|---|---|---|---|
| `INVALID_REQUEST` | 400 | 요청 형식 오류(빈 query, owner header 누락 등) | 요청 수정 필요 |
| `CONVERSATION_NOT_FOUND` | 404 | 그 conversation이 없다. 삭제·서버 재시작으로 소실·존재한 적 없음을 구분하지 않는다 | 새 conversation 필요 |
| `CONVERSATION_FORBIDDEN` | 403 | 존재하지만 이 `X-Owner-Id` partition의 것이 아니다 | 같은 owner 값으로만 접근 |
| `NOT_FOUND` / `METHOD_NOT_ALLOWED` | 404 / 405 | 잘못된 경로 / method (client 버그) | 아니오 |
| `INTERNAL_ERROR` | 500 | 처리 실패. Chat에서는 User Message가 이미 저장되었을 수 있다 | 가능. 재전송은 새 turn이다 |

`INSUFFICIENT_EVIDENCE`는 오류가 아니다. 200 Chat 응답의 `result_type`이며 `citations = []`이고 history에도 정상 Assistant Message로 남는다. `INTERNAL_ERROR`를 "근거 없음"으로 표시하는 것은 금지된 변환이다(§31).

---

# 8. Scope

| 기능 | 판정 |
|---|---|
| Conversation 생성 / 목록 / 조회 / 삭제 | MUST (이미 존재, `title` 추가) |
| `title` | MUST |
| Message history endpoint + `AssistantResult` | MUST |
| `excerpt` | MUST로 상향 — `AssistantResult`가 `evidence_text`를 보존하므로 history와 함께 구현하는 것이 비용이 가장 낮고, 나중에 추가하면 그 이전 history는 excerpt를 복원할 수 없다 |
| owner / error / `source_uri` / `location` / 순서 문서화 | MUST (문서만) |
| owner 형식 검증 | DEFER (D3) |
| inline marker / span / `citation_id` | DEFER (D4) |
| pagination / `updated_at` / soft delete / LLM title / rename | DEFER (D5) |
| 실패 turn 상태(Message Status) | DEFER (§33 Open Decision) |
| Citation `document_id` | DEFER (api-spec A3) |
| Streaming | DEFER (D6) |
| persistence / Document API 인증 / authentication | 이 계약 밖 (D7, §12) |

새 endpoint 1개, 새 error code 0, 새 dependency 0, 새 LLM 호출 0.

---

# 9. Proposed API contract

공통: `/api/v1`, `application/json`, non-streaming, api-spec §7 error envelope. 아래 endpoint는 모두 `X-Owner-Id`(필수)를 받는다. **[변경]** / **[신규]** 표시가 없는 것은 현재와 같다.

## 9.1 `POST /api/v1/conversations` — [변경: `title`]

```
Request   body 없음
201       {"conversation_id": "conv_…", "created_at": "2026-09-29T01:00:00+00:00", "title": null}
Errors    INVALID_REQUEST 400
```

## 9.2 `GET /api/v1/conversations` — [변경: 항목에 `title`]

```json
{
  "conversations": [
    {
      "conversation_id": "conv_9a1e4c7b2d5f4e0a8c3b6d1f9e2a7c4b",
      "created_at": "2026-09-24T02:10:05.120334+00:00",
      "title": "생활관 귀사 시간이 언제야?"
    },
    {
      "conversation_id": "conv_1f0c5b2e9a7d4c1e8b3a6f5d2c9e4b7a",
      "created_at": "2026-09-23T04:12:31.884210+00:00",
      "title": null
    }
  ]
}
```

```
순서      created_at 내림차순, 동률이면 conversation_id 오름차순 (기존)
범위      요청 owner partition만 (기존)
Errors    INVALID_REQUEST 400
```

## 9.3 `GET /api/v1/conversations/{conversation_id}` — [변경: `title`]

```
200       {"conversation_id": "conv_…", "created_at": "…", "title": "…" | null}
Errors    INVALID_REQUEST 400, CONVERSATION_NOT_FOUND 404, CONVERSATION_FORBIDDEN 403
```

## 9.4 `GET /api/v1/conversations/{conversation_id}/messages` — [신규]

```json
{
  "messages": [
    {
      "message_id": "msg_a1…",
      "role": "USER",
      "content": "생활관 귀사 시간이 언제야?",
      "created_at": "2026-09-29T01:00:01.000000+00:00",
      "reply_to": null,
      "result_type": null,
      "citations": null
    },
    {
      "message_id": "msg_b2…",
      "role": "ASSISTANT",
      "content": "생활관 귀사 시간은 …",
      "created_at": "2026-09-29T01:00:04.000000+00:00",
      "reply_to": "msg_a1…",
      "result_type": "GROUNDED_ANSWER",
      "citations": [ { "…": "§9.6 CitationResponse" } ]
    }
  ]
}
```

```
Errors         INVALID_REQUEST 400, CONVERSATION_NOT_FOUND 404, CONVERSATION_FORBIDDEN 403
ownership      §4.2와 같은 get_owned 판정(존재 확인 → owner 확인)
순서           저장 순서(System-Architecture §6, Message.sequence). 시각순이 아니다
짝 맺기         ASSISTANT.reply_to = 답한 USER의 message_id.
               동시 turn은 U1, U2, A1, A2가 정상이므로 인접성으로 짝짓지 않는다
USER           reply_to / result_type / citations = null (해당 없음)
ASSISTANT      reply_to, result_type 필수
               citations: GROUNDED_ANSWER ≥ 1, INSUFFICIENT_EVIDENCE = [] (§30)
               Chat 응답으로 반환되었을 때와 같은 값·같은 순서 (§5.2)
답 없는 USER    AI 실행 실패 또는 처리 중. 구분하지 않는다 (§33 Open Decision)
빈 conversation {"messages": []}
pagination     없음
노출 안 함       owner_id, sequence 번호, evidence_id, Context 선택 결과
```

## 9.5 `DELETE /api/v1/conversations/{conversation_id}` — 변경 없음

```
204       본문 없음. Conversation, Message, AssistantResult 영구 삭제
Errors    INVALID_REQUEST 400, CONVERSATION_NOT_FOUND 404, CONVERSATION_FORBIDDEN 403
```

## 9.6 `POST /api/v1/chat` — [변경: citation `excerpt`, 순서 의미]

> **§16에서 개정됨.** request에 필수 `turn_id`가 추가되고 409 `TURN_IN_PROGRESS` / `TURN_ID_CONFLICT`가 생겼다. 현재 계약은 `api-specification.md` §4.3 / §4.3.1이다.

```
Request   {"conversation_id": "conv_…", "query": "…"}   (extra 필드 거부, 기존)
200       ChatResponse
Errors    INVALID_REQUEST 400, CONVERSATION_NOT_FOUND 404, CONVERSATION_FORBIDDEN 403, INTERNAL_ERROR 500
```

```json
{
  "conversation_id": "conv_1f0c5b2e9a7d4c1e8b3a6f5d2c9e4b7a",
  "answer": "생활관 귀사 시간은 일요일 오후 9시까지입니다.",
  "result_type": "GROUNDED_ANSWER",
  "citations": [
    {
      "title": "2026학년도 생활관 운영 안내",
      "source_name": "2026_생활관_운영안내.pdf",
      "source_type": "PDF",
      "source_uri": "https://school.example/board/notice/1234",
      "location": { "type": "page", "page": 2 },
      "excerpt": "3. 생활관 운영 가. 귀사 시간 일요일 21:00까지 귀사하며, 지연 시 사전에 담당 교사에게 연락한다. 나. 외박 신청 …(인용된 evidence 전체, 최대 800 code points)"
    },
    {
      "title": "2026학년도 생활관 규정",
      "source_name": "생활관규정.hwp",
      "source_type": "HWP",
      "source_uri": null,
      "location": null,
      "excerpt": "제12조(귀사) 사생은 일요일 21시까지 귀사하여야 한다. …"
    }
  ]
}
```

(예시 값은 형식 설명용이며 실제 corpus 내용이 아니다. `…`는 예시 생략 표시이며 서버가 붙이는 문자가 아니다.)

`INSUFFICIENT_EVIDENCE`: 기존과 같다. `200`, `citations: []`.

`CitationResponse` (External Citation Schema v1.1)

```
title        string          문서 제목
source_name  string          원본 출처 이름
source_type  string          corpus source_type 값 (corpus-manifest-spec 소유)
source_uri   string | null   §3.4
location     object | null   §3.5
excerpt      string          §3.3  [신규]
```

---

# 10. Consistency review (최종)

| # | 검토 | 결과 |
|---|---|---|
| 1 | API contract ↔ System Architecture | 모순 없음(개정 반영 시). §6 / §26 / §33 / Invariant 25 개정 문안이 §5.3에 확정되어 있다. §26 문안은 승인된 Application / Conversation / Mapper 책임 분리를 그대로 따른다. §7(Conversation → AI 경계)과 대칭이며, §20 의존 방향(API → Application → Conversation)을 뒤집지 않는다. §25(evidence_id 내부성), §30(cardinality)과 모순 없음 |
| 2 | F-001 / F-008 | 모순 없음. F-001 "Conversation 단위로 Message를 관리"를 history가 관측 가능하게 한다(AC 추가). F-008 "근거로 사용되지 않은 Document를 Citation으로 표시하지 않는다"는 `AssistantResult`가 cited evidence만 담으므로 유지. "Chunk 또는 Source 내부 추적"은 source 필드로 충족. excerpt 의미를 "사용 span"으로 정의하지 않으므로 F-008이 요구하지 않는 정밀도를 주장하지 않는다 |
| 3 | M2 service baseline | 모순 없음, 갱신 필요: §2.8 저장 구조, §6 "Message 목록 API 계약상 부재" 삭제, §2.7 citation 순서 근거, §5 DB1 기록. §2.2(chunk size는 설정이 아니라 C0 identity)는 invariant `C0_CHUNK_SIZE ≤ EXCERPT_MAX`가 상수 비교 test로 충분하다는 근거가 된다. §2.9 Context Selection은 `content`만 쓰므로 영향 없음 |
| 4 | snapshot의 domain boundary | 불필요한 침범 없음. primitive value type, `dask.ai` import 없음, 해석 없음, 생성 주체 Application. retrieval 구현 정보·내부 id·FE 표시 필드 미저장(§5.1). `evidence_text`는 승인된 user-facing evidence semantics이며 내부 chunk 표현(경계·offset·id)을 포함하지 않는다. title과 표시 정규화는 mapper 책임으로 두어 domain 변경을 `AssistantResult` 하나로 한정했다 |
| 5 | live ↔ history citation semantics | 같다. live 응답도 이번 turn의 `AssistantResult`를 같은 mapper 함수로 변환한다(§5.2). 두 경로가 갈라질 코드 경로가 남지 않는다 |
| 6 | excerpt 데이터 존재 | 존재한다. `RetrievedEvidence.content` = 모델이 읽은 cited chunk 전체(verbatim). 공백만인 content는 `RetrievedEvidence`가 거부하므로 정규화 결과는 비어 있지 않다. 현재 C0 최대 800 = `EXCERPT_MAX` → 잘림 없음 |
| 7 | citations 순서 | 결정적(retrieval 순서 재정렬, 모든 tie가 id 사전순), history에서 안정(snapshot 고정). presentation order로 정의 가능 |
| 8 | ownership invariant | 유지. messages는 §4.2와 같은 `get_owned`(404 → 403, 누락 header 400). title은 owner partition 안에서만 노출. 새 존재 노출 경로 없음 |
| 9 | 기존 consumer breaking | 없음. 필드 추가(`title`, `excerpt`)와 endpoint 추가뿐이다. owner 형식 검증 DEFER로 breaking 후보 없음. 필드 집합을 정확히 비교하는 서버 test와 OpenAPI snapshot은 갱신 대상이다(외부 consumer 영향 아님). FE가 가정했던 `[n]` / `citation_id`는 FE 가정의 정정이다 |

**Blocker: 없음.** B1은 A안으로 해소되었다(§3.3).

관측 기록(이 계약의 blocker 아님): C0 `Chunk`는 공백만으로 된 content를 허용하지만(`if not content`), `RetrievedEvidence`는 거부한다(`strip()`). 공백만인 chunk가 검색되면 retrieval 단계 System Failure가 된다. 기존 동작이며 이 제안이 바꾸지 않는다.

---

# 11. Blockers

없음.

| ID | 내용 | 해소 |
|---|---|---|
| B1 | 앞 500 code point 발췌가 모델이 읽은 evidence 뒤쪽을 버려 근거 아닌 텍스트를 보일 수 있음 | A안 승인(2026-09-29): evidence 전체, `EXCERPT_MAX` 800 provisional, `C0_CHUNK_SIZE ≤ EXCERPT_MAX` 검증, span 의미 부여 안 함 |
| (Q2) | §26 단일 비정규화 지점과 snapshot의 충돌 | §26 개정 승인(2026-09-29): Application / Conversation / Mapper 책임 분리(§5.2, §5.3) |

---

# 12. Deployment blocker 후보 (D7 — 이 계약과 분리)

실제 사용자 배포 전에 해결 또는 수용 결정이 필요하다. 이 제안은 어느 것도 해결하지 않는다.

| ID | 문제 | 결과 | 필요한 결정 / 문서 형태 |
|---|---|---|---|
| DB1 | Conversation store가 in-process dict | **서버 재시작·재배포 시 모든 Conversation, Message, AssistantResult, 즉 history 전체가 사라진다.** client는 `CONVERSATION_NOT_FOUND`만 본다. 다중 process/instance에서는 process마다 다른 store가 된다 | **ADR 필요.** System-Architecture §42 `Relational Database` Open Decision(미작성). ADR-003 §2.2가 Postgres 선택과 search store 결정의 결합을 경고하므로 함께 다룬다. 테스트 배포에 한해 소실을 수용한다면 baseline §5 known limitation에 수용 결정으로 기록 |
| DB2 | Document API 무인증 | 누구나 문서를 등록해 모든 사용자의 retrieval 대상에 넣을 수 있고, excerpt로 그 내용이 verbatim 노출된다 | ADR 불필요. api-spec A7 trigger. 배포 구성 결정(예: `/api/v1/documents`를 공개 경로에서 제외)으로 기록 |
| DB3 | `X-Owner-Id`는 인증이 아님 | 값을 아는 누구나 그 partition의 대화를 읽고 삭제한다. 기기 간 접근·복구 불가 | 제품 범위 결정. functional-spec §2.1은 Phase 1을 "개발자·소수 테스트 사용자" 대상으로 정의하므로 그 밖의 배포는 PRD / functional-spec owner의 범위 변경. 인증은 후속 Phase(api-spec A1) |

---

# 13. Canonical 문서 변경 계획 (확정 → 2026-09-29 반영 완료)

반영 시점: §14의 해당 구현 단계와 같은 변경. 문서만 먼저 바꾸지 않는다.

## 13.1 `docs/product/api-specification.md`

```
헤더     갱신일
§3.1     "성격"에 anonymous ownership partition key 명시, authentication/authorization 아님,
         권장 client 정책(crypto.randomUUID → localStorage → header). Backend 규칙 불변
§4 서두   endpoint 목록 8개(GET /conversations/{id}/messages 추가). "Message 목록 없음" 삭제
§4.1     응답에 title
§4.2     응답에 title
§4.3     "mapping 실패 → Assistant Message 이미 저장" 문단을
         "외부 표시 결정은 저장 전 AssistantResult projection에서 일어나며, 실패 시
          Assistant Message는 저장되지 않는다(§33)"로 교체
§4.6     항목 필드 "§4.2 응답과 같은 세 필드"
§4.7     삭제 범위에 AssistantResult
§4.8     신규: Message 목록 (본 문서 §9.4)
§4.9     신규: Conversation title 파생 규칙 (본 문서 §4.1)
§5.1     예시에 excerpt
§6       제목 "External Citation Schema v1.1". 표시값은 live와 history가 같다
§6.1     excerpt 필드, citations 순서 = presentation order (본 문서 §3.1)
§6.2     source_uri 의미(§3.4), PDF page = 물리 페이지 순번, 모르는 location type 처리
§6.3     "chunk content" 항목을 "chunk 경계 / char span / 내부 표현"으로 한정하고
         excerpt는 user-facing evidence 필드임을 명시
§6.4     신규: excerpt 의미·정규화·EXCERPT_MAX 800 provisional·invariant·재검토 조건 (본 문서 §3.3)
§7.2     consumer 의미 표(본 문서 §7), code로 분기, INTERNAL_ERROR 재전송 = 새 turn
§9       "Message 목록 API 후속" 삭제. inline marker / updated_at / owner 형식 검증 / pagination DEFER
§10      A8 inline marker — F-012가 marker adherence·citation correctness를 평가할 수 있을 때
         A9 excerpt — chunking 변경으로 C0_CHUNK_SIZE ≤ EXCERPT_MAX가 깨질 때, 또는 UI·evaluation 근거
         A10 updated_at — §33 Message Status와 함께
```

## 13.2 `docs/product/System-Architecture.md`

```
§6    구조도, 책임 1줄, AssistantResult 문단 (본 문서 §5.3)
§26   책임 분리 문안으로 교체 (본 문서 §5.3)
§33   sequence diagram 2줄, Message Persistence Rule 추가 문단 (본 문서 §5.3)
§37   Invariant 25 교체 (본 문서 §5.3)
```

## 13.3 `docs/product/functional-specification.md`

```
F-001 처리 규칙   6. 요청 주체의 Conversation 목록을 조회할 수 있다
                 7. Conversation의 Message 기록을 저장 순서로 조회할 수 있으며, 과거 답변의
                    결과 유형과 출처는 반환 당시와 같게 복원된다
                 8. Conversation을 영구 삭제할 수 있다
                 9. Conversation은 첫 질문에서 결정적으로 파생된 표시용 title을 가진다
F-001 AC         위 각 항목의 Yes/No 기준, FR-C02 적용
F-008 AC         사용자는 각 Citation에서 인용된 근거의 원문 텍스트를 확인할 수 있다
                 과거 답변의 Citation은 반환 당시와 같다
                 (필드 목록은 api-specification.md 참조, 병기하지 않음)
```

## 13.4 `docs/m2-service-baseline.md`

```
§2.7   citation 순서(retrieval 순서)가 presentation order의 근거임을 1줄
§2.8   Assistant Message + AssistantResult 1회 append, 저장 항목·비저장 항목, title은 mapper 파생
§5     DB1: 재시작 시 history 소실 (known limitation / 수용 결정)
§6     "Message 목록 API 계약상 부재" 삭제, 닫힌 항목에 messages endpoint·excerpt 추가
```

변경하지 않는 문서: PRD, NFR, use-case, corpus-manifest-spec, golden / retrieval-benchmark-plan / run-manifest / phase2 protocol, ADR-001~003.

---

# 14. Implementation 순서 (확정 → 2026-09-29 구현 완료. 단계 5의 title 위치는 §4.1 개정대로 domain)

별도 branch에서 진행한다(현재 `eval/phase2-hybrid-benchmark`는 Phase 2 benchmark 작업이며 이 변경의 owner branch가 아니다). 각 단계는 해당 canonical 문서 변경과 test를 함께 포함한다.

```
1. Conversation domain                                   docs: System-Architecture §6
   - AssistantResult / ResultSource value type (primitive, immutable)
   - Message: ASSISTANT ⇔ AssistantResult, §30 cardinality 검사
   - test: invariant, conversation → dask.ai import 금지(module boundary test)

2. Repository                                            docs: baseline §2.8
   - InMemory adapter: Assistant Message + AssistantResult 1회 append
   - port 시그니처는 Message 타입 변경만
   - test: 동시성·삭제 경합 test가 result 포함 상태로 통과

3. Application projection                                docs: System-Architecture §26 / §33 / Inv 25, api-spec §4.3
   - project_assistant_result(AIExecutionResult) → AssistantResult
     (PDF page / HWP None / 미결정 형식 거부, evidence_text, EXCERPT_MAX 초과 거부)
   - ChatUseCase: projection → 1회 append → ChatResult가 AssistantResult를 운반
   - test: projection 실패 시 Assistant Message 미저장 + System Failure,
           INSUFFICIENT → sources = [], 순서 = retrieval 순서
   - test: C0_CHUNK_SIZE ≤ EXCERPT_MAX

4. API mapper 단일 경로                                   docs: api-spec §5 / §6 (v1.1)
   - AssistantResult → CitationResponse (excerpt 정규화 포함). AIExecutionResult 직접 mapping 제거
   - CitationResponse.excerpt
   - test: 정규화 규칙, 비어 있지 않음, location 형태

5. Conversation title                                    docs: api-spec §4.1 / §4.2 / §4.6 / §4.9
   - mapper 파생, ConversationResponse.title
   - test: 공백 정규화, 40 code point, USER 없음 → null, 실패 turn 후에도 title 존재

6. GET /conversations/{id}/messages                      docs: api-spec §4 서두 / §4.7 / §4.8, F-001, baseline §6
   - MessageResponse / MessageListResponse, router(get_owned 재사용)
   - test: 400/403/404, 저장 순서, 동시 turn reply_to, 답 없는 USER,
           같은 turn의 live Chat citations == history citations

7. 문서 마감                                              docs: api-spec §3.1 / §7.2 / §9 / §10, F-008, baseline §2.7 / §5
   - OpenAPI snapshot, test_api_v1 / test_api_mappers / test_app / test_m2_e2e / conversation test 갱신
   - 전체 test suite 실행, 결과 보고
   - 이 proposal 삭제

8. Frontend 전환 (별도 repository, 확정된 api-specification.md 기준)
```

1–4는 순서 의존이 있다(domain → store → projection → mapper). 5는 4 이후 어느 시점이든 가능하고, 6은 1–4에 의존한다.

---

# 15. Open questions (비차단)

```
Q1. title 40 code point, history 응답 크기 무제한은 잠정값이다
Q2. history에서 내부 chunk 역추적이 필요해지면 AssistantResult에 비노출 trace 필드를 둘지
    — 현재 결정: 두지 않음 (F-008은 source 수준으로 충족)
Q3. DB1–DB3 (§12) — 이 계약 밖, 실제 사용자 배포 전 결정 필요
Q4. Frontend repository(~/projects/D-askk-v2-Web)가 이 환경에서 발견되지 않았다. FE 영향은 보고 기준이다
```

---

# 16. Merge review 개정 (2026-09-29)

최종 merge review에서 P1 두 건이 확인되어 구현과 함께 canonical 문서에 반영했다. 현재 정의는 canonical 문서가 소유한다.

## 16.1 P1-1 — `POST /chat`의 NFR-R03

**문제.** 같은 요청의 재전송(timeout, 응답 유실, `INTERNAL_ERROR` 후 재시도)이 매번 새 User Message를 만들고 AI를 다시 실행했다. 완료된 요청을 재전송하면 질문과 답이 중복되었다. NFR-R03 위반이다.

**결정 (Option A).** client가 만든 `turn_id`를 logical request identity로 쓴다. `X-Request-ID`는 시도 식별자이며 turn을 식별하지 않는다.

```
turn_id     client 생성, conversation 범위에서 유일, 처음 함께 보낸 query에 영구 결합(완전 일치)
상태         PROCESSING / FAILED / COMPLETED
재전송       없음 → 저장 + 실행 · PROCESSING → 409 TURN_IN_PROGRESS · FAILED → 질문 재사용 + 재실행 ·
            COMPLETED → 저장된 답 replay · 다른 query → 409 TURN_ID_CONFLICT
원자성       begin_turn(확인 + 질문 저장 + claim), complete_turn(답 저장 + COMPLETED), fail_turn
보장 범위     process 수명 (in-memory 저장소)
```

error status는 409로 정했다. 상태 충돌의 기존 status(`DOCUMENT_ALREADY_EXISTS`)이고, 422는 계약에서 제외되어 있으며(§7.4), 아무것도 실패하지 않았으므로 5xx가 아니다. 두 code는 요구하는 행동이 다르므로 나눈다.

이 변경은 request에 필수 field를 추가하므로 기존 client에는 breaking이다. 별도 검증 결과 현재 실제 API consumer가 없으므로 versioning이나 호환 계층을 두지 않았다.

canonical: `api-specification.md` §4.3.1 / §7.2 / §9 / §10 A11–A12, System-Architecture §6 / §33 Logical Turn / Invariant 29, functional-specification F-002, NFR-R03 결정 기록, m2-service-baseline §2.8 / §2.8.2 / §5.

## 16.2 P1-2 — AssistantResult deep immutability

**문제.** frozen dataclass가 caller의 list를 그대로 보관해, 저장 후 caller가 list를 바꾸면 snapshot이 바뀌었다. 평문 문자열 `result_type`은 `is` 검사를 통과하지 못해 cardinality 검사를 조용히 건너뛰었다.

**결정.** 어떤 iterable이든 받되 생성 시 tuple로 복사한다(현재 domain API가 `sources=(...)` 기본값을 쓰고 projection이 tuple을 넘기므로 입력 형태는 그대로 두고 저장 형태만 고정). 원소 타입, enum 타입, `ResultSource` 필드의 스칼라 타입을 runtime에 검사한다. 같은 규칙을 `Conversation.messages` / `turns`에도 적용했다.

canonical: m2-service-baseline §2.8.1.

