# ADR-009 — Production Corpus Selection (supersedes 기반 active 문서)

# 1. Status

```
Decision status: Accepted (2026-10-08)
Implementation status: Application Implemented; disabled by default (DASK_CORPUS_ACTIVE_ONLY=false);
                       not enabled in any deployment
```

- 범위: **서빙 프로세스**가 시작할 때 corpus package의 어느 문서를 검색 index와 document registry에 올리는가.
- 이 ADR은 `corpus-manifest-spec.md`의 어떤 정의도 바꾸지 않는다. `supersedes`의 의미, `is_superseded` 파생 규칙(§6.1), M-series 검증은 그 문서가 소유한다. 이 ADR은 그 파생을 **소비하는 운영 정책**만 기록한다.
- 평가 경로(Golden v1, P0/C0/S0, Phase 1·2 benchmark, 기존 runner)는 이 정책의 대상이 아니다(§4).

---

# 2. Context

운영 corpus에는 같은 문서의 개정본이 여럿 들어온다. `pilot-v0.1`의 학사일정은 4개 개정본이 직접 대체 관계로 이어진다.

```
academic-calendar-2026-0223 <- -0312 <- -0409 <- -0618
```

확인된 사실(코드·문서):

- 런타임은 `supersedes`를 package 검증(M5/M6/M7)에만 쓴다. 검색·순위·prompt 어디에도 최신성이 반영되지 않는다.
- 검색은 문서당 최고 점수 chunk 하나를 대표로 올리고, 동점이면 `document_id` 사전순이다. 그래서 개정본 사이에 byte-identical chunk가 있으면 **오래된 개정본이 먼저 나온다**(m2-service-baseline §5, 알려진 한계).
- 생성 prompt의 근거 블록은 첨부파일명과 위치만 담는다. 개정 시점은 전달되지 않는다.
- M-series는 두 문서가 같은 문서를 supersede하는 경우(fork), 다른 `topic_slug` 문서를 supersede하는 경우, successor의 `published_at`이 predecessor보다 이른 경우(`null` 문서를 사이에 둔 경우 포함), `published_at`의 형식이 잘못된 경우를 **허용한다**(§5.3 프로브로 확인).

따라서 개정본이 여럿인 계보에서 사용자는 옛 개정본의 내용으로 답을 받을 수 있다.

---

# 3. Decision

## 3.1 Active selection

```text
superseded(d) = ∃ record x : x.supersedes == d            (corpus-manifest-spec §6.1)
active        = corpus 의 모든 문서 중 superseded 가 아닌 것
```

- 직접 관계만 읽는다. A ← B ← C에서 A와 B는 각각 직접 successor가 있으므로 C만 active다.
- 관계가 없는 독립 문서는 active다.
- 결과 집합은 manifest 순서에 의존하지 않는다. 오류 목록도 순서와 무관하다.
- active 문서만 **dense index, BM25 index, document registry**에 함께 올린다. 하나의 publication으로 반영하는 `bootstrap_index`의 atomic 보장은 그대로이고, registry와 index의 문서 집합은 항상 같다.
- superseded 문서는 manifest와 raw 파일에 그대로 남는다. 삭제·수정하지 않는다. 서빙 index와 registry에서만 빠진다.

## 3.2 Fail-closed: 추측하지 않는다

M-series가 허용하지만 "단 하나의 최신 문서"를 정하지 못하는 형태는 **시작을 거부한다**. 오류는 모두 나열하고 각 오류는 문서 id와 관계를 포함한다.

| 형태 | 거부 이유 |
|---|---|
| fork — 둘 이상의 문서가 같은 문서를 supersede | head가 둘이다. 어느 쪽이 최신인지 추측할 수 없다 |
| cross-topic edge — `topic_slug`가 다른 문서를 supersede | 계보는 한 topic 안의 관계다. 잘못된 edge가 무관한 문서를 검색에서 조용히 지운다 |
| 계보 전체의 날짜 역전 — 알려진 날짜가 predecessor에서 successor 방향으로 감소한다 | 관계와 날짜가 모순된다. 시간 충돌을 추측으로 해소하지 않는다 |
| `published_at`이 실제 `YYYY-MM-DD` 날짜가 아니다 | 정책이 날짜를 비교하므로 형식이 보장되어야 한다. M-series는 형식을 검사하지 않는다 |

- **날짜 역전은 계보 전체에서 본다.** 날짜가 알려진 각 문서에 대해, 계보를 거슬러 올라가며 만나는 **가장 가까운 날짜가 알려진 조상**이 더 늦으면 거부한다. 알려진 날짜 사이의 `null` 문서는 비교에서만 제외하고 건너뛴다. 그래서 `A(2026-05-01) ← B(null) ← C(2026-01-01)`은 어느 한 edge에도 날짜 두 개가 없지만 거부된다. 오류에는 두 문서 id와 날짜, 사이의 문서가 들어간다. 같은 날짜는 역전이 아니며, 날짜가 알려진 조상이 없는 문서는 비교 대상이 없다.
- **날짜 형식은 개정 관계와 무관하게 모든 문서에서 검증한다.** `null`이 아닌 `published_at`은 정확히 `YYYY-MM-DD`이고 달력상 실제 날짜여야 한다(`20260101`, `2026-02-30`, `2026-1-1`, 문자열이 아닌 값은 거부). 독립 문서나 `null` 중간 문서에 잘못된 날짜가 있어도 거부한다. 문자열로 비교하지 않는다.
- 이 거부는 **M-rule이 아니다**. `validate_records`와 정본 `scripts/corpus_tools.py`는 변경하지 않았고, 두 validator는 이 package들을 전과 같이 유효로 판정한다. 거부하는 것은 active selection뿐이므로 해당 package는 평가에는 계속 쓸 수 있다.
- 부분 개정 문서를 자동으로 supersede 처리하지 않는다. manifest의 `supersedes`는 검증된 **직접 대체**를 뜻한다(AGENTS.md §6). 전체 대체인지 부분 개정인지는 수집 시점에 사람이 확인해 기록하고, 확인되지 않은 관계는 manifest에 넣지 않는다.

## 3.3 설정

```
DASK_CORPUS_ACTIVE_ONLY   기본 false
```

- false(기본): 이 ADR 이전과 같다. 검증된 모든 문서를 적재하고 어떤 selection 규칙도 적용되거나 거부하지 않는다.
- true: `bootstrap.load_corpus(..., active_only=True)`가 같은 read의 records에 `corpus_package.select_active`를 적용한다. 실제 실행 순서는 다음과 같다.

  ```text
  1. manifest.jsonl 읽기                        (read_manifest, 1회)
  2. 정본 M-series 검증 + raw SHA-256·size 검증    (validate_records — raw 파일을 읽어 해시한다)
  3. active selection                           (select_active — 정책 on일 때만)
  4. raw source 로딩                             (SourceDocument 생성, 로딩 시 SHA-256 재확인)
  5. active 문서만 parse → chunk → embed → 인덱싱  (bootstrap_index)
  ```

  selection은 embedding model을 만들기 전(`build_stack` 이전)에 실행되고, selection이 거부되면 4·5단계는 실행되지 않는다. 그러나 최초의 raw byte 읽기보다 먼저는 아니다. 2단계의 무결성 검증이 이미 모든 raw 파일을 읽는다. 이 ADR은 시간이나 성능에 대한 보장을 하지 않는다. 4단계는 inactive 문서의 bytes도 읽는다(`corpus_check`가 전부 검사하기 위해 필요하다).
- 기본값을 false로 둔 이유: 현재 운영 동작을 바꾸지 않는다. 정책을 켜는 것은 운영자가 `dask.env`에서 하는 명시적 결정이다.

## 3.4 관측

- 시작 로그에 `corpus_document_count`(package 전체), `indexed_document_count`(실제 인덱싱), `superseded_document_count`, `corpus_active_only`를 남긴다. 정책이 켜져 있으면 제외된 `document_id` 목록도 남긴다(문서 내용은 남기지 않는다, NFR-O02).
- `scripts/deploy/preflight.py`는 정책이 켜져 있으면 selection까지 수행하고 `documents=N; active=M; superseded=K`를 보고한다. selection 오류는 preflight의 `corpus` check 실패로 드러난다(preflight는 embedding model을 로드하지 않는다).
- `scripts/deploy/corpus_check.py`는 정책이 켜져 있으면 manifest의 **모든** 문서를 parse·chunk하고 각 문서를 ACTIVE / INACTIVE(superseded by …)로 표시한다. ACTIVE 문서의 실패, selection 거부, 무결성 실패는 종료 코드 1이다. INACTIVE 문서의 실패는 경고(`WARN`)이며 준비 판정을 막지 않는다. 서비스가 INACTIVE 문서를 parse하지 않기 때문이다. 정책이 꺼져 있으면 기존 출력과 종료 코드 계약이 그대로다.

---

# 4. 정책과 평가 정책의 분리

```text
운영 서빙   build_chat_runtime → bootstrap.load_corpus(active_only=Settings.corpus_active_only)
평가        scripts/* → bootstrap.load_corpus_package → bootstrap_index          (변경 없음)
```

- `load_corpus_package()`와 `bootstrap_index()`의 시그니처와 동작은 바뀌지 않는다. `load_corpus_package`는 항상 검증된 모든 문서를 반환한다.
- 평가 runner 4개(`phase2_runner`, `phase2_final_runner`, `generation_baseline_runner`, `retrieval_latency`)는 `load_corpus_package`를 직접 호출하며 정책에 접근하지 않는다. 테스트가 이를 고정한다.
- 이유: Golden v1의 문항 5개가 superseded 문서를 가리킨다(gd-002/003/004는 evidence, gd-001/005는 hard negative). 정책이 평가 경로로 새면 evidence 문서가 인덱싱되지 않아 문항이 `NO_ELIGIBLE_EVIDENCE_GROUP`으로 조용히 제외되고 hard negative가 사라진다. 이것은 AGENTS.md §5.9가 금지하는 "문항을 조용히 버리는" 변경이다.
- `retrieval-benchmark-plan.md` §3.1.1은 Stage 2/3에 `latest-only`·`supersedes` filter를 자동 적용하지 않는다고 정한다. 이 ADR은 그 규칙과 충돌하지 않는다. benchmark candidate pool은 전체 benchmark-eligible corpus다.
- Golden v1은 active-only corpus로 평가할 수 없다. 이 정책 아래 운영 품질을 측정하려면 별도의 평가 세트가 필요하며, 이 ADR은 그것을 만들지 않는다.

---

# 5. Consequences

## 5.1 얻는 것

- 개정 계보에서 오래된 개정본이 검색 결과·인용에 나오지 않는다. `pilot-v0.1` 기준 active 4개, chunk 102개(전체 7개, 159개).
- 인덱싱 대상이 줄어 시작 시간과 index 크기가 줄어든다.
- 모호한 관계는 조용히 잘못된 문서를 고르는 대신 시작 단계에서 문서 id와 함께 드러난다.

## 5.2 비용과 알려진 한계

- **과거 시점 질문에 답할 근거가 사라진다.** "3월 12일 개정본의 일정은?" 같은 질문은 최신본으로만 답할 수 있다. 현재 evidence sufficiency 정책은 관련성을 판정하지 않으므로, 근거가 없을 때 `INSUFFICIENT_EVIDENCE` 대신 최신본으로 답할 수 있다. 의도된 트레이드오프다.
- **부분 개정 문서.** successor가 변경 부분만 담고 있다면 predecessor의 내용이 사라진다. manifest에는 전체 대체와 부분 개정을 구분하는 필드가 없다. 이 구분은 `corpus-manifest-spec.md` 소유자의 결정이며 이 ADR이 필드를 만들지 않는다. 수집 시 전체 대체를 확인한다(§3.2).
- **Document API 업로드.** superseded 문서의 bytes를 업로드하면 registry에 해시가 없어 새 문서로 등록·인덱싱된다(admin 전용). 정책은 업로드 경로를 막지 않는다.
- **조회.** superseded `document_id`로 `GET /documents/{id}`하면 404다. registry에 없기 때문이다.
- 이 정책은 프로세스 메모리 index 기준이다. 영속 저장소가 도입되면 persistence-design D3의 "runtime activation은 선택된 build로 표현한다"에 따라 active 집합이 build membership으로 옮겨진다.

## 5.3 확인한 근거

M-series validator가 허용하는 형태를 in-memory records로 실행해 확인했다.

```
직선 계보, 독립 계보 여럿      허용
fork / cross-topic / 계보 날짜 역전(null 중간 문서 포함) / 잘못된 날짜 형식
                               허용   ← 이 ADR이 selection 단계에서 거부
cycle                          거부(M6)
```

---

# 6. Alternatives

| 대안 | 기각 이유 |
|---|---|
| B. 전부 인덱싱하고 검색 시 필터 | 검색 계층 변경이 필요하고, 문서당 1 chunk dedup·tie-break와 상호작용한다. Phase 1 DENSE 동작을 바꾼다 |
| C. 프롬프트에 게시일·개정 정보 추가 | 오래된 개정본이 검색 상위를 차지하는 문제를 해결하지 못하고, `PROMPT_VERSION`과 근거 형식이 바뀐다 |
| M-series에 fork 등을 금지하는 규칙 추가 | 평가용 corpus 계약을 바꾼다. 소유자(`corpus-manifest-spec.md`)의 결정이며 이 정책의 필요 범위를 넘는다 |
| `SourceDocument`에 관계 필드 추가 | 서비스 모델이 corpus 의미를 소유하게 된다. 선택은 manifest record에서 하고 `SourceDocument`는 바꾸지 않는다 |

---

# 7. Revisit triggers

- 부분 개정 문서가 corpus에 들어와 전체/부분 대체를 구분해야 할 때 (spec 소유자 결정 필요).
- 과거 시점 질문이 실제 사용에서 중요해질 때.
- search store가 영속 저장소로 바뀌어 active 집합을 build로 표현해야 할 때(ADR-003, persistence-design D3·D5).
- 이 정책을 켠 상태에서 운영 품질을 측정할 별도 평가 세트가 만들어질 때.
