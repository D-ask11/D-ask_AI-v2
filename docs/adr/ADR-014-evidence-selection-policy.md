# ADR-014 — Evidence Selection Policy (문서 순위와 근거 청크 선택의 분리)

# 1. Status

```
Decision status: Proposed (2026-10-13). 설계 초안이다. 검토·승인 전이다.
Implementation status: §6의 Evidence Selection(문서당 청크 선택)은 없음. 이 ADR의 본문(§2~§14)은 코드를 바꾸지 않는다. 단 §15 Addendum A의 학기 불일치 근거 필터(evidence screen)는 브랜치에 구현되어 있다(미커밋, §15.4). 정본(System-Architecture §14·§21·§29·§37)에는 사용자 지시로 반영했다(§15.7). 운영 경로, 인덱스, corpus, Golden, frozen benchmark는 그대로다.
Companion: ADR-015 (Structured Penalty Verification Policy), docs/proposals/m7-1e-design-comparison.md, docs/proposals/m7-1e-validation-plan.md
```

- 범위: **검색이 정한 문서 순위는 그대로 두고, 그 문서들에서 LLM에 줄 근거 청크를 고르는 단계**를 따로 두는 설계. 문서당 청크 수, HYBRID 대표 청크 동률 처리, 근거 예산(budget), 인용에서 선택된 청크의 식별.
- 이 ADR은 **승인된 어떤 결정도 바꾸지 않는다.** 아래 §6.3의 승인 항목(P-1~P-3, P-7)이 승인되기 전에는 구현하지 않는다. 예외로 §15의 evidence screen(근거를 제거만 하는 좁은 조각)은 §6의 선택 정책과 독립으로 구현했고 P-3과 겹친다. 그 충돌은 §15.4에 보고했고 정본 반영 내용은 §15.7에 기록했다.
- 이 ADR은 `ADR-009`, `ADR-004`, `ADR-011`, `ADR-013`, `retrieval-benchmark-plan.md`, `System-Architecture.md`, `functional-specification.md`를 수정하지 않는다. 충돌은 §6.3과 §13에 보고만 한다(AGENTS.md §1: 조용히 조정하지 않는다).
- 벌점표 검증은 이 ADR의 범위가 아니다. ADR-015가 소유한다. 두 ADR은 서로 없이도 동작하도록 설계했고, 같이 쓸 때의 순서만 §6.2에 적는다.

---

# 2. Context

확인된 사실(코드·문서·진단 산출물에서 직접 읽었다):

1. **문서당 청크 하나**는 ADR-009가 정의한 규칙이 아니다. ADR-009 §2는 "검색은 문서당 최고 점수 chunk 하나를 대표로 올린다"고 **기술**만 한다. 규칙의 소유자는 `m2-service-baseline.md` §2.3 / §2.3.1(S0 재현, 대표 청크 = 최고점 청크, 동률 → 최소 `chunk_id`), `retrieval-benchmark-plan.md` §3.1.1(`document_score = max(chunk_score)`, top-K는 문서), `System-Architecture.md` §22.1(Ranking unit = document, 문서당 대표 passage 1개)이다.
2. 공식 benchmark(Phase 1·2)의 metric은 `document_id` 집합만 소비한다(plan §3.1.1, §3.5.2). 그래서 **어떤 청크가 대표인가는 benchmark가 보지 못한다.** 이 문제가 공식 평가에 나타나지 않는 이유다.
3. 흐름과 책임(실제 코드): `ChatUseCase._execute` → `AIPipeline.answer_question` → `QueryContextualizer.contextualize` → `RetrievalService.retrieve`(DENSE는 `SearchPort.search`, HYBRID는 `HybridReadPort.read` → `FusionPolicy.fuse` → `_document_candidates` → `_rerank`) → (§15의 `EvidenceScreen`, 구현 후 추가됨) → `EvidenceSufficiencyPolicy.decide(retrieval)` → `GenerationService.generate`(`build_grounded_prompt`, `LLMPort.generate`, `parse_generation_output`, `Citation(evidence_id)`) → `project_assistant_result`. 상세는 design-comparison §A.
4. `RetrievalResult.__post_init__`는 `len(evidence) <= trace.requested_top_k`를 강제한다(F-006 AC "결과 수는 설정된 `top_k` 이하"에서 온다). 증거 하나가 한 문서이므로, 지금은 이것이 "문서 수 ≤ top_k"와 같은 말이다.
5. Phase 2 runner와 latency 스크립트는 `RetrievalService.retrieve`를 직접 호출한다(`scripts/phase2_final_runner.py`, `scripts/phase2_runner.py`, `scripts/retrieval_latency.py`). generation baseline은 Golden 질문을 `AIPipeline.answer_question`으로 답하게 하고 retrieval 지연 측정을 위해 `retrieve`를 별도로 호출한다(`scripts/generation_baseline_runner.py`). `retrieve`의 의미를 바꾸면 이들의 비교 가능성이 깨지고, 파이프라인에 단계를 더하면 generation baseline의 경로가 달라진다.
6. HYBRID에서 한 문서의 두 leg가 서로 다른 청크를 1위로 올리고 문서 rank도 같으면, 대표는 `chunk_id`가 작은 쪽이다(System-Architecture §22.1: "가장 좋은 rank를 준 leg의 passage, rank 동률 → 최소 `chunk_id`"). `chunk_id`는 불투명 해시라 이 순서에는 의미가 없다.

측정값(`evaluation/diagnostics/m7-1-dormitory/`, **7개 직접 작성 질문 × 문서 1개의 진단. benchmark도 Golden도 아니다. 일반화하지 않는다.**):

| 정책 (진단 산출물의 이름 → 이 ADR의 이름) | DENSE | HYBRID | HYBRID_RERANK | 반환 청크 합(7질문) |
|---|---|---|---|---|
| 문서당 1개 (A → **E1**, 운영과 같음) | 5/7 | 4/7 | 4/7 | 35 |
| 반환된 모든 문서에서 2개 (B → **E2-all**) | 7/7 | 7/7 | 7/7 | 70 |
| 1위 문서에서만 2개 (B_top1 → **E2-top1**) | 7/7 | 7/7 | 7/7 | 42 |
| 반환된 모든 문서에서 3개 (C → E3-all) | 7/7 | 7/7 | 7/7 | 102 |

(지표는 "필요한 사실이 반환된 대상 문서 청크 텍스트에서 매칭됨"인 `sufficient`. 조건·예외까지 포함한 `complete`는 E1에서 DENSE 4, HYBRID 3, HYBRID_RERANK 3이고 E2-all 이상에서 모두 7이다.)

- 구조화 사본을 별도 문서로 색인한 환경(`run-structured`, 문서 8개)에서 **E2-top1은 HYBRID·HYBRID_RERANK에서 6/7로 떨어졌다.** E2-all은 7/7을 유지했다.
- 정답 청크의 순위는 낮지 않았다: Q1의 최선 사실 청크는 dense 전체 청크 중 2위, BM25 매칭 청크 중 1위, 청크 단위 RRF 2위(122개 중). 반환 청크가 사실을 가른 경계 때문에 못 찾은 경우는 없었다. 리랭커가 사실 청크를 떨어뜨린 경우도 없었다. 문제는 **문서 순위가 아니라 문서 안의 대표 선택**이다.
- HYBRID 동률은 7문항 중 두 문항에서 결과를 갈랐고, **방향이 서로 반대였다.** Q1(`노트북 몇 시까지`): dense leg의 최선 청크는 문서 위치 3200, sparse leg는 0이고 두 leg 모두 문서 rank 1이다. 사실(23:10, 22:50)은 위치 0의 청크(sparse 쪽)에 있는데 `chunk_id` 규칙이 dense 쪽을 골라 잃었다. Q7(`벌점 20점`): dense는 5600, sparse는 4000이고 사실은 5600(dense 쪽)에 있는데 규칙이 sparse 쪽을 골라 잃었다. 나머지 5문항은 두 leg가 같은 청크를 골랐다(그중 Q6은 같은 청크 3200이 사실을 담지 않아 모든 모드에서 실패하고, 사실은 위치 0과 2400에 있다).
- 따라서 **leg 우선순위를 하나로 고정하는 규칙(dense 우선 또는 sparse 우선)은 이 두 동률 중 하나를 고치고 다른 하나를 깨뜨린다.** 동률 규칙만으로는 Q6 같은 경우(두 leg가 같은 틀린 청크를 고름)도 고쳐지지 않는다(§5.3).
- 실제 LLM 응답(`e2e/run-p0`, gpt-5.4-nano, DENSE 운영 경로, 11질문×3회): 정확하고 근거가 충분한 응답은 4/11(Q2, Q3, Q4, Q7). 실패한 7개 질문 중 6개(Q1, Q5, Q6, R2, R3, R4)는 **필요한 사실이 LLM에 준 근거에 들어 있지 않았고**(대표 청크가 사실 청크가 아님) 1개(R1)는 근거에 항목은 있으나 표 구조 때문에 점수가 틀렸다(ADR-015). 모델은 대체로 "근거에 없다"고 정직하게 답했다(Q1, Q6, R2, R3). 단 **R2·R3·R4에서 E2가 사실 청크를 가져오는지는 측정하지 않았다**(E2 진단은 Q1–Q7만 평가했다).

알 수 없는 것(측정하지 않았다):
- 청크 2개로 늘렸을 때의 **LLM prompt 토큰·비용·지연**, 답변 정확도 변화. E2 정책으로 LLM을 호출한 실행이 없다.
- 다른 문서·다른 질문 유형에서의 효과. 진단은 문서 1개다.
- "총 근거 수를 5개로 고정하고 문서 수를 줄이는" 정책(§5.2 E-budget)은 측정한 적이 없다.

---

# 3. Problem Statement

1. 문서는 맞게 찾는데(문서 순위 문제 없음) 그 안에서 **질문에 필요한 청크가 대표로 뽑히지 않아** 모델이 근거 없이 답하거나 "근거에 없다"고 한다.
2. HYBRID의 대표는 동률일 때 의미 없는 해시에 의존하고, 그 결과가 재현은 되지만 **우연**이다.
3. 이를 고치는 변경이 문서 순위·공식 benchmark·`retrieve`를 호출하는 모든 평가 스크립트에 영향을 주면 안 된다.
4. 선택된 청크가 늘어도 Citation 계약(근거만 인용, 답변의 실제 근거 식별)이 유지돼야 한다.

---

# 4. Decision Drivers

1. 문서 순위와 `RetrievalService.retrieve`의 결과·계약을 바꾸지 않는다(frozen benchmark와 control 비교 가능성).
2. 결정적이고 재현 가능하다. 불투명 해시에 의존하지 않는다.
3. 서로 다른 척도의 점수(cosine, BM25, RRF, reranker)를 합산하거나 비교하지 않는다. 기존 설계 원칙(RRF는 rank만 읽는다)을 따른다.
4. 하나의 corpus·문서·질문 집합에서 얻은 수치로 일반 정책을 정하지 않는다. 증거가 있는 구성만 권고하고, 증거가 없는 구성은 검증 항목으로 둔다.
5. 근거를 늘리는 비용(prompt 크기, 지연, 오인용)이 측정되기 전에는 기본값을 켜지 않는다.
6. 기존 Accepted 문서는 이 ADR이 수정하지 않는다.

---

# 5. Considered Options

## 5.1 구조: 어디에서 고르는가

| 옵션 | 내용 | 평가 |
|---|---|---|
| **S1. `retrieve`를 바꿈** | `RetrievalService`가 문서당 2개를 반환 | 기각. 모든 benchmark·baseline 스크립트의 `retrieve` 의미와 `RetrievalResult` 불변식이 바뀌어 control 비교가 깨진다(§2 사실 4·5) |
| **S2. 별도 Evidence Selection 단계** | `retrieve`는 그대로. 그 결과(문서 순위와 대표 청크)를 입력으로 받아 문서마다 청크를 더 고른다 | **채택 후보.** 문서 순위는 구성상 같다. 대표 청크는 항상 포함되므로 선택 결과는 운영 결과의 상위집합이다 |
| S3. 청킹 변경(큰 청크, 장 단위) | 사실이 한 청크에 들게 | 이 ADR의 범위 밖. ADR-002(C0)·ADR-013 §3.5가 소유하고 진단은 장 단위 경계를 실험으로만 비교했다(저장소 코드에 없음) |
| S4. 프롬프트에 문서 전체 | 7,598자 문서를 통째로 | 기각. 문서 크기가 제한 없이 커지고 EXCERPT_MAX(800)·citation excerpt 계약과 맞지 않는다 |

## 5.2 정책: 몇 개를, 어느 문서에서

| 옵션 | 증거 | 장점 | 단점·위험 |
|---|---|---|---|
| E1. 문서당 1개 (현재) | 5/7, 4/7, 4/7 | 변경 없음 | 사실 청크를 놓침 |
| **E2-all. 모든 반환 문서에서 최대 2개** | 3개 모드 모두 7/7, 구조화 사본 환경에서도 7/7 | 순위 1위에 의존하지 않는다. 사실이 2위 문서에 있어도 구제 | 반환 청크가 2배(35→70). prompt·지연·오인용 위험 미측정. F-006 AC와 충돌(§6.3 P-1) |
| E2-top1. 1위 문서에서만 최대 2개 | 7/7, 단 HYBRID·RERANK는 구조화 사본 환경에서 6/7 | 청크 +1개. 비용 작음 | **1위 문서가 맞다는 가정에 의존한다.** 1위가 연관 문서·파생 문서이면 정답 문서의 보강이 사라진다(진단에서 실제로 하락). 청크 수가 적다는 이유로 고르지 않는다 |
| E3-all. 모든 문서 최대 3개 | 7/7 (E2-all 이상의 개선 없음) | – | 102 청크, 불필요한 대상 청크 12(E2-all은 6). 이득 없이 비용만 증가 |
| E-budget. 총 근거 수를 top_k(=5)로 고정하고 청크 단위로 배분 | **측정 없음** | F-006 AC와 충돌하지 않는다. 비용 중립 | 문서 다양성이 줄 수 있다. 어떤 배분 규칙이 맞는지 근거가 없다 |

**권고: E2-all을 기본 후보로 하되, 승인 전에는 구현·활성화하지 않는다.** 근거: 이 문서 1개에서 순위 1위 의존성이 없고, 구조화 사본이 문서를 늘린 환경에서도 유지된 유일한 2개 정책이다. 단 이는 "측정한 구성 중" 권고이며, E-budget은 같은 평가 계획(§11)으로 비교한 뒤 결정한다. E3는 개선이 없으므로 제외한다.

문서당 최대 청크 수 2는 **상한**이다. 추가 청크가 답변에 기여하는지는 생성 전에 알 수 없다. 기여 여부로 임계값을 만들지 않는다(근거가 되는 수치가 없다. `sufficiency.py`가 임계값을 두지 않은 이유와 같다). 대신 §11이 `evidence_cited`(모델이 실제로 인용한 evidence 수, 이미 `generation_metadata`에 기록됨)로 추가 청크의 인용률을 측정하고, 인용되지 않는 추가 청크가 지속되면 상한을 재검토한다.

## 5.3 HYBRID 대표 청크 동률

| 옵션 | 내용 | 평가 |
|---|---|---|
| T0. 유지 | rank 동률 → 최소 `chunk_id` | 의미 없는 해시. 그러나 **frozen**이다(System-Architecture §22.1 행, `FUSION_ID`, ADR-004의 비교 기반). 문서 단위 metric은 영향을 받지 않는다 |
| T1. leg 우선순위 고정(dense 우선 또는 sparse 우선) | 동률이면 한 leg의 청크 | 진단의 동률 두 건에서 dense 우선은 Q7을 고치고 Q1을 깨뜨리며 sparse 우선은 그 반대다. 어느 쪽도 근거가 없다 |
| **T2. 문서 내 청크 단위 RRF 사용** | 동률인 문서에서, 그 문서의 청크들에 대해 두 leg의 **청크 rank**로 RRF를 계산해 대표를 고른다. 이 값도 같으면 문서 내 위치(앞선 청크), 그다음에만 `chunk_id` | 점수 척도를 비교하지 않는다(rank만 읽는다). 두 leg의 증거를 모두 쓴다. 결정적이고, 해시는 최후 수단이다. 문서 순위를 바꾸지 않는다 |
| T3. 점수 합산 | cosine + BM25 | 기각. 척도가 다르다(요구사항에서 금지). |

**이 ADR의 결정은 T0 유지 + Evidence Selection에서 T2 방식의 청크 단위 RRF를 사용한다.** 즉 **대표 청크 규칙(`retrieve`)은 건드리지 않는다.** 이유:

1. 진단에서 동률 두 건이 서로 반대 leg를 필요로 했고, Q6은 두 leg가 같은 틀린 청크를 골랐다(§2). 동률 규칙만 바꾸면 문제의 일부만 가린다.
2. Evidence Selection이 대표를 항상 포함하고 문서의 청크 단위 RRF 상위를 더하므로, 대표가 둘 중 어느 쪽이어도 **보통** 같은 두 청크가 선택된다. 단 이는 형식적으로 보장되지 않는다(제3의 청크가 두 leg의 중간 rank로 합산 점수가 더 높을 수 있다). **검증 항목으로 둔다**: 동률의 두 결정을 모두 강제해 선택 결과가 같은지 확인한다(§11의 3번).
3. 대표 규칙 자체의 변경(T2를 `retrieve`에 적용)은 HYBRID의 출력 청크를 바꾼다. 문서 단위 benchmark metric은 불변이라고 추정되지만(plan §3.1.1·§3.5.2), 이는 추론이며 generation baseline 등 청크를 기록한 산출물은 달라진다. **P-7(선택, 별도 승인)** 로 분리한다.

문서 순위 영향: T0 유지이므로 없다. P-7을 승인할 경우에도 문서 순위는 문서 단위 RRF가 결정하므로 변하지 않아야 한다. 이를 회귀 검증으로 확인한다.

---

# 6. Proposed Decision

## 6.1 결정

1. 파이프라인에 **Evidence Selection** 단계를 `RetrievalService.retrieve`와 `EvidenceSufficiencyPolicy.decide` 사이에 논리적으로 둔다.
   ```
   retrieve(query_context, top_k)                 ← 변경 없음. 문서 순위 + 문서당 대표 청크
        │ RetrievalResult(문서 단위)
        ▼
   EvidenceScreen(s).screen(...)                       ← §15(구현됨). 제거만 한다. 없으면 통과
        │ RetrievalResult(문서 단위, 부분집합)
        ▼
   EvidenceSelector.select(query_context, retrieval)   ← 신규
        │ 문서 순서 유지. 각 문서: 대표 청크 + 문서 내 청크 단위 순위의 다음 청크, 최대 per_document_max
        ▼
   EvidenceSufficiencyPolicy.decide(selected)           ← 인터페이스 변경 없음
   ```
2. **불변 규칙.** (a) 선택 결과의 문서 목록·순서는 선택 단계가 받은 결과(`retrieve` 결과, screen이 있으면 screen을 통과한 결과)와 같다. (b) 각 문서의 대표 청크는 항상 포함된다. (c) 추가 청크는 같은 문서에서만 온다. (d) `per_document_max`의 기본 후보는 2.
3. **청크 선택 기준.** 문서 내 청크를 **rank로만** 비교한다. DENSE는 질문 벡터에 대한 청크 순위, HYBRID/HYBRID_RERANK는 dense 청크 순위와 BM25 청크 순위의 RRF(`k`는 기존 `FusionPolicy`와 같은 값). 동률은 ①dense 청크 rank 우선 ②문서 내 위치가 앞선 청크 ③마지막에만 `chunk_id`. reranker 점수는 쓰지 않는다(진단에서 문서의 모든 청크를 리랭크했을 때 사실 청크의 순위는 Q1에서 2→1로 좋아졌고 Q7에서 1→2로 나빠졌다. 일관된 이득이 없다).
4. **새 read port.** 선택에는 "이 질문에 대해 이 문서들의 청크를 순위화"하는 읽기가 필요하다. 현재 `SearchPort`/`HybridReadPort`는 문서당 하나만 돌려준다. 새 port를 추가한다(이름·시그니처는 구현 단계에서 확정. 제안: `ChunkRankingPort.rank(query_vector, query_text, document_ids) -> per-document chunk ranking`). 두 leg는 **같은 publication generation**을 읽는다(§22.1의 기존 원칙). `retrieve`와 `select`가 서로 다른 generation을 보지 않도록 같은 generation을 전달하거나 generation 불일치를 `SEARCH_STORE` failure로 취급한다(구현 단계 결정).
5. **근거 예산.** 후보는 두 가지이고, 둘 다 승인 대상이다(P-1).
   - (I) 문서 수 ≤ `top_k`, 증거 수 ≤ `top_k × per_document_max`. F-006 AC와 `RetrievalResult` 불변식의 "결과 수"를 증거 수가 아닌 문서 수로 재해석해야 한다. **측정된 구성은 이것이다.**
   - (II) 증거 수 ≤ `top_k`. 계약은 그대로이지만 측정된 적이 없다.
   - 권고: (I)을 승인 후보로 하고 (II)를 §11에서 같은 질문 집합으로 측정해 비교한다. 비교 전에는 둘 중 하나를 기본값으로 하지 않는다.
6. **기본값은 꺼짐.** 구현 후에도 설정(제안: `DASK_EVIDENCE_SELECTION`)으로만 켠다. 꺼져 있으면 현재 동작과 동일하다.

## 6.2 ADR-015와의 순서

`retrieve → screens(§15) → select → (ADR-015 pre-generation validation + sufficiency) → generate → (ADR-015 post-generation verification)`. 선택 단계가 먼저 와야 ADR-015가 "항목의 청크가 검색됐는가"를 선택된 청크 전체에 대해 판단할 수 있다. 두 ADR은 독립적으로 켜고 끌 수 있다.

## 6.3 승인 필요 항목과 충돌 보고

AGENTS.md §1에 따라 아래 충돌을 조용히 해소하지 않는다. 기존 문서는 수정하지 않았다.

| ID | 필요한 승인 | 충돌·영향 | 소유자 |
|---|---|---|---|
| P-1 | 증거 수 vs `top_k` | functional-specification F-006 AC "결과 수는 설정된 `top_k` 이하"와 `RetrievalResult.__post_init__`의 `len(evidence) <= requested_top_k`. (I)은 이 의미를 바꾼다. (II)는 바꾸지 않는다 | F-006 / System-Architecture §22 |
| P-2 | 새 read port | System-Architecture §18, §22.1(검색 port 목록)과 `ports/search.py`에 port 추가. `SearchPort`는 "dense 전용으로 불변"이라는 §22.1 행은 건드리지 않는다 | System-Architecture |
| P-3 | 파이프라인 단계 추가 | System-Architecture §21(AIExecutionResult = 단계별 결과의 합)과 §29(흐름 `Retrieval → Evidence Sufficiency`)에 이 단계가 없다. 단계를 더하는 것은 구성 변경이며, `AIPipeline`이 stage 결과를 덮어쓰지 않는다는 원칙은 유지된다. ("판단 없이 조합만 한다"는 `src/dask/ai/pipeline.py`의 모듈 docstring 문장이며 System-Architecture의 문장이 아니다. 이 ADR의 초안은 그것을 §21·§29의 문장으로 적었으므로 여기서 바로잡는다.) **§15의 evidence screen은 이 항목과 겹친다. M7-9B 마무리에서 System-Architecture §14·§21·§29·§37에 반영했다(§15.7)** | System-Architecture |
| P-7 | (선택) `retrieve`의 HYBRID 대표 동률 규칙을 T2로 변경 | System-Architecture §22.1 행(대표 = 최고 rank leg의 passage, 동률 → 최소 `chunk_id`), `FUSION_ID`, ADR-004. HYBRID 산출물의 청크 id가 바뀐다 | M4 / ADR-004 |

**F-009 승인이 필요한 것은 이 ADR에 없다.** Evidence Selection은 `EvidenceSufficiencyPolicy`의 입력을 넓힐 뿐 판정을 바꾸지 않는다. F-009 Open Decision은 닫지 않는다. 다만 선택 결과가 `decide`의 입력이 되므로(`is_empty`는 같다) 판정 결과는 달라지지 않는다. F-009가 닫힐 때 입력이 문서당 1개가 아니라는 점을 알아야 한다.

---

# 7. Architecture and Ownership

| 책임 | 소유 | 비고 |
|---|---|---|
| 문서 순위, 대표 청크 | 기존: `RetrievalService`, `FusionPolicy`, `SearchPort`/`HybridReadPort` | 변경 없음 |
| 문서 내 청크 순위 읽기 | 신규 port + infrastructure adapter(인덱스 내부) | 같은 generation. 두 인덱스가 같은 `PublicationCell`을 공유하는 기존 불변식 유지 |
| 선택 규칙(상한, rank 비교, 동률) | AI Retrieval 안의 `EvidenceSelector` | 품질 로직은 AI 소유(§14). 인덱스 어댑터는 순위만 반환하고 선택·정렬·동률 규칙을 모른다 |
| `evidence_id` 부여 | 선택 결과 기준으로 한 번 | execution 범위 ID이므로(§23) 선택 후 최종 순서로 `ev-001…`을 부여한다. 문서 순서 유지, 같은 문서 안에서는 문서 내 위치 순(읽기 순서) |
| 근거 제거(evidence screen) | `ai/evidence_screen.py`(결정적 규칙), `AIPipeline`은 호출·검증·로깅만(§15). 연결과 켜기·끄기는 Composition Root(`build_stack`, `Settings.evidence_screens_enabled`) | 구현됨. `RetrievalService`는 변경 없음 |
| 프롬프트 구성 | 변경 없음 | `build_grounded_prompt`는 `retrieval.evidence` 순서대로 블록을 만든다 |
| Citation | 변경 없음 | `Citation(evidence_id)` 정규화, `project_assistant_result`가 사용자 결과를 한 번 결정 |

`RetrievalService.retrieve`의 시그니처·반환·불변식은 바뀌지 않는다. `scripts/phase2_*`, `generation_baseline_runner`, `retrieval_latency`는 그대로 동작한다.

---

# 8. Data Provenance

이 ADR은 새 데이터를 만들지 않는다. 선택은 이미 색인된 같은 P0/C0 청크를 다시 순위화할 뿐이다(sparse와 dense가 같은 `PreparedDocument`에서 온다는 기존 불변식). corpus, manifest, 인덱스 내용, serving policy는 바뀌지 않는다.

---

# 9. Citation Policy

- 인용 가능한 것은 **현재 `AIExecutionResult`에 존재하는 `RetrievedEvidence`뿐**이다(Invariant 24). 선택으로 늘어난 청크도 같은 규칙을 따른다.
- 모델이 `evidence_ids`로 실제 사용한 청크만 인용한다(프롬프트 규칙: "실제로 답변의 근거가 된 evidence_id만 넣는다"). 선택된 청크가 모두 인용되는 것이 아니다. 이미 `generation_metadata`가 `evidence_offered`와 `evidence_cited`를 기록한다.
- 같은 문서의 두 청크가 모두 인용되면 `sources`에 같은 `source_uri`가 두 번 나오고 `excerpt`가 다르다. TXT는 `location: null`이므로 두 항목을 구분하는 것은 excerpt뿐이다. **이것이 사용자에게 혼란스러운지는 측정하지 않았다**(§13.2의 4번).
- `excerpt`는 인용된 청크 전체이며 `EXCERPT_MAX`(800)를 넘지 않는다(C0 청크 크기와 같다). 선택은 청크를 합치거나 자르지 않는다.
- 선택으로 새로 도입되는 외부 필드는 없다. api-specification은 바뀌지 않는다.

---

# 10. Failure Handling

| 상황 | 처리 |
|---|---|
| 청크 순위 읽기 실패(인덱스, 임베딩) | `SystemFailure`(SEARCH_STORE). 빈 선택이나 대표만 반환으로 **조용히 낮추지 않는다**. 현재 `retrieve`가 하이브리드에서 dense로 fallback하지 않는 것과 같은 원칙이다 |
| 두 leg가 같은 청크를 다르게 기술 | 기존 `_check_shared_chunks`와 같은 검사. `SEARCH_STORE` failure |
| 선택 결과가 불변 규칙을 위반(문서 순서 변경, 대표 누락, 다른 문서의 청크) | 구현 결함이므로 `ValueError`(기존 fusion 계약 위반과 같은 분류) |
| 선택이 꺼져 있음 | 현재 동작 그대로 |
| 상한을 넘는 증거 | `EXCERPT_MAX`와 `RetrievalResult` 불변식이 거부한다 |

---

# 11. Validation Plan

상세는 `docs/proposals/m7-1e-validation-plan.md`. 요약:

1. 문서 순위 회귀: 모든 질문에서 선택 전후의 문서 목록·순서가 같다(구성상 같아야 하며 테스트로 확인).
2. 대표 포함: 선택 결과가 `retrieve` 결과의 상위집합이다.
3. 동률 강제: HYBRID 동률 두 결정을 모두 강제해 선택 결과가 같은지(§5.3).
4. 정답 근거 청크 포함: 기존 7문항 + 독립적으로 작성한 추가 질문. 소규모 7/7을 근거로 승인하지 않는다.
5. 비용: 추가 청크 수, retrieval latency, prompt/completion 토큰, E2E latency(실제 LLM 11문항×3회와 비교). 스트리밍 경로가 있을 때만 TTFT.
6. 인용: 추가 청크 인용률, 인용 청크가 답변을 뒷받침하는지.
7. 다른 학교 문서: Golden v1 질문과 다른 문서군에서 문서 순위·`Sufficiency` 불변, 새로운 오답 없음.
8. (I)과 (II) 비교.

---

# 12. Rollback Plan

1. 설정을 끄면 현재 동작과 동일하다. 데이터 마이그레이션이 없다(인덱스는 프로세스 메모리이고 재시작을 넘지 않는다. m2-service-baseline §2.3.2).
2. 새 port와 단계는 가산적이다. 끄는 것으로 되돌아가지 못하면 구현 결함이다. 회귀 테스트 항목으로 둔다.
3. §15의 evidence screen은 `DASK_EVIDENCE_SCREENS_ENABLED=false`로 끈다(재시작 필요, 데이터 마이그레이션 없음). 끄면 screen이 없는 파이프라인과 같다(§15.5 테스트로 확인).
4. 승인된 문서(F-006 AC 해석, §22.1 행)를 바꾸는 승인(P-1, P-7)은 기존 문서의 개정이므로 되돌릴 때 같은 문서를 되돌려야 한다. 그래서 P-1은 (II)를 선택하면 문서 개정이 필요 없다는 점을 선택 근거에 둔다.

---

# 13. Trade-offs, Open Questions

## 13.1 Trade-offs

- E2-all은 근거 청크를 2배로 한다(측정: 35→70). 대신 문서 순위 1위 가정에서 벗어난다. 비용이 측정되기 전에는 이 거래가 이득인지 단정하지 않는다.
- 대표를 건드리지 않아 T0의 해시 의존이 `retrieve` 출력에는 남는다. 선택 결과의 안정성은 §11의 3번으로 확인한다.
- 이 ADR은 **사실이 한 청크에 다 들지 않는 문제**(청크 경계, 표 구조)를 고치지 않는다. 표의 구조적 정보 손실은 ADR-015이고, 청크 크기는 ADR-002/013의 범위다.

## 13.2 Open Questions

1. P-1에서 (I)과 (II) 중 무엇을 승인할 것인가. 측정 전에는 답이 없다.
2. 문서 내 위치를 선택의 동률에 쓰려면 청크의 위치 필드(현재 evidence에 `SectionLocation`/`PageLocation`이 있다. 문서 내 순번이 항상 있는지는 이 ADR이 확인하지 못했다)가 필요하다. 없으면 동률 ②를 대체해야 한다.
3. 같은 문서 청크 둘이 서로 떨어져 있을 때, 프롬프트에서 어떻게 구분 표시할 것인가(현재 블록은 `출처=source_name`과 위치 라벨만 갖는다).
4. 같은 `source_uri`의 인용 둘이 사용자에게 어떻게 보이는가(UX). FE 소유.
5. 문서당 상한 2가 다른 corpus(큰 PDF, 긴 공지)에서도 충분한가. 진단은 문서 1개(청크 10개)다.
6. 문서가 한 개의 질문에 여러 청크를 필요로 하는 경우의 상한 재검토 조건(§5.2 인용률 기준)을 어떻게 정할 것인가.

---

# 14. 이 ADR이 소유하지 않는 것

문서 순위(ADR-004), 청킹(ADR-002/C0), TXT 파서(ADR-013), 인덱스 제외(ADR-011), corpus 멤버십(ADR-009/010, spec), Evidence Sufficiency 판정 알고리즘(F-009 Open Decision), 벌점표 검증(ADR-015), LLM 모델 선택(§42 미결정).

---

# 15. Addendum A — 학기 불일치 근거 필터 (evidence screen, M7-9B, 2026-10-13)

> 이 addendum은 **Decision status를 바꾸지 않는다**(Status 블록의 `Decision status`는 그대로 `Proposed`). 구현은 브랜치에만 있고(미커밋) 리뷰·병합 전이다. 병합은 운영 배포 승인이 아니며 ADR을 Accepted로 만들지도 않는다. 정본(System-Architecture) 반영은 사용자 지시(M7-9B 마무리)로 이루어졌고 PR 리뷰에서 소유자가 확인한다.

## 15.1 문제 (확인된 사실)

M7-6 실제 LLM 평가(gpt-5.4-mini, 30문항×3회)의 Q10 "2학기 방과후학교 수강료는 언제 인출돼?" 3회 중 1회가 1학기 수강료 안내의 인출일(7. 10., 7. 15.)을 2학기 것으로 단정했다. 근거의 출처명·본문에 모두 "1학기"가 있었고 코퍼스에는 2학기 인출일이 없다(올바른 응답은 "확인되지 않는다"). 검색은 정상(두 학기 문서가 모두 반환)이었고 오류는 생성 단계였다(M7-7 §3). 모델이 알아채길 바라는 대신, 모순되는 근거를 모델에 주지 않는다.

## 15.2 결정 (구현됨)

`RetrievalResult`와 충분성 판정 사이에 **결정적 evidence screen 단계**를 둔다. 코드: `src/dask/ai/evidence_screen.py`(규칙·불변식 검증), `AIPipeline.execute`(호출·검증·로깅), `build_stack`(연결, 설정 스위치). 첫 screen은 `SemesterMismatchScreen`.

| 규칙 | 내용 |
|---|---|
| 질문의 학기 | `original_query`에서만 읽는다. 문맥화 질문(§34)은 이전 턴에서 온 추정이라 쓰지 않는다 |
| 문서의 학기 | 공식 `title`(`SourceRef.title`, manifest 제목)에서만 읽는다. 본문·파일명은 읽지 않는다 |
| 발동 조건 | 질문이 **정확히 하나**의 학기를 말하고, 문서 제목도 **정확히 하나**의 학기를 말하며, 둘이 **다를 때**만 그 문서의 근거를 제거한다 |
| 제거하지 않는 것 | 학기를 말하지 않는 문서(교육과정 편성표, 입학 요강 등), 두 학기를 말하는 제목("1,2학기"), 질문이 학기를 말하지 않거나 둘 다 말하거나 목록("1,2학기")인 경우, 학기가 불분명한 모든 경우 |
| 드롭 전용 불변식 | screen은 근거를 **제거만** 한다. `verify_outcome`이 모든 screen 뒤에 (a) 남은 근거가 입력의 부분수열(순서 유지)이고 (b) 같은 객체이며 (c) 남은 것과 제거된 것의 합집합이 입력과 같고 겹치지 않음을 강제한다. 어기면 `ValueError`(구현 결함, 사용자 응답을 만들지 않는다) |
| 식별 | 남은 근거의 순서·`evidence_id`는 그대로(번호가 비어 있을 수 있다). `trace.returned_count`만 정직하게 갱신한다 |
| 설정 스위치 | `Settings.evidence_screens_enabled`(env `DASK_EVIDENCE_SCREENS_ENABLED`, 기존 `flag` 패턴: `true/false/1/0`, 그 밖의 값은 기동 시 거부). **기본 켜짐**. 끄면 `build_stack`이 screen 없는 파이프라인을 만들며 그 동작은 screen이 생기기 전과 같다. 시작 로그 `chat runtime assembled`에 `evidence_screens_enabled`가 남는다 |
| 결과가 비면 | 기존 `RetrievalPresencePolicy`가 `INSUFFICIENT(EMPTY_RETRIEVAL)`로 판정하고 생성 단계는 provider를 호출하지 않는다. 새 판정·응답 유형을 만들지 않는다 |
| 관측 | 무언가 제거했을 때만 `evidence screened` 로그 1건(screen 이름, 사유 코드, 제거·반환 개수, 제거된 문서 id). 질문 문장과 근거 내용은 기록하지 않는다(NFR-S05) |

## 15.3 적용 범위와 비범위

- **적용**: 응용 경로(`build_stack`이 만드는 `AIPipeline`). `RetrievalService`·`SearchPort`·인덱스는 변경하지 않았다(`git diff`로 확인: `src/dask/ai/retrieval/`, `scripts/`, `evaluation/` 변경 0). 설정은 `AIPipeline`의 조립에만 영향을 준다.
- **평가 경로**: Phase 2 runner·latency 스크립트는 `RetrievalService.retrieve`를 직접 호출하므로 영향이 없다. **generation baseline은 `AIPipeline.answer_question`을 쓰므로 screen을 통과한다**(§2 사실 5). 다만 Golden v1 15개 질문 × Pilot 7문서 제목에서 제거되는 근거는 0건이다(테스트로 고정). frozen M5 baseline과 비교할 때는 이 단계가 경로에 있다는 사실을 기록해야 한다.
- **비범위**: 거절 응답 계약(M7-9C), §6의 문서당 청크 수·예산 정책, 달력 격자 문제(M7-9A의 서빙 보류), 학년도 충돌(2025 문서는 ADR-011 제외), 같은 문서 안의 학기 혼동(Q14형).
- **순서**: `retrieve → screens → select(§6, 도입 시) → sufficiency`. screen은 문서 메타데이터만 읽으므로 선택보다 앞에 두어 제거될 문서의 청크를 고르는 낭비와 §6.1(2)(a)의 "문서 목록은 입력과 같다" 불변식과의 충돌을 피한다.

## 15.4 아키텍처 리뷰와 충돌 보고 (조용히 해소하지 않는다)

**책임 배치 — 충돌 없음 [확인]**

| 항목 | 판정 | 근거 |
|---|---|---|
| 모듈 소유 | 일치 | 품질 로직은 AI 소유(System-Architecture §14). screen은 `dask.ai`에 있고 Infrastructure·Application·API를 import하지 않는다(`test_module_boundaries`·`test_api_boundaries`가 새 모듈에 대해 통과) |
| 의존 방향 | 일치 | `ai/evidence_screen` → `ai/query`·`ai/retrieval/{evidence,result}`(AI 내부). Composition Root가 조립(§17) |
| `RetrievalService`·검색 계약 | 불변 | §22.1은 retrieval 내부(문서 순위, fusion, reranker)의 계약이며 screen은 그 결과 뒤에서 제거만 한다. `RetrievalResult` 불변식(`len(evidence) ≤ requested_top_k`, F-006 AC)은 제거만이라 유지된다 |
| `AIPipeline`의 책임 | 일치(조건부) | `AIPipeline`은 screen을 호출·검증·로깅하고 결과를 다음 단계에 넘길 뿐 판단하지 않는다. 판단은 별도 모듈. stage 결과를 덮어쓰지 않는다 |
| F-009·§30 | 불변 | 충분성 정책은 그대로이고 입력 집합만 작아진다. 판정↔응답 유형의 1:1(§30)과 인용 cardinality는 건드리지 않는다. 결과가 비면 기존 INSUFFICIENT 경로 |

**정본과의 불일치와 처리**

- **A-1 (P-3과 겹침) — 단계 추가: 정본에 반영했다.** System-Architecture §14·§21·§29·§37에 Evidence Screen 단계를 최소한으로 반영했다(§15.7). 반영은 사용자 지시(M7-9B 마무리)에 따른 것이고 정본 소유자의 확인은 PR 리뷰에서 이루어진다. (이 ADR 초안은 "AIPipeline은 판단 없이 조합만 한다"를 §21·§29의 문장으로 적었으나 그 문장은 `pipeline.py` docstring의 것이므로 §6.3을 바로잡았다.)
- **A-2 — 실행 결과의 관측: (가)를 택했다.** §21은 `AIExecutionResult`를 단계별 결과의 합으로 두고 각 단계를 독립 평가하게 한다. `AIExecutionResult.retrieval`은 **screen을 통과한 결과**(이후 단계가 실제로 받은 것)이고 제거된 근거는 단계 로그에만 남는다. 그래서 실행 결과만으로는 "검색이 못 찾음"과 "screen이 제거함"을 구별할 수 없다(§32 실패 귀속의 약점). 이 사실을 §21에 명시했고 `AIExecutionResult`는 **변경하지 않았다**. 제거 기록 필드를 두는 (나)는 M7-9C의 trace 설계와 함께 결정한다.
- **A-3 — 기본값과 스위치: 스위치를 추가했다.** §6.1(6)은 선택 단계를 "기본값 꺼짐"으로 제안했다. 이 screen은 근거를 **더하지 않고 제거만** 하므로(Decision Driver 5의 비용 우려와 방향이 반대) 기본값 켜짐이되, 기존 설정 패턴의 스위치(`DASK_EVIDENCE_SCREENS_ENABLED`)로 끌 수 있다. 기본값이 §6.1(6)과 다르다는 점은 의도된 차이이며 §6의 선택 단계에는 §6.1(6)이 그대로 적용된다.

**내부 불일치 — 이번에 해소한 것**: (i) §6.1(2)(a)의 "문서 목록은 retrieve와 같다"는 screen과 충돌했으므로 "선택 단계가 받은 결과와 같다"로 한정하고 단계 순서를 `retrieve → screens → select`로 정했다. (ii) Status 블록의 "구현 없음"을 구현 사실에 맞게 고쳤다(Decision status는 불변). (iii) §2 사실 5(generation baseline의 경로)와 P-3의 출처 서술을 바로잡았다.

## 15.5 검증 (실제 파일·기록으로 확인)

- `tests_app/test_semester_mismatch_screen.py` 46건과 `tests_app/test_evidence_screens_setting.py` 15건(스위치: 기본 켜짐·env 파싱·잘못된 값 거부·배선, 실제 `build_stack`(파서·청커·인덱스)을 통한 end-to-end에서 켜면 Q10의 1학기 인출일이 프롬프트에 없고, 끄면 모델이 `retrieve`의 결과를 그대로 받음(근거 id·내용·trace 동일), 학기 없는 질문은 켜짐/꺼짐이 같음): 학기 어휘, 규칙(Q10·1학기·2학기·무학기·불명확·문맥화·본문 무시), 드롭 전용 불변식 위반 5종과 파이프라인의 거부, 파이프라인(모델에 제거된 근거가 가지 않음, 충분성이 걸러진 결과를 받음, 비면 provider 호출 0, 로그 필드), 배선(`build_stack`), 실제 manifest 제목·M7-6 질문·Golden v1×Pilot 제목. 변이 시험(규칙·불변식·배선 11종)이 모두 잡힌다(두 학기를 말하는 제목 변이만 동치 변이).
- M7-6 기록 재생: 기존 정답 24건 모두 인용한 근거와 정답 사실을 담은 근거를 유지(손실 0). 24건 중 12건(학기를 말하는 Q06·Q08·Q09·Q12·Q13)은 근거 집합이 바뀌었으나 필요한 근거는 남았다. 현재 패키지(서빙 5문서)의 무료 검색 점검(30문항)에서는 8문항(Q06·Q08·Q09·Q10·Q12·Q13·Q14·Q21)의 근거만 바뀌고 22문항은 불변이며 검색 도달 6/13은 그대로다. 실패한 Q10 r1이 인용한 근거(`ev-002`, 1학기 수강료 안내)와 "7. 10./7. 15." chunk는 Q10의 3회 모두에서 모델에 가지 않는다.
- 이것은 **근거 차단의 검증**이지 응답 품질의 검증이 아니다. 새 응답 정확도는 같은 `questions.json`으로 재평가(별도 승인·비용)해야 한다.

## 15.6 알려진 비용과 위험

- **보수적 손실**: 제목이 한 학기를 말하지만 규칙은 두 학기에 적용되는 문서(1학기 수강료 안내의 환불 규정)는 2학기 질문에서 제외되어 "확인되지 않는다"가 된다. 안전한 쪽의 비용이다. 넓히려면 문서 범위 필드가 필요하다(추측 금지).
- 학기 표기가 제목에 있는 문서에만 작동한다. 제목에 학기가 없는 문서의 학기 혼동(달력 Q14형)은 막지 못한다.
- 질문의 학기 문구가 다른 뜻으로 쓰인 경우("2학기제" 등)의 오탐 가능성이 있다. 현재 코퍼스에 해당 사례는 없다.
- 제거된 근거는 실행 결과가 아니라 로그에만 남는다(A-2, §21에 명시).

## 15.7 System-Architecture에 반영한 최소 수정 (M7-9B 마무리, 사용자 지시)

`docs/product/System-Architecture.md`에 아래만 반영했다. 다른 절은 건드리지 않았다.

1. **§14 AI Module — "예" 목록**: `- Evidence Screening (질문과 evidence 메타데이터로 근거를 제거하는 결정적 규칙, ADR-014 addendum A)`
2. **§21 AIExecutionResult — 도식 아래 단락**: `RetrievalResult`는 이후 단계가 실제로 받은 결과이며, screen이 있으면 screen을 통과한 결과이고, 제거된 근거는 단계 로그(screen 이름, 사유 코드, 제거·반환 개수, 제거된 `document_id`)로 관측한다. Phase 1에서는 `AIExecutionResult`에 제거 기록 필드를 두지 않는다.
3. **§29 Evidence Sufficiency Pipeline**: 흐름도에 `Evidence Screen(s)` 노드(`RET --> SCR --> DEC`), 그리고 "screen은 질문과 evidence 메타데이터만으로 제거할 수 있고, 추가·재정렬·변경은 금지, 결과가 비면 `EMPTY_RETRIEVAL`로 `INSUFFICIENT`, 판정 방법(Open Decision)과 §30의 정합성·cardinality는 불변, `DASK_EVIDENCE_SCREENS_ENABLED`로 끌 수 있고 끄면 이 단계가 없는 파이프라인과 같다"는 단락.
4. **§37 Architecture Invariants — 30번**: `Evidence Screen은 evidence를 제거만 한다(추가·재정렬·변경 금지). 응답 유형과 citation cardinality(§30)는 screen의 영향을 받지 않는다.`

`functional-specification.md`(F-006, F-009)와 `api-specification.md`는 수정이 필요 없다고 판단한다: 결과 수 AC는 유지되고 외부 응답 스키마와 `result_type` 의미는 불변이다. 설정 스위치는 `deploy/README.md`("Evidence screens")와 `deploy/dask.env.example`에 기록했다.
