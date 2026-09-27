# ADR-003 — Search Store 선정

# 1. Status

```
Proposed
```

- 작성일: 2026-09-03
- 분리 출처: `ADR-001-embedding-model.md` §2.1 (Embedding과 Store를 별도 ADR로 분리 결정, 2026-09-03)
- 번호: ADR-002는 parser/chunking에 예약됨(golden-dataset-spec에서 참조) → store는 003
- Accepted 조건: §5 핵심 질문에 대한 답이 §3 driver 기준으로 정당화될 것. **retrieval 품질 benchmark는 이 ADR의 근거가 아니다** (§2.2 참조)

---

# 2. Context

## 2.1 왜 별도 ADR인가

Architecture §41은 "Embedding + Search Store"를 한 항목으로 묶지만, ADR-001 §2.1에서 분리를 확정했다.

```
Phase 1 규모: 문서 수십 / chunk 수백~수천
→ dense-only에서 exact search로 충분, ANN 불필요
→ store 선택이 retrieval 품질을 거의 결정하지 않음
→ embedding과 같은 ADR에서 평가하면 동일 효과를 double-count
```

즉 이 ADR의 결정 근거는 **품질이 아니라 운영·확장성**이다.

## 2.2 이 ADR이 소유하지 않는 것

- Embedding Model 선택 (ADR-001)
- parser / chunking 전략 (ADR-002)
- retrieval metric 정의 (golden-dataset-spec, retrieval-benchmark-plan)
- **retrieval 품질 순위** — store는 품질 driver가 아니므로 여기서 품질로 후보를 가르지 않는다
- Relational Database 제품 선택 (별도, Architecture §41의 5번 항목)
  → 단, pgvector를 택하면 두 결정이 결합된다. §6에서 그 결합을 명시할 것

## 2.3 S0 (baseline search store) — 선행 필요

ADR-001 §2.1 분리의 직접적 결과. embedding 후보를 Stage2에서 비교하려면 store가 **통제 상수**로 고정돼야 한다.
P0/C0과 같은 층위의 S0가 필요하다.

```
S0 존재·역할  = retrieval-benchmark-plan owner
S0 실제 값    = run manifest owner (NFR-RE01 재현성)
```

**주의:** S0는 "benchmark를 돌리기 위해 고정한 값"이지 **이 ADR의 결정이 아니다.**
S0로 무엇을 쓰든 그게 자동으로 Phase 1 채택 store가 되지 않는다. 편의가 결정을 잠식하지 않도록 분리해 둔다.

---

# 3. Decision Drivers

품질이 빠진 자리에 무엇이 들어오는지가 이 ADR의 핵심이다.

```
D1. Metadata filtering 능력
    corpus manifest의 target_academic_year / topic_slug / supersedes 로 필터링 가능한가.
    temporal hard-negative가 많은 corpus 특성상 실제로 쓰일 축이다.
D2. 운영 복잡도
    혼자 운영하는 개인 프로젝트. 별도 프로세스/컨테이너/백업 대상이 하나 늘어나는 비용.
D3. Postgres 통합 (pgvector)
    RDB를 어차피 쓸 것이라면 store를 별도 제품으로 둘 이유가 있는가.
D4. Phase 2 hybrid retrieval 확장성
    sparse(BM25 등) + dense 결합을 store가 지원하는가, 아니면 애플리케이션에서 합쳐야 하는가.
D5. Migration cost
    Phase 2/3에서 갈아탈 때 재인덱싱·스키마 이전 비용.
D6. 로컬 실행 가능성 / 자원 요구량
    ADR-001 §4.2와 같은 환경 제약 (CPU-only, RAM 7.6 GiB WSL2 할당).
```

→ 가중치 / 우선순위: (미정 — 하원이 채울 것)

---

# 4. Hard Constraints

```
[ ] 별도 서버 프로세스 추가 허용 여부
[ ] 자원 상한 (ADR-001 §4.2 환경 공유 — CPU-only, RAM 7.6 GiB WSL2 할당)
[ ] Phase 1 코드가 store API에 직접 결합해도 되는가
    → Architecture의 DIP(바깥→안) 상 knowledge/ai 모듈이 store 구현에 직접 의존하면 안 됨.
      port 뒤로 숨길 것인지 여기서 확정할지, Architecture가 이미 소유하는지 확인 필요
```

---

# 5. 핵심 질문

```
전용 Vector DB가 필요한가, pgvector면 되는가?
```

이 질문에 "필요하다"가 나오려면 D1/D4에서 pgvector가 실제로 부족하다는 근거가 있어야 한다.
"더 좋아 보여서"는 근거가 아니다.

---

# 6. Considered Options

```
O1. pgvector (Postgres 확장)
O2. 전용 Vector DB (Qdrant / Weaviate / Milvus 등 — shortlist 확정 필요)
O3. 라이브러리 수준 (FAISS 등, 별도 서버 없음)
O4. store 없이 in-memory exact search (Phase 1 규모에서 이론상 가능)
```

| Option | D1 filtering | D2 운영 복잡도 | D3 Postgres 통합 | D4 hybrid | D5 migration |
|---|---|---|---|---|---|
| pgvector | | | | | |
| 전용 Vector DB | | | | | |
| FAISS 등 라이브러리 | | | | | |
| in-memory exact | | | | | |

→ 표 본문: 미작성. **각 칸은 벤치마크 수치가 아니라 조사·근거로 채운다** (§2.2)

O4를 후보에 남긴 이유: Phase 1 규모가 정말 exact search로 충분하다면, "store를 아예 안 쓴다"가
비교 기준선(null hypothesis)이 된다. 이걸 빼고 시작하면 store 도입 자체가 무근거로 전제된다.

---

# 7. Decision

> 미정

---

# 8. Rationale / Consequences

> 입력 대기

---

# 9. Open Dependencies

```
ADR-001 Embedding Model                     Accepted 2026-09-26 — kanana-nano-2.1b, 1792차원, L2 정규화 (차원/정규화가 store 스키마에 영향)
Relational Database 선택                    미착수 (pgvector 택하면 결합)
S0 baseline search store 존재·역할          정의 완료 (retrieval-benchmark-plan §5)
Run Manifest spec                           DRAFT v0.1
S0 실제 값 (benchmark control)              기록 완료 — Stage 2/3 run manifest 12개에 NumPy in-memory exhaustive exact cosine으로 고정
                                            (control 값일 뿐 이 ADR의 store 채택이 아니다, §2.3; 이 ADR은 Proposed)
S0 benchmark series 단위 재사용 규칙        정의 완료 (retrieval-benchmark-plan §11 OQ3)
benchmark_series_id 기록 형식               run-manifest-spec owner
§6 전용 Vector DB shortlist                 미확정
§4 hard constraints                         미확정
```

---

# 10. Revisit Triggers

```
T1. corpus 규모가 exact search 가정을 깨는 수준으로 증가 → ANN 필요
T2. Phase 2 hybrid retrieval 도입 → sparse+dense 결합 요구가 store 선택을 바꿈
T3. Relational Database 결정이 Postgres 이외로 확정 → D3(pgvector 통합) 전제 소멸
T4. metadata filtering 요구가 Phase 1 예상을 넘어섬 (다중 조건 / 범위 질의 / 정렬)
T5. 운영 환경이 단일 머신을 벗어남
```
