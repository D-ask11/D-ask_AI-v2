# ADR-002 — Parser / Chunking 선정

# 1. Status

```
Chunking : Accepted (2026-09-25)
Parser   : Proposed
```

- 작성일: 2026-09-25
- 번호: ADR-003 §1에서 parser/chunking용으로 예약된 번호다.
- 두 축의 상태가 다르다. chunking은 Stage 3 실측 evidence로 결정했고, parser는 P0를 frozen control로만 사용했을 뿐 대안과 비교한 적이 없다.
- Parser Accepted 조건: parser 대안을 비교한 evidence가 생기고 그에 근거해 §5.2가 채워질 것.

---

# 2. Context

System Architecture §41의 기술 선정 순서에서 2순위 항목이다 (ADR-001 §2). Architecture §41은 Embedding ↕ Chunking을 조합 단위로 비교하라고 요구하며, Benchmark Plan §6.3 Stage 3가 그 비교다.

## 2.1 이 ADR이 소유하는 것

- Phase 1 chunking 방식의 채택
- Phase 1 parser의 채택

## 2.2 이 ADR이 소유하지 않는 것

- Embedding Model 선택 (ADR-001)
- Search Store 선택 (ADR-003)
- metric 정의, rank reversal 정의와 결정 규칙 (retrieval-benchmark-plan §3, §6.4)
- P0 / C0 / C1 / C2의 실행 기록과 실제 config 값 (run-manifest-spec, result artifact)
- Stage 3 전체 결과표 (ADR-001 §5.2에 기록. 여기서 다시 쓰지 않는다)

---

# 3. Evidence

Stage 3 (ADR-001 §5.2)는 embedding 3개 × chunking 3개를 동일 source revision과 frozen corpus / Golden v1 / P0 / S0 / K에서 측정했다.

| Chunking | chunk_size / overlap | 총 chunk | calendar 문서당 chunk |
|---|---|---|---|
| C0 | 800 / 0 | 159 | 19 |
| C1 | 400 / 0 | 302 | 36~37 |
| C2 | 800 / 100 | 171 | 21 |

채택 embedding(ADR-001 §6)인 Kanana에서의 chunking 비교:

| Pair | Suff@1 / @3 / @5 | Recall@1 / @3 / @5 | MRR |
|---|---|---|---|
| (Kanana, C0) | 10 / 12 / 12 | 11 / 14 / 14 | 0.9444 |
| (Kanana, C1) | 8 / 12 / 12 | 9 / 13 / 14 | 0.8472 |
| (Kanana, C2) | 10 / 12 / 12 | 11 / 14 / 14 | 0.9444 |

- C1은 C0와 C2에 모두 dominated된다.
- C0와 C2는 aggregate metric이 모두 같다. item 단위로는 서로 상쇄되는 변화가 있다: C2에서 gd-003은 K=1 sufficient를 잃고 gd-004는 얻는다.
- 다른 embedding에서는 chunking 효과가 다르다. Qwen3는 C2에서 K=1·3이 개선되고, BGE-M3는 C2에서 K=1은 개선·K=3은 악화된다. 따라서 아래 결정은 Kanana와의 pair에 대한 것이다 (Benchmark Plan §6.4).

---

# 4. Chunking Decision

```
Chunking : C0
           fixed-size character chunking, chunk_size 800, overlap 0
           정의 = C0 control record
                  (evaluation/chunked/pilot-v0.1/c0/chunk-report.json `control`,
                   config_sha256 a5cbac13fa4aeda3cbe93f4a5ffe4c970a4fe03d009999a9c0aaff599b9b33eb)
근거 pair: (Kanana, C0), Stage 3 실측
```

## 4.1 Rationale

- C1은 Kanana에서 Suff@1, Recall@1·@3, MRR이 모두 낮다.
- C0와 C2 사이에는 측정된 성능 차이가 없다. 따라서 C0 선택은 **성능 우위가 아니라 engineering tie-break**다.
  - C0: 159 chunk, overlap 없음, 기존 frozen control이며 M2 service baseline이 이미 C0-compatible
  - C2: 171 chunk, overlap 100, 측정된 aggregate 향상 없음
- 더 단순하고 추가 indexing/retrieval 비용이 없는 C0를 채택한다.

## 4.2 Limitations

- 결과 차이 대부분이 calendar 5 item에서 발생했다. non-calendar item은 거의 모두 rank 1이라 chunking을 변별하지 못한다.
- `academic-calendar-2026-0409` / `-0618` shared chunk limitation이 모든 config에 남아 있다.
- C0와 C2의 동률은 12 item 규모의 관찰이다. 더 큰 Golden에서 overlap 효과가 나타날 가능성을 배제하지 않는다.
- 현재 결과를 다른 corpus/domain으로 일반화하지 않는다. Confidence: MODERATE.

---

# 5. Parser

## 5.1 현재 상태

P0는 Stage 1~3에서 frozen control로만 사용되었다. 대안 parser와의 비교가 없으므로 이 ADR은 parser를 채택하지 않는다. P0가 benchmark 통제값이라는 사실은 production 채택을 뜻하지 않는다 (retrieval-benchmark-plan §5.1).

## 5.2 Decision

> 입력 대기: parser 대안 비교 evidence

---

# 6. Revisit Triggers

```
T1. ADR-001의 embedding 결정이 바뀜 → chunking 근거 pair가 달라짐 (Benchmark Plan §6.4)
T2. Golden Dataset이 확장되어 non-calendar item이 chunking을 변별하게 됨 → C0 / C2 동률 재확인
T3. parser 결정이 chunk boundary(PDF page, HWP section) 또는 추출 text를 바꿈 → chunking 재측정
T4. Phase 2 hybrid retrieval 도입 → sparse 쪽 chunking 요구가 달라지는 경우
```
