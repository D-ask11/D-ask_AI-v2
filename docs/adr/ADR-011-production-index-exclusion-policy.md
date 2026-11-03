# ADR-011 — Production Index Exclusion Policy

# 1. Status

```
Decision status: Draft (결정 내용은 2026-10-09 사용자가 승인했다. 이 본문은 2차 검토에서 개정했고 1단계 구현 리뷰의 지적을 반영했다. 검토 전이다.)
Implementation status: Resolver, Settings, `load_corpus`, the serving runtime, preflight, `corpus_check` and the declaration tool.
                       `serving_policy`가 판정을, `config.Settings`가 `S0`을, `bootstrap.load_corpus`가 해석 → 선택 → 서빙 집합을,
                       `wiring.build_chat_runtime`이 `LoadedCorpus.served` 인덱싱을, `api.app.create_openai_app`이 시작 로그를,
                       preflight와 `corpus_check`가 같은 `load_corpus`를 같은 설정으로 호출한다.
                       `scripts/serving_policy_declare.py`가 D를 F에서 생성·검증한다. school-v1의 F(5줄)와 D가 package에 있고
                       `--check`와 운영 파서의 `corpus_check`로 확인했다(2026-10-12). 운영 설정(`REQUIRED`, 핀)은 적용하지 않았다. Production 미적용.
```

- **구현 확인 (2026-10-12).** 같은 설정·핀으로 `load_corpus`, preflight, `corpus_check`를 호출한 정책 요약 줄이 세 경로에서 문자 단위로 같다(`documents=14; excluded=5; served=9`, active-only이면 `active=11; superseded=3; served=6`). F를 고치거나 줄이면 `P7`(·`P8`), D를 지우면 `P3`, F를 지우면 `P5`, F와 D를 일관되게 함께 바꾸면 핀이 `P9`로 거부했다. 제외 문서의 raw를 바꾸면 무결성 검사가 거부했다. 이 시험은 독립 복사본에서만 했고 실제 package는 바뀌지 않았다. 자동 시험은 `tests_app/test_school_v1_serving_policy.py`와 `tests_app/test_serving_policy*.py`에 있다.
- **아직 아닌 것.** 이 ADR의 본문은 검토 전이므로 `Accepted`가 아니다(2026-10-09의 승인은 결정 내용에 대한 것이다). 운영 설정(`DASK_CORPUS_EXCLUSIONS_REQUIRED`, 핀)을 적용하지 않았고, school-v1을 운영에 전환하지 않았다(ADR-010 §3.9, §3.10). §3.13의 잔여 위험은 그대로다.

- 범위: **서빙 프로세스**가 시작할 때 manifest에 등록된 문서 중 어떤 문서를 검색 index와 document registry에 올리지 않는가. 멤버십과 서빙 대상의 분리. 그리고 그 정책이 **빠지거나 바뀌거나 어긋나는 것**을 시작 단계에서 막는 방법.
- 이 ADR은 `corpus-manifest-spec.md`의 어떤 정의도 바꾸지 않는다. 멤버십, M-series, M7, `supersedes`, `is_superseded` 파생 규칙은 그 문서가 소유한다. spec §6(저장하지 않는 파생·run 상태)과 M8은 그대로이며 manifest에 필드를 추가하지 않는다. `corpus-scope.yaml`도 바꾸지 않는다(필드는 spec §3 소유).
- 이 ADR이 package에 두는 파일(§3.1)은 spec의 package 구성(scope, manifest, raw) 밖의 파일이다. 정본 validator는 이를 읽지 않으며 판정에 영향이 없다(§3.9).
- [ADR-009](ADR-009-production-corpus-selection.md)(supersedes 기반 active 선택)를 바꾸지 않는다. 이 ADR은 그 선택 **뒤에** 적용된다. 단 §3.11의 로그 항목 하나의 정의를 보완한다.
- 평가 경로(Golden v1, P0/C0/S0, Phase 1·2 benchmark, 기존 runner)는 이 정책의 대상이 아니다(§3.12).

---

# 2. Context

확인된 사실(2026-10-09):

- 운영 로더는 manifest의 **모든** 문서를 읽고 인덱싱한다(`bootstrap.load_corpus`, `bootstrap_index`는 all-or-nothing). 미지원 형식을 건너뛰는 장치가 없다.
- school-v1에서 서빙하지 않기로 한 문서가 있다: 신규 2025학년도 문서 5개([ADR-010](ADR-010-school-v1-corpus-composition-and-reproducibility.md) §3.5)와, 보류 중인 인덱싱 제외 6개(2025 학사일정 3, 스캔 PDF 2, HWPX 1).
- 보류 6개를 manifest에 넣은 시험 패키지(school-v1 7 + 6 = 13건): 정본·런타임 validator는 PASS, `check_corpus`는 3건을 BLOCKING으로 판정했다(스캔 PDF 2건 `EMPTY_OUTPUT`, HWPX 1건 `UNSUPPORTED_SOURCE_TYPE`). 운영에 쓰면 서비스 시작이 거부된다.
- 현재 계약에서는 "등록 = 서빙"이다. 서빙에서 빼려고 manifest에서 빼면 corpus 멤버십이 사라진다(AGENTS.md §6).
- spec §7은 benchmark eligibility를 Run Manifest·Benchmark Plan 소유로 둔다. 서빙 제외는 benchmark와 무관한 세 번째 소비자다.
- 이 repo에 YAML 의존성이 없다(`corpus-scope.yaml`도 정규식으로 읽는다).

**1차 초안의 약점.** 필수 여부를 운영 설정(`DASK_CORPUS_EXCLUSIONS_REQUIRED`) 하나가 정하면, 운영자가 설정을 빠뜨리고 정책 파일도 package에서 빠진 경우(전송 누락 등) 그 package는 정책 없는 legacy package와 구별되지 않는다. 그러면 제외했어야 할 2025학년도 문서가 **조용히** 서빙된다. 또 정책 파일이 있어도 이전 버전이거나 잘렸는지를 알 방법이 없다. 필수 여부는 **package 자신도 말해야** 하고, 그 말과 운영자의 말이 어긋나면 거부해야 하며, 정책 파일은 무결성으로 묶여야 한다.

---

# 3. Decision

## 3.1 세 가지 독립된 진술

| 이름 | 위치 | 누가 | 말하는 것 |
|---|---|---|---|
| **F** 정책 파일 | package 루트 `index-exclusions.jsonl` | package | 어떤 문서를 서빙에서 뺄 것인가 |
| **D** 패키지 선언 | package 루트 `serving-policy.json` | package | 이 package는 제외 정책을 **필요로 한다**, 그리고 그 정책 파일은 이 해시·이 항목 수다 |
| **S** 운영 설정 | `DASK_CORPUS_EXCLUSIONS_REQUIRED` (기본 false) | 운영자 | 이 서비스는 제외 정책을 **적용해야 한다** |
| **P** 운영 핀(선택) | `DASK_CORPUS_SERVING_POLICY_SHA256` (기본 unset) | 운영자 | 운영자가 승인한 선언(D)의 해시 |

- 필수 여부는 F의 존재가 아니라 **D와 S가 일치하는지**로 정한다. 어느 하나라도 혼자서는 정책을 켜거나 끄지 못한다.
- D가 F를 해시로 묶고(§3.3), P가 D를 묶는다(운영자 쪽 기준점). 연결 고리: `P → D → F`.

## 3.2 F — 정책 파일

JSON Lines, UTF-8, 줄마다 객체 하나.

```json
{"document_id": "offcampus-study-2025", "reason_code": "STALE_ACADEMIC_YEAR", "note": "2025학년도본만 있다. 2026학년도본 미확인."}
```

| 키 | 필수 | 의미 |
|---|---|---|
| `document_id` | 예 | 같은 package manifest의 `document_id` |
| `reason_code` | 예 | 아래 enum 중 하나 |
| `note` | 아니오 | 비어 있지 않은 문자열이면 허용. 동작에 영향이 없다 |

```text
UNPARSEABLE_SCAN          텍스트 레이어가 없어 운영 파서가 읽지 못한다
UNSUPPORTED_SOURCE_TYPE   운영 파서가 지원하지 않는 source_type (예: HTML. HWPX는 ADR-012 이후 지원한다)
STALE_ACADEMIC_YEAR       적용 학년도가 지나, 현재 질문의 근거로 쓰지 않는다
POLICY_HOLD               위 셋에 해당하지 않는 정책상 보류
```

reason_code를 늘리는 것은 이 ADR의 개정이다. 위 enum 밖 값은 거부한다. `STALE_ACADEMIC_YEAR`는 문서가 틀렸다는 판단이 아니라 서빙 대상이 아니라는 결정이다.

## 3.3 D — 패키지 선언

JSON 객체 하나, UTF-8.

```json
{
  "schema": 1,
  "index_exclusions": {
    "file": "index-exclusions.jsonl",
    "sha256": "<F의 바이트 SHA-256, 소문자 hex 64자>",
    "entries": 5
  }
}
```

| 규칙 | 거부 조건 |
|---|---|
| `D1` | package 루트의 일반 파일이 아니다(디렉터리, package 밖을 가리키는 symlink), 읽을 수 없다, UTF-8이 아니다 |
| `D2` | JSON 객체가 아니다 |
| `D3` | 최상위 키가 정확히 `schema`·`index_exclusions`가 아니다(누락, **알 수 없는 키**), 최상위 객체에서 **같은 키가 반복**된다, `schema`가 정수 `1`이 아니다. 알 수 없는 `schema` 값은 거부한다 |
| `D4` | `index_exclusions`의 키가 정확히 `file`·`sha256`·`entries`가 아니다, 실제 `index_exclusions` 객체에서 **같은 키가 반복**된다, `file`이 문자열 `index-exclusions.jsonl`이 아니다(경로를 허용하지 않는다), `sha256`이 소문자 hex 64자가 아니다, `entries`가 1 이상의 정수가 아니다 |

- **중복 키는 선언 안에서의 위치로 분류한다.** 최상위 객체의 반복은 `D3`, 실제 `index_exclusions` 객체의 반복은 `D4`다. 그 밖의 값 안에서의 반복(알 수 없는 키의 값, `schema`의 값, `index_exclusions`가 객체가 아닐 때 그 안의 객체)은 `D4`가 아니다. 그 값은 이미 자기 규칙이 거부한다(`D3` 알 수 없는 키·`schema` 불일치, `D4` 형식 오류). 이 경우 ADR의 알 수 없는 키 규칙과 같은 오류만 보고하고 별도의 중복 키 오류를 더하지 않는다.
- JSON을 "마지막 값이 이긴다"로 읽지 않는다. 키가 반복된 파일은 어느 값이 의도인지 알 수 없으므로 조용히 받아들이지 않는다. `NaN`·`Infinity`는 JSON이 아니며 BOM은 벗기지 않는다(`D2`).

- 선언이 있다는 것은 "이 package는 제외 정책 없이는 서빙할 수 없다"는 뜻이다. 선언을 "필요 없음"으로 쓰는 방법은 없다(필요 없으면 D를 두지 않는다).
- **해시 의미.** `sha256`은 F의 **저장된 바이트 그대로**의 SHA-256이다(줄바꿈 정규화, BOM 제거 등 어떤 정규화도 하지 않는다). `entries`는 F의 **물리적 줄 수**다(§3.6의 "줄과 객체"). 유효한 정책 객체의 수가 아니다. P는 D의 저장된 바이트 그대로의 SHA-256이다.
- D의 생성은 손으로 해시를 계산하지 않는다. 생성 도구와 검증 테스트가 있어야 한다(§7).

## 3.4 진리표

입력: S(설정), P(핀), D(선언), F(정책 파일). 다음 표에 없는 조합은 없다. LEGACY는 행 1에서만, APPLY는 행 12에서만 나온다. 나머지는 모두 시작을 **거부**한다. 한 입력에서 둘 이상의 규칙이 해당하면 모두 낸다.

| # | S | P | D | F | 결과 | 규칙 |
|---|---|---|---|---|---|---|
| 1 | false | unset | 없음 | 없음 | **LEGACY** | 이 ADR 이전과 완전히 같다 (Pilot) |
| 2 | false | unset | **있음** | 무관 | 거부 | `P1` package가 요구하는 정책을 운영 설정이 적용하지 않는다 |
| 3 | false | unset | 없음 | **있음** | 거부 | `P2` 선언 없는 정책 파일 |
| 4 | false | **set** | 무관 | 무관 | 거부 | `S0` 핀은 `REQUIRED=true`를 요구한다 (설정 로드 단계) |
| 5 | true | 무관 | **없음** | 무관 | 거부 | `P3` 운영자는 정책을 요구하는데 package가 선언하지 않는다 |
| 6 | true | 무관 | 무효 | 무관 | 거부 | `P4` 선언이 `D1`~`D4`를 어긴다 |
| 7 | true | 무관 | 유효 | **없음** | 거부 | `P5` 선언된 정책 파일 누락 |
| 8 | true | 무관 | 유효 | 있음, `X1`~`X7` 위반 | 거부 | `P6` 정책 파일 무효 |
| 9 | true | 무관 | 유효 | 있음, 해시 ≠ D.`sha256` | 거부 | `P7` 정책 파일이 변경되었다 |
| 10 | true | 무관 | 유효 | 있음, 줄 수 ≠ D.`entries` | 거부 | `P8` 정책 파일이 잘렸거나 늘었다 |
| 11 | true | **set**, D 해시 ≠ P | 있음(유효·무효) | 무관 | 거부 | `P9` 운영자가 승인한 선언이 아니다 |
| 12 | true | unset 또는 일치 | 유효 | 있음, 유효, 해시·줄 수 일치 | **APPLY** | 이후 `X8`(§3.6) |

- 행 4는 설정 로드(`load_settings`)에서 거부한다. 같은 위치에서 `DASK_CORPUS_SERVING_POLICY_SHA256`이 소문자 hex 64자가 아니면 거부하고, `REQUIRED=true`인데 `corpus_manifest_path`가 없으면 거부한다.
- 행 2·3·5가 §2의 약점을 닫는다. 운영자가 설정을 빠뜨려도 선언이 있으면 거부하고(행 2), 선언·정책 파일이 빠져도 운영자가 설정했으면 거부한다(행 5). 둘 다 빠뜨릴 때만 legacy로 보인다(§3.13).
- P가 unset이어도 행 12는 APPLY다. 핀은 선택이다. 단 school-v1의 운영 배포는 핀을 설정해야 한다(ADR-010 §3.9 게이트).

## 3.5 변경·누락 탐지와 무결성

| 이상 | 탐지 | 규칙 |
|---|---|---|
| F 누락 | D가 F를 선언했는데 없다 | `P5` |
| F 변경(내용 수정, 구버전) | F의 바이트 해시 ≠ D의 `sha256` | `P7` |
| F 잘림·추가 | 줄 수 ≠ D의 `entries`(해시가 같아도 D가 불일치하면 둘 다 낸다) | `P8` |
| D 누락 | S가 true인데 D가 없다 | `P3` |
| D 변경, 다른 버전의 package | D의 바이트 해시 ≠ P (P를 설정한 경우) | `P9` |
| D·F를 함께 교체 | P를 설정한 경우에만 탐지 | `P9` |
| 정책이 있는데 운영 설정이 꺼짐 | S가 false인데 D 또는 F가 있다 | `P1`, `P2` |

- **한 번 읽는다.** F와 D의 바이트는 각각 한 번 읽고, 그 바이트로 해시를 계산하고 같은 바이트를 파싱한다(ADR-009의 read-once 원칙). 검증 후 파일을 바꿔도 적용되는 것은 검증한 바이트다.
- **위협 모델.** 이 장치는 **우발적** 이상(잘못된 버전, 전송 누락, 손 편집, 오래된 파일)을 막는다. package 디렉터리에 쓰기 권한이 있는 쪽은 manifest와 raw를 서로 맞게 바꿀 수도 있으며, 이는 기존 운영 접근 경계(ADR-007)의 문제다. P는 운영 환경 파일(`dask.env`)이 package와 다른 통제 아래 있을 때 그 경계를 한 겹 더하지만, 같은 사람이 둘 다 바꾸면 막지 못한다.
- 정본 M-series의 raw SHA-256·size 검증(M10)은 바뀌지 않는다. 이 ADR의 해시는 F·D·P에만 쓴다.
- D가 읽히지 않으면(`D1`: 일반 파일이 아님, package 밖을 가리킴, 읽을 수 없음) 바이트가 없어 해시도 없다. 이때는 `P9`를 판정하지 않는다. `D1`이 이미 거부한다. UTF-8이 아니거나 JSON이 아닌 D는 바이트를 읽었으므로 핀과 대조한다(`P4`와 `P9`가 함께 나올 수 있다).

## 3.6 F 검증 (`X1`~`X8`)

모든 오류를 모아 한 번에 낸다. 각 오류는 줄 번호 또는 `document_id`를 포함한다. 오류 목록은 (줄 번호, 규칙 ID) 순으로 결정적이며, 줄 순서와 무관한 의미 오류(`X5`~`X8`)는 `document_id` 사전순이다.

| 규칙 | 거부 조건 |
|---|---|
| `X1` | package 루트의 일반 파일이 아니다(디렉터리, package 밖을 가리키는 symlink), 읽을 수 없다, UTF-8이 아니다. 줄을 읽을 수 없으므로 이때 `X2`~`X7`은 판정하지 않는다 |
| `X2` | 빈 줄, JSON이 아닌 줄, 객체가 아닌 줄 |
| `X3` | 필수 키 누락, **알 수 없는 키**(철자 오류 포함), 줄의 객체에서 **같은 키가 반복**된다, 값 타입 오류. 다른 값 안의 반복은 그 값 자체의 `X3`(타입 오류, 알 수 없는 키)가 이미 거부한다 |
| `X4` | `reason_code`가 enum 밖이다 |
| `X5` | `document_id`가 manifest에 없다 (**unknown ID**) |
| `X6` | 같은 `document_id`가 두 번 이상 나온다 (**중복 ID**) |
| `X7` | **유효한 정책 객체가 하나도 확인되지 않는다**(아래 "줄과 객체"). 비공백 줄이 있어도 모두 `X2`~`X4` 위반이면 해당한다. 빈 파일은 전송 중 잘림과 구별되지 않는다. 다른 `X` 오류와 **함께 보고될 수 있다** |
| `X8` | 제외와 active 선택을 거친 서빙 대상이 0개다 |

`X1`~`X7`은 표의 행 8(`P6`)로 보고하고 규칙 ID를 함께 남긴다. `X8`은 선택이 끝난 뒤(§3.7 5단계)에 판정한다.

### 줄과 객체

- **줄**은 `\n`으로 나눈 물리적 줄이다. 빈 줄과 공백만 있는 줄도 줄이다(`X2`). 마지막 줄은 개행이 없어도 된다. 빈 파일은 0줄이다. `\r`은 특별 취급하지 않는다(JSON의 공백이다). `\u2028` 같은 문자로는 나누지 않는다(JSON 문자열 안에서 합법이다). 줄 수는 `P8`의 기준이며 `X7`과 무관하다.
- **유효한 정책 객체**는 `X2`·`X3`·`X4`를 모두 통과한 줄이다. `X5`(manifest에 없는 문서)와 `X6`(중복)은 객체를 manifest와, 그리고 다른 줄과 관계 짓는 판정이라 유효성에 넣지 않는다. 그래서 알 수 없는 문서를 가리키는 잘 만들어진 객체만 있는 파일은 `X5`이며 `X7`이 아니다.
- `X7`은 **비공백 줄 수와 유효 객체 수를 구분한다.** 비공백 줄이 3개여도 유효 객체가 0개이면 `X7`이다. 줄 수와 해시 검증(`P7`, `P8`)의 의미는 이로써 바뀌지 않는다. 예: 줄이 모두 잘못된 파일이 선언과 해시·줄 수가 맞아도 `X2`~`X4`와 `X7`만 나오고 `P7`, `P8`은 나오지 않는다.

### 오류 보고

각 위반은 `verdict`(진리표의 판정: `S0`, `P1`~`P9`, 선택 뒤의 `X8`), `rule`(`D1`~`D4`는 verdict `P4` 아래, `X1`~`X7`은 verdict `P6` 아래의 세부 규칙이며 그 밖에는 verdict와 같다), `code`(기계가 읽는 원인), 줄 번호 또는 `document_id`를 가진다. 한 입력에서 해당하는 위반은 **모두** 보고한다.

**보고 순서**는 결정적이다.

1. verdict 순서: `S0`, `P1`, `P2`, `P3`, `P4`, `P5`, `P6`, `P7`, `P8`, `P9`, `X8`.
2. 같은 verdict 안에서는 줄에 묶인 오류(`D1`~`D4`, `X1`~`X4`)가 먼저 (줄 번호, 규칙 ID) 순이고, 줄에 묶이지 않은 관계 오류(`X5`~`X8`)가 그 뒤에 (`document_id` 사전순, 규칙 ID) 순이다. 그래서 정책 파일의 줄 순서를 바꿔도 `X5`·`X6`의 보고는 같다.

**원인 코드.** 이 목록은 기계가 읽는 인터페이스다. 코드를 바꾸는 것은 인터페이스 변경이다.

| 규칙 | `code` |
|---|---|
| `S0` | `PIN_WITHOUT_REQUIRED`, `PIN_NOT_SHA256`, `REQUIRED_WITHOUT_MANIFEST` |
| `P1` | `DECLARATION_NOT_ENFORCED` |
| `P2` | `POLICY_UNDECLARED` |
| `P3` | `DECLARATION_MISSING` |
| `D1`, `X1` | `NOT_REGULAR`, `ESCAPES`, `UNREADABLE`, `NOT_UTF8` |
| `D2` | `INVALID_JSON`, `NOT_OBJECT` |
| `D3` | `DUPLICATE_KEY`, `MISSING_KEY`, `UNKNOWN_KEY`, `BAD_SCHEMA` |
| `D4` | `DUPLICATE_KEY`, `MISSING_KEY`, `UNKNOWN_KEY`, `BAD_TYPE`, `BAD_FILE`, `BAD_SHA256`, `BAD_ENTRIES` |
| `P5` | `POLICY_FILE_MISSING` |
| `X2` | `BLANK_LINE`, `INVALID_JSON`, `NOT_OBJECT` |
| `X3` | `DUPLICATE_KEY`, `MISSING_KEY`, `UNKNOWN_KEY`, `BAD_TYPE` |
| `X4` | `INVALID_REASON_CODE` |
| `X5` | `UNKNOWN_DOCUMENT_ID` |
| `X6` | `DUPLICATE_DOCUMENT_ID` |
| `X7` | `NO_ENTRIES` |
| `P7` | `POLICY_HASH_MISMATCH` |
| `P8` | `POLICY_ENTRY_COUNT_MISMATCH` |
| `P9` | `PIN_MISMATCH` |
| `X8` | `NO_SERVED_DOCUMENTS` |

## 3.7 적용 순서

ADR-009 §3.3의 순서에 정책 해석을 끼운다. manifest는 한 번만 읽는다.

```text
1. manifest.jsonl 읽기                          (read_manifest, 1회)
2. 정본 M-series 검증 + raw SHA-256·size 검증      (validate_records — 제외될 문서의 raw도 검증한다)
3. 서빙 정책 해석                                (§3.4의 12행. S·P·D·F를 한 번씩 읽고 판정. 이 레코드 집합에 대해 X5·X6)
4. active 선택                                  (select_active — active_only일 때만, **전체 레코드**에 대해)
5. 서빙 대상 = active 중 제외되지 않은 문서          (X8)
6. 서빙 대상만 parse → chunk → embed → 인덱싱      (bootstrap_index)
```

- 4단계는 제외 여부와 무관하게 전체 레코드에 적용한다. 그래서 **제외된 문서가 전임자를 되살리지 않는다.** `A <- B`에서 B를 제외해도 A는 계속 superseded이고 서빙되지 않는다.
- ADR-009 §3.2의 거부(fork, cross-topic edge, 날짜 역전, 날짜 형식)는 제외된 문서에도 그대로 적용된다. 제외가 선택 오류를 가리지 않는다.
- 제외 문서도 2단계에서 raw 무결성을 통과해야 한다. 제외는 삭제도 멤버십 변경도 아니다.
- 3단계가 거부하면 4~6단계는 실행하지 않는다. 그러므로 그 입력의 선택 오류(ADR-009 §3.2)는 보고되지 않는다. 3단계를 통과하면 4단계와 5단계의 거부(`ActiveSelectionError`, `X8`)는 각각 단독으로 나온다. 3단계의 정책 위반은 `ServingPolicyError`로, 4단계는 `ActiveSelectionError`로 나오며 둘 다 `ValueError`다.

## 3.8 제외의 의미

- 제외 문서는 parse·chunk·embed·인덱싱·registry 등록을 하지 않는다. manifest, raw 파일, M-series 판정은 그대로다.
- `GET /documents/{id}`는 404다(registry에 없다. superseded와 같다).
- 알려진 한계(ADR-009 §5.2와 같다): 제외 문서의 바이트를 Document API로 업로드하면 새 문서로 등록되어 인덱싱된다(admin 전용). 이 정책은 업로드 경로를 막지 않는다.

## 3.9 기존 pilot-v0.1 호환성

- Pilot package에는 D도 F도 없고 S의 기본값이 false이며 P는 unset이다. 진리표 행 1이므로 모든 동작이 이 ADR 이전과 **바이트 단위로** 같다.
- 기본값이 false인 이유: 현재 운영 동작을 바꾸지 않는다. 정책을 켜는 것은 운영자가 `dask.env`에서 하는 명시적 결정이다(ADR-009 §3.3과 같다).
- Pilot에 `REQUIRED=true`를 주면 거부된다(행 5). 의도된 동작이다. Pilot package에는 D·F를 만들지 않는다(Pilot은 변경하지 않는다).
- 로더의 기본 인자와 `Settings()` 기본값이 바뀌지 않는다. 기존 테스트는 수정 없이 통과해야 한다.
- 기본 설정(행 1)에서는 preflight의 `corpus` check 출력(`documents=N`)과 `corpus_check`의 출력·종료 코드 계약도 지금과 같다. §3.10이 preflight를 항상 `load_corpus`로 부르게 하더라도, `load_corpus(..., active_only=False).documents`는 `load_corpus_package`와 같은 결과다(ADR-009 §4).
- school-v1이 Pilot 레코드를 포함해도(ADR-010 §3.1) Pilot의 동작은 바뀌지 않는다. school-v1 package는 D·F를 갖는다. 따라서 `REQUIRED=false`로 school-v1을 서빙하려고 하면 거부된다(행 2).
- 정본 `scripts/corpus_tools.py validate`와 런타임 `validate_corpus_package`는 `serving-policy.json`과 `index-exclusions.jsonl`을 읽지 않는다. 이 파일들의 유무가 두 validator의 판정을 바꾸지 않음을 테스트로 고정한다(M-series 불변).

## 3.10 preflight와 Runtime의 동일한 정책 해석

- 정책 해석(§3.4)은 **하나의 구현**이다(`dask.composition_root.serving_policy`의 `resolve_serving_policy`, 선택 뒤의 서빙 집합 판정은 같은 모듈의 `served_after_selection`). 서비스(`wiring`), preflight, `corpus_check`가 모두 `bootstrap.load_corpus`를 통해 그것을 부른다. 두 번째 구현을 만들지 않는다. 그러면 "preflight는 통과, 서비스는 거부"가 구조적으로 생기지 않는다.
- preflight는 **언제나** 같은 `Settings`(S, P 포함)로 `load_corpus`를 호출한다. 현재처럼 active-only가 꺼져 있으면 `load_corpus_package`로 돌아가는 분기를 정책에는 두지 않는다. 그렇지 않으면 행 2·3을 preflight가 놓친다.
- preflight는 다음을 보고한다. 정책 거부는 preflight의 `corpus` check 실패이며 규칙 ID(`P1`~`P9`, `S0`, `X1`~`X8`, `D1`~`D4`)를 포함한다. `corpus_check`는 같은 줄(같은 함수 `serving_policy_summary`가 만든다)을 마지막에 출력한다.

```text
serving_policy=enforced; declaration_sha256=<앞 12자>; exclusions_sha256=<앞 12자>; entries=5; pin=matched|unset;
documents=N; excluded=E; active=M; superseded=K; served=S
(행 1, LEGACY: 출력은 §3.9대로 지금과 같다. `manifest/raw integrity valid; documents=N`, active-only이면 `...; active selection applied; documents=N; active=M; superseded=K`. 위 한 줄은 정책이 적용될 때만 나온다.)
```

- **일치 테스트:** §3.4의 입력 조합(S × P × D의 상태 × F의 상태 × 해시·줄 수 일치 여부)을 **전수 열거**해, 같은 입력을 런타임 `load_corpus`와 preflight·`corpus_check`에 주어 **같은 판정, 같은 규칙 ID, 같은 서빙·제외 집합**임을 요구한다. 전수 열거 결과 LEGACY는 행 1에서만, APPLY는 행 12에서만 나와야 한다. `D1`~`D4`, `X1`~`X8`도 각각 같은 방식으로 확인한다.

## 3.11 관측

시작 로그(`chat runtime assembled`)에 다음을 남긴다. 제외된 `document_id`와 `reason_code` 목록도 남기며 문서 내용은 남기지 않는다(NFR-O02). 제외 목록(`document_id`와 `reason_code`)은 같은 시작 단계의 별도 레코드 `corpus serving policy applied`에 남긴다(ADR-009의 `corpus active selection applied`와 같은 방식이며 정책이 적용될 때만 나온다). `note`는 어느 쪽에도 남기지 않는다.

```text
corpus_document_count          package 전체
excluded_document_count        정책 항목 수
superseded_document_count      ADR-009 선택이 제외한 문서 수 (정책과 무관)
indexed_document_count         실제 서빙 수
corpus_active_only
corpus_exclusions_required     S
corpus_serving_policy_sha256   D 바이트의 SHA-256. 정책이 없으면 null
corpus_exclusions_sha256       F 바이트의 SHA-256. 정책이 없으면 null
corpus_exclusions_entries      F의 항목 수. 정책이 없으면 null
corpus_serving_policy_pinned   P가 설정되어 D와 일치했는가
```

- **정의 보완:** 현재 `superseded_document_count`는 `corpus_document_count − indexed`로 계산된다. 제외가 생기면 제외 문서가 superseded로 섞여 센다. 이 ADR은 이를 선택이 제외한 문서 수로 정의하고, 한 문서가 둘 다에 해당하면(superseded이면서 제외) 각각에서 센다. `indexed = documents − |제외 ∪ superseded|`.
- **두 제외 집합을 혼동하지 않는다.** *정책 집합*(F의 모든 항목, 인터페이스의 `ServingPolicyResolution.excluded`)과 *정책이 서빙에서 실제로 뺀 집합*(정책 집합 ∩ active 후보, `ServedSelection.policy_dropped`)은 다르다. superseded이면서 F에 있는 문서는 앞의 집합에만 있다. 로그의 `excluded_document_count`는 정책 집합의 크기이고, 서빙 수는 `ServedSelection.served`의 크기다. `indexed = documents − |정책 집합 ∪ superseded|`이며 두 조건에 모두 해당하는 문서는 한 번만 센다. 한 집합을 다른 집합 자리에 쓰면 그 문서를 두 번 빼게 된다.
- `corpus_check`는 문서를 `ACTIVE` / `INACTIVE`(superseded by …) / `EXCLUDED`(reason_code)로 표시한다. 제외 문서는 parse하지 않으므로 그 실패는 판정을 막지 않는다. 한 문서가 둘 다에 해당하면 `EXCLUDED`로 표시하고 `superseded_by`도 보고한다. 서빙 대상 문서의 실패는 지금처럼 `CORPUS NOT READY`다.

## 3.12 평가 경로 분리

```text
운영 서빙   build_chat_runtime → bootstrap.load_corpus(active_only=..., 서빙 정책)
평가        scripts/* → bootstrap.load_corpus_package → bootstrap_index          (변경 없음)
```

- `load_corpus_package()`와 `bootstrap_index()`의 시그니처와 동작은 바뀌지 않는다. `load_corpus_package`는 항상 검증된 모든 문서를 반환하고 D·F를 읽지 않으며, 파일이 있다고 거부하지 않는다(행 2·3은 서빙 경로에만 적용된다).
- 평가 runner 4개(`phase2_runner`, `phase2_final_runner`, `generation_baseline_runner`, `retrieval_latency`)는 `load_corpus_package`를 직접 호출하며 정책에 접근하지 않는다. 테스트가 이를 고정한다(ADR-009 §4와 같은 방식).
- 이유: 정책이 평가 경로로 새면 Golden v1의 evidence 문서가 인덱싱되지 않아 문항이 조용히 제외된다. AGENTS.md §5.9가 금지하는 변경이다. Golden v1은 제외가 적용된 corpus로 평가할 수 없다. 그 구성의 품질 측정과 진단 실행의 조건은 ADR-010 §3.10이 정한다.

## 3.13 구조적 잔여 위험

**행 1의 모호성.** S가 false이고 P가 unset이고 D와 F가 모두 없는 package는, 정책이 필요 없는 legacy package와 구별되지 않는다. school-v1에서 이 일이 생기려면 전송이 D와 F를 모두 빠뜨리고 운영자도 S를 설정하지 않아야 한다. 이 ADR은 이를 **설계만으로는 닫지 못한다.** 닫는 수단은 절차다.

1. ADR-010 §3.9 게이트: school-v1의 운영 전환은 S=true와 P 설정을 요구하고, preflight 출력이 `serving_policy=enforced; pin=matched`와 기대한 `excluded`·`served` 수를 보여야 한다.
2. 시작 로그의 `corpus_exclusions_required=false`와 `corpus_serving_policy_sha256=null`은 school-v1에서 이상 신호다.
3. 시작 후 `served` 수가 기대한 값(ADR-010 §3.5)과 같은지 확인한다.

설계로 닫는 방법(릴리스가 기대하는 package 선언 해시를 코드로 운반)은 §5에 기록하고 보류한다.

---

# 4. Consequences

## 4.1 얻는 것

- 파서가 읽지 못하는 문서와 정책상 서빙하지 않는 문서를 corpus 멤버십·원본·검증을 유지한 채 서빙에서 뺄 수 있다.
- 정책 필요 여부를 package와 운영자가 **각각** 말하게 해, 한쪽의 누락이나 어긋남(행 2·3·5)이 시작 단계에서 드러난다.
- 정책 파일의 누락·변경·잘림이 해시와 항목 수로 드러난다(행 7·9·10). 운영자가 핀을 설정하면 선언의 교체도 드러난다(행 11).
- 정책이 manifest 밖에 있어 spec, M-series, `corpus-scope.yaml`, 정본 validator, 평가 도구가 바뀌지 않는다.
- 시작 로그에 세 해시가 남아 어느 정책으로 서빙했는지 추적된다.

## 4.2 비용과 알려진 한계

- **구조적 잔여 위험(§3.13).** 선언도 정책 파일도 없고 설정도 없는 package는 legacy와 같다. 절차로 막는다.
- **파일이 둘이 되었다.** F와 D를 일관되게 유지해야 한다. 손으로 해시를 계산하면 실수가 나므로 생성 도구가 필요하다(§7). F가 바뀌면 D도 바꾸고, 핀을 쓰면 `dask.env`도 바꿔야 한다.
- **P는 선택이다.** 핀을 쓰지 않으면 D·F를 함께 교체하는 이상은 탐지되지 않는다. 운영 배포 요건은 ADR-010 §3.9가 정한다.
- **서빙 구성의 품질이 측정되지 않는다.** 제외는 검색 대상을 줄일 뿐이며 그 구성을 평가할 세트가 없다(§3.12, ADR-010 §3.10).
- **주제가 비어 질문이 근거 부족으로 이어진다.** 예: 교외체험학습 문서를 모두 제외하면 그 질문은 서빙에서 답할 근거가 없다. 오래된 문서를 현행처럼 답하는 것보다 안전하다는 판단이며 의도된 것이다.
- **active 선택 오류가 제외된 계보에도 적용된다.** 제외된 문서만 있는 계보에 fork가 있어도 active-only가 켜져 있으면 `ActiveSelectionError`로 거부된다. 제외가 오류를 가리지 않게 한 의도된 선택이다. 현재 school-v1의 제외 대상에는 해당 사례가 없다.
- 로그 항목 `superseded_document_count`의 계산이 바뀐다. 이 값을 읽는 외부 도구가 있다면 영향을 받는다. 확인된 소비자는 없다.
- `reason_code`가 사실인지(예: `UNPARSEABLE_SCAN`인 문서가 실제로 파싱에 실패하는지)는 이 정책이 검증하지 않는다. 제외 문서는 parse하지 않기 때문이다.
- 위협 모델은 우발적 이상이다(§3.5).

---

# 5. Alternatives

| 대안 | 기각 이유 |
|---|---|
| F가 있으면 적용하고 없으면 적용하지 않는다 | 필수 정책의 누락이 "정책 없음"과 구별되지 않는다. **사용자 요구에 반한다** |
| 운영 설정 S 하나로만 필수 여부를 정한다(1차 초안) | S와 F를 모두 빠뜨리면 조용히 legacy가 된다. package가 자신의 요구를 말하지 못한다 |
| package 선언 D 하나로만 필수 여부를 정한다 | D가 누락되면 선언이 없는 것과 같다. 운영자의 독립된 진술이 없다 |
| 선언을 `corpus-scope.yaml`에 둔다 | scope 필드는 spec §3이 소유한다. 계약 변경이다. 주석에 규칙을 싣는 것은 계약을 우회하는 것이다 |
| 선언을 manifest 필드로 둔다 | spec §6.2·§6.3·M8의 "run·파생 상태를 저장하지 않는다"에 반한다. spec 소유자의 결정이다 |
| 핀 P를 필수로 한다 | S와 중복되고, 정책 변경마다 개발·테스트 환경의 설정도 바꿔야 한다. 운영 배포 요건(ADR-010 §3.9)으로 대신한다 |
| 릴리스가 기대하는 선언 해시를 코드로 운반(예: 릴리스에 corpus별 기대 해시 목록) | §3.13의 잔여 위험을 설계로 닫는다. 그러나 코드 릴리스와 corpus 데이터가 묶이고, 런타임이 corpus 식별자를 읽는 새 규칙이 필요하다. 잔여 위험이 실제로 문제가 되면 재검토한다 |
| 환경변수 ID 목록(`DASK_CORPUS_EXCLUDE_IDS`) | package와 함께 버전 관리되지 않고, 오타를 막으려면 같은 검증이 필요하다 |
| 미지원 `source_type`을 로더가 자동으로 건너뜀 | 스캔 PDF(`EMPTY_OUTPUT`)와 정책 제외를 해결하지 못하고, 조용한 누락이다. ADR-009 §3.2와 같은 이유로 거부한다 |
| 제외된 문서의 전임자를 되살림 | 이전 개정본이 검색에 나오는 ADR-009의 문제를 되살린다 |
| manifest에서 서빙 제외 문서를 뺌 | corpus 멤버십이 사라진다. AGENTS.md §6 |

---

# 6. Revisit triggers

- §3.13의 잔여 위험이 실제로 발생했거나 발생할 뻔했을 때(릴리스 운반 기대 해시 도입 검토).
- 핀 없이 운영하다 D·F 교체가 문제가 되었을 때(핀 필수화).
- 제외된 계보에서 선택 오류를 허용해야 하는 사례가 생길 때.
- `reason_code`를 늘리거나 선언 `schema`를 올려야 할 때(다른 서빙 정책이 같은 선언에 들어올 때).
- 영속 저장소가 도입되어 서빙 집합을 build membership으로 표현해야 할 때(ADR-009 §7, persistence-design D3·D5).
- 제외가 적용된 서빙 구성의 품질을 측정할 평가 세트가 만들어질 때.
- spec 소유자가 멤버십과 서빙 대상의 구분을 spec에 넣기로 결정할 때(이 ADR의 위치를 다시 정한다).

---

# 7. 예상 구현 변경 범위 (결정이 아님)

이 ADR은 코드를 바꾸지 않는다. 구현 시 변경 범위는 다음과 같다.

| 대상 | 변경 |
|---|---|
| `src/dask/composition_root/serving_policy.py` (신규, **구현됨**) | 서빙 정책 해석 함수 하나(§3.4)와 선택 뒤의 서빙 집합 판정(`X8`): D·F 읽기·검증(`D1`~`D4`, `X1`~`X7`), 해시·줄 수·핀 비교. 표준 라이브러리와 `corpus_package`의 `ManifestRecords` 타입만. `corpus_package.py`는 바꾸지 않는다 |
| `src/dask/composition_root/bootstrap.py` (**구현됨**) | `load_corpus(manifest_path, *, active_only, exclusions_required=False, serving_policy_sha256=None)`가 §3.7의 순서를 적용. `LoadedCorpus`에 `serving_policy`, `served`, `policy_excluded`, `policy_dropped` 추가(`active`의 의미는 불변). `load_corpus_package`는 정책을 읽지 않는 내부 단계(`_validated_records`, `_load_sources`)만 쓴다 |
| `src/dask/composition_root/config.py` (**구현됨**) | `corpus_exclusions_required`(기본 false), `corpus_serving_policy_sha256`(기본 None), `DASK_CORPUS_EXCLUSIONS_REQUIRED`·`DASK_CORPUS_SERVING_POLICY_SHA256`. `S0`은 `serving_policy.settings_violations`를 호출한다(두 번째 구현 없음). 빈 핀 변수는 다른 선택 설정처럼 unset이다 |
| `src/dask/composition_root/wiring.py` (**구현됨**) | `load_corpus`에 `settings.corpus_exclusions_required`·`settings.corpus_serving_policy_sha256` 전달, 인덱싱·레지스트리 입력을 `LoadedCorpus.served`로, `ChatRuntime`에 `superseded_document_count`·`excluded_document_count`·`serving_policy` 추가, `corpus serving policy applied` 로그 |
| `src/dask/api/app.py` (**구현됨**) | `chat runtime assembled`의 `superseded_document_count`를 `corpus − indexed` 계산에서 `ChatRuntime` 값으로 교체하고 제외·해시·핀 항목 추가 (API 응답 스키마 불변) |
| `src/dask/composition_root/corpus_check.py`, `scripts/deploy/corpus_check.py` (**구현됨**) | `check_corpus`가 두 설정을 `load_corpus`에 넘기고, 거부는 `policy_error`와 위반 목록(verdict·rule·code)으로 보고한다. `EXCLUDED`(reason_code) 상태, 제외 문서는 parse하지 않음, superseded이면서 제외이면 `EXCLUDED`와 `superseded_by` 유지. CLI는 `--manifest`를 설정의 매니페스트 경로로 쓰고 위반을 줄마다 출력한다 |
| `scripts/deploy/preflight.py` (**구현됨**) | `load_corpus_package` 분기를 없애고 항상 `load_corpus`를 같은 설정(`active_only`, 필수 여부, 핀)으로 호출. 정책 적용 시 §3.10의 출력, 거부 시 `ServingPolicyError` 문장(verdict·rule·code) 그대로. `corpus_loader` 주입점의 시그니처가 설정을 받도록 바뀌었다 |
| `scripts/serving_policy_declare.py` (**구현됨**) | D 생성·검증(`--check`). F를 한 번 읽어 scratch 디렉터리에서 `resolve_serving_policy`(`required=True`, 핀 없음)에 판정시키고, D의 해시·줄 수는 resolver가 보고한 값을 쓴다(규칙·계산 재구현 없음). package 디렉터리 `flock`(협조하는 실행 사이의 직렬화, 잠금 파일 없음). 기존 D는 `--overwrite` 없이 덮어쓰지 않고, `--overwrite`는 hard link 백업 후 원자적으로 교체하며 검증 실패 시 원본 inode를 되돌린다. 비협조 프로세스의 변경은 막지 못하고 검증 전후에 감지만 한다(종료 코드 7). 성공은 "그 시점에 일치"이며 영구 보장이 아니다. 서비스는 시작마다 다시 검증한다. `corpus_tools.py`는 바꾸지 않는다 |
| `deploy/dask.env.example`, `deploy/README.md` (**구현됨**) | 설정 2개와 운영 절차, 점검 순서, 핀 설정 |
| 테스트 (**구현됨**; 위 파일들. 이번 검토에서 실행해 통과를 확인했고, 항목별 범위를 이 열과 대조 검토하지는 않았다) | §3.4 입력 조합 전수 열거(LEGACY는 행 1만, APPLY는 행 12만), `D1`~`D4`, `X1`~`X8`, 적용 순서(제외 후 전임자 비부활, 제외 문서의 선택 오류 유지), 기존 Pilot 동작 불변, 평가 경로 불변, preflight·런타임·`corpus_check` 일치(같은 규칙 ID), 정본·런타임 validator가 D·F의 유무에 영향받지 않음, 로그 항목 |
| `evaluation/corpus/school-v1/index-exclusions.jsonl`, `serving-policy.json` (**구현됨**) | F 9줄(ADR-010 §3.5의 2025학년도 5개 `STALE_ACADEMIC_YEAR` + 최신 2026 학사일정·학생생활규정·기숙사 안내·교과서 목록(M7-13) `POLICY_HOLD` 4개)과 그것을 묶는 D. D의 SHA-256 `a75873ba50a5200a21ceb72f8f4bc6502c571ec16088fda8b57665ff411445e7`는 참고용 기록이며 기준은 파일 자체다(이전 값: M7-13 이전 F 8줄의 D `85f3c74ac510189415a899bc1e96c2984f25a59bc5d0197a12ce3edaa38279a6`, 기숙사 안내를 서빙하던 F 7줄 `d586a55f41a33f4ab2e6a90a23c675ca7f635a83bd25e34b5aaa998625202cf1`, 학사일정 보류만 있던 F 6줄 `627cfded13575134df9410797714de61596f10b4ebc898dac3f1ee848d1cb82b`, 생활규정 보류만 있던 F 6줄 `64b1881502b2236cfc160aea8dbaecd2e3963ad59049e689d283ca89d2e9b50c`, F 5줄 `5e73cb84db57173800e27d25676199dbdd0bea9e49e9e5fb58f2926185f3ba5f`) |

school-v1의 초기 F:

```text
offcampus-study-2025                              STALE_ACADEMIC_YEAR
curriculum-plan-2025-credit-0320                  STALE_ACADEMIC_YEAR
curriculum-plan-2025-credit-0522                  STALE_ACADEMIC_YEAR
academic-calendar-2025-0604-summer-construction   STALE_ACADEMIC_YEAR
academic-calendar-2025-0718-summer-vacation       STALE_ACADEMIC_YEAR
academic-calendar-2026-0618                       POLICY_HOLD           (2026-10-13 추가, 아래)
student-conduct-rules-20250626                    POLICY_HOLD           (2026-10-12 추가, 아래)
dormitory-life-2026                               POLICY_HOLD           (2026-10-13 추가, 아래)
```

**2026-10-13 추가 1건의 근거 (M7-9A, enum은 늘리지 않았다).**

- `academic-calendar-2026-0618`: 2026학년도 연간 학사일정의 최신 개정본(PDF)이다. M7-6의 실제 LLM 평가(30문항×3회)에서 날짜 오답 5건 중 4건이 이 PDF에서 나왔다. `pdftotext -layout`이 만든 격자 텍스트를 800자 chunk로 자르면 19개 chunk 중 월 머리글을 가진 것이 쪽당 2개뿐이고, 나머지 격자 chunk에는 월·학기 라벨이 없어 모델이 월을 추측했다. 학년도가 2026이고 문서 자체가 틀린 것도 아니므로 `STALE_ACADEMIC_YEAR`는 사실과 맞지 않고, "위 셋에 해당하지 않는 정책상 보류"인 기존 `POLICY_HOLD`가 정의대로 해당한다. 새 코드를 만들지 않았다. 이유는 `note`에 적었다.
- 이 문서는 체인의 최신 개정본이며 이전 3개(`…-0223`, `…-0312`, `…-0409`)를 직접 대체한다. §3.7 적용 순서의 4단계가 제외 여부와 무관하게 전체 레코드에 적용되므로 **이전 3개는 active-only가 켜진 상태에서 계속 INACTIVE이고 되살아나지 않는다**(`corpus_check`: `INACTIVE (superseded by …)`).
- **active-only가 꺼진 구성에서는 이 3개 구버전이 서빙된다**(`served=8; superseded=0`). `corpus_check`·preflight는 두 모드 모두 READY를 내므로 이 오설정은 READY로 걸러지지 않는다. 합격 기준은 `DASK_CORPUS_ACTIVE_ONLY=true`와 `active=13; superseded=3; served=5` 확인이다(ADR-010 §3.9).
- 해제 조건: 격자 구조를 보존하는 추출 도입 또는 달력 질문 한정 정책의 승인. 해제하면 이 줄을 지우고 D와 핀을 다시 만든다. 이 항목의 승인은 이를 담은 PR의 리뷰·병합에 한정된다. 운영 배포 승인이 아니며 이 ADR(Draft)을 Accepted로 바꾸지도 않는다. 운영 배포는 NO-GO다(ADR-010 §3.10 게이트 미충족).

**2026-10-12 추가 1건의 근거 (enum은 늘리지 않았다).**

- `student-conduct-rules-20250626`: 학교알리미의 2025-06-26 개정 공시본이며 이후 개정 여부를 확인하지 못했다. 적용 학년도가 없으므로(`target_academic_year: null`, N/A) `STALE_ACADEMIC_YEAR`는 사실과 맞지 않아 쓰지 않았다. "위 셋에 해당하지 않는 정책상 보류"인 `POLICY_HOLD`가 정의대로 해당하므로 새 코드(예: `CURRENT_STATUS_UNVERIFIED`)를 만들지 않았다. 이유는 `note`에 적었다. 현행 여부가 확인되면 이 항목을 지운다(D와 핀이 함께 바뀐다).
- 이 코드가 사실인지는 이 ADR의 정책이 검증하지 않는다(§4.2). `tests_app/test_school_v1_serving_policy.py`가 실제 파일로 확인한다(37쪽·71 chunk로 파싱됨).
- **`dormitory-life-2026`의 `UNPARSEABLE_SCAN` 제외는 같은 날 해제했다.** 처음 등록한 인쇄 PDF는 글꼴이 0개라 `EMPTY_OUTPUT`이었으므로 `UNPARSEABLE_SCAN`으로 제외했고, 같은 게시글 본문의 UTF-8 텍스트를 확보한 뒤 `document_id`를 유지한 채 활성 원본을 TXT로 바꿨다([ADR-013](ADR-013-txt-source-type-and-parser.md)). 그 줄을 지웠고 D를 다시 만들었다. 인쇄 PDF는 `held/raw/9660688/`에 보존한다.
- **`dormitory-life-2026`을 `POLICY_HOLD`로 보류했다(2026-10-13, enum을 늘리지 않았다).** 위 해제는 파싱 문제만 풀었다. 이 문서는 로그인이 필요한 게시판의 본문 snapshot이라 익명 학생 파일럿에 공개해도 되는지 학교 승인이 확인되지 않았고, 벌점표의 병합 점수가 평탄화되어 틀린 벌점을 말할 위험이 확인되었다(ADR-013 §3.6, §8). 원본 TXT와 manifest 등록은 유지하며 해제 조건은 ADR-013 §8에 있다.
- **현재 서빙 집합 (세 보류를 모두 적용)**: `documents=16; excluded=8; served=8`(서빙 chunk 150), active-only이면 `active=13; superseded=3; served=5`(서빙 chunk 93). 운영 핀을 설정한 운영자는 새 D의 해시로 다시 승인해야 한다.
- **2026-10-19 (M7-12) 갱신.** 서빙 문서 1건(`curriculum-plan-2026-credit-s2`, HWPX)을 등록했다. 제외 항목은 늘리지 않았으므로 **F(`c214a939…`)와 D(`85f3c74a…`)는 그대로이고 운영 핀은 바뀌지 않는다.** 서빙 집합은 `documents=17; excluded=8; served=9`(chunk 153), active-only이면 `active=14; superseded=3; served=6`(chunk 96)이다. 이 ADR의 규칙과 reason code는 바뀌지 않았다.
- **2026-11-03 (M7-13) 갱신.** `textbook-list-2026`을 등록하면서 `POLICY_HOLD` 한 줄을 F에 추가했다(F 9줄, SHA-256 `2ac0941e…`). 그래서 **D는 `a75873ba50a5200a21ceb72f8f4bc6502c571ec16088fda8b57665ff411445e7`로 다시 만들어졌고(`scripts/serving_policy_declare.py --overwrite`) 운영 핀을 다시 승인해야 한다.** 이 ADR의 규칙과 reason code는 그대로이며 새 enum은 없다. 서빙 집합은 `documents=18; excluded=9; served=9`(chunk 153), active-only이면 `active=15; superseded=3; served=6`(chunk 96)이다. 서빙 문서와 chunk 수는 변하지 않았다.

보류 중인 인덱싱 제외 6개를 등록하게 되면 `UNPARSEABLE_SCAN`(2), `UNSUPPORTED_SOURCE_TYPE`(1), `STALE_ACADEMIC_YEAR`(3)로 추가한다. 이는 별도 변경이며, F가 바뀌므로 D(와 핀)도 함께 바뀐다.

변경하지 않는 것: `corpus-manifest-spec.md`, `corpus-scope.yaml`의 필드, `scripts/corpus_tools.py`, M-series, `supersedes`, `pilot-v0.1`, Golden v1, Benchmark Artifact, 평가 runner, ADR-009 본문.
