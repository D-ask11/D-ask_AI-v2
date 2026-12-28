# ADR-006 — OpenAI MVP Runtime Packaging

# 1. Status

```
Decision status: Accepted (2026-10-03); amended 2026-10-07 (single-runtime HWP parser, §7.3); §3.3 HWPX row: update proposed by ADR-012 (Proposed, 2026-10-12; takes effect when ADR-012 is Accepted)
Implementation status: Not Implemented
```

- 범위: Ubuntu Linux + NVIDIA RTX 4090 한 대에서 실행하는 D-ask OpenAI MVP Public Student Pilot.
- 질문: Backend를 Docker runtime으로 패키징할 것인가, host-native `uv` environment와 systemd service로 실행할 것인가.
- 입력: repository의 실제 factory, dependency lock, parser adapter, frozen embedding configuration, corpus bootstrap 및 ADR-005의 single-worker access boundary.
- 이 ADR은 runtime packaging과 process supervision 방식의 canonical owner다. Cloudflare, public/admin route protection, rate limit, persistence 제품 및 Local LLM serving은 소유하지 않는다.

`Accepted`는 packaging 방향을 선택했다는 뜻이다. systemd unit, deployment directory, environment file 또는 provisioning automation이 이미 존재한다는 뜻이 아니다.

---

# 2. Context

현재 OpenAI MVP는 하나의 modular-monolith process다.

```text
uvicorn --factory dask.api.app:create_openai_app
  → Settings + logging
  → OpenAI client
  → pinned Kanana embedding model
  → pilot corpus validation and raw-byte load
  → P0-compatible parse → C0 chunk → embedding
  → InMemoryExactSearchIndex publication
  → in-memory conversation/document services
  → FastAPI ready
```

Factory 호출 중 model load와 corpus index bootstrap을 완료하므로 worker/process restart는 application state와 index를 없애고 startup 비용을 다시 발생시킨다. ADR-005는 Pilot에서 single application worker와 process-local persistence limitation을 accepted policy로 둔다.

Repository에는 Dockerfile, Compose file, `.dockerignore`, systemd unit 또는 canonical packaging decision이 없었다. 실행 진입점은 이미 `uv run uvicorn --factory dask.api.app:create_openai_app`으로 명시돼 있다.

---

# 3. Runtime Constraints

## 3.1 Python and application

| 항목 | 현재 계약 |
|---|---|
| Python | `>=3.12,<3.13` |
| Dependency resolver/lock | `uv`, `uv.lock` |
| OpenAI SDK | `generation-openai` extra |
| Embedding runtime | `embedding` extra: torch, transformers, huggingface-hub, datasets |
| ASGI server | uvicorn; 현재 dev dependency group에 있음 |
| Factory | `dask.api.app:create_openai_app` with `--factory` |
| Worker | exactly one for this Pilot |

The expected environment can be derived from the lock, but the repository does not yet provide a production install script or a runtime-only dependency group. M5-3-4 must make the exact `uv sync` invocation and its inclusion of uvicorn explicit; it must not silently use an unlocked dependency set.

## 3.2 GPU and embedding

| 항목 | 현재 계약 |
|---|---|
| Model | `kakaocorp/kanana-nano-2.1b-embedding` |
| Revision | `32c1bcca1456e32614f23095f8489f2b2a6153f3` |
| Dtype | float32 |
| Device setting | `DASK_EMBEDDING_DEVICE=cuda` |
| Automatic CPU fallback | 없음; CUDA unavailable이면 startup failure |
| Cache | `DASK_EMBEDDING_CACHE_DIR` 또는 Hugging Face default |
| Offline condition | exact snapshot 사전 확보 + local-files-only/offline configuration |
| Lifetime | process당 model 한 번 load |

Host-native와 Docker 모두 host NVIDIA driver가 필요하다. Docker는 추가로 NVIDIA Container Toolkit과 GPU device/runtime 전달, host driver와 container user-space CUDA/PyTorch compatibility를 운영 대상에 넣는다. Repository는 그 container 조합을 검증한 evidence를 갖고 있지 않다.

## 3.3 Parser and system dependencies

| Source | Runtime | Frozen requirement | Invocation |
|---|---|---|---|
| PDF | Poppler `pdftotext` | 22.02.0 | executable subprocess, `-layout` |
| HWP | pyhwp | 0.1b15 | selected Python interpreter에서 `hwp5.hwp5proc` subprocess |
| HWPX | ~~지원하지 않음~~ → **[ADR-012](ADR-012-hwpx-parser.md)로 지원** | Python 표준 라이브러리(`zipfile`, `xml.etree`), 외부 도구·새 의존성 없음 | 별도 `HwpxParser`. P0 adapter의 supported type은 여전히 PDF/HWP다 |

**Amended 2026-10-07 (§7.3).** application/production runtime에서 HWP parser는 application release venv(CPython 3.12)에 `hwp-parser` extra(`pyhwp==0.1b15`, `six==1.17.0`, `uv.lock`)로 설치되며, 별도 CPython 3.10 interpreter를 쓰지 않는다. `DASK_HWP_PYTHON_PATH`는 unset이 canonical이고 P0 adapter의 `hwp_python or sys.executable`가 application interpreter를 선택한다. pyhwp는 wheel이 없어 sdist(hash-pinned)를 build해 설치한다(§12, deploy/README 'Build reproducibility'). 원래의 §3.3 결정(별도 `requirements-p0.lock` 환경 + `DASK_HWP_PYTHON_PATH`)은 historical이며, 그 CPython 3.10 `.venv-p0`는 frozen evaluation 재현 환경으로만 남는다.

`pilot-v0.1`의 retained raw source는 PDF와 HWP이므로 현재 Pilot bootstrap에 HWPX parser가 필요하지 않다. 이 ADR은 HWPX parsing을 제공한다고 주장하지 않는다. HWPX를 runtime corpus에 넣는다면 packaging이 아니라 parser selection/implementation과 그 canonical evidence를 먼저 해결해야 한다.

**Updated 2026-10-12 ([ADR-012](ADR-012-hwpx-parser.md)).** 위 조건을 ADR-012(Proposed)가 해결하도록 제안한다. 제안된 구성에서 HWPX는 표준 라이브러리만 쓰는 별도 `HwpxParser`가 읽고, `P0CompatibleParser`와 한 `CompositeDocumentParser`로 묶어 `build_parser`가 반환한다. 이 ADR의 packaging 결정(host-native `uv` environment, pyhwp, pdftotext)은 바뀌지 않으며 HWPX는 추가 패키징을 요구하지 않는다. 위 문단과 표의 원래 문장은 결정 이력으로 남긴다.

## 3.4 Corpus and state

- `evaluation/corpus/pilot-v0.1/manifest.jsonl`과 scope는 Git tracked다.
- `raw/` documents는 Git ignored이므로 source checkout만으로 배포되지 않는다.
- manifest path가 relative이면 process working directory에 의존한다.
- raw path는 manifest directory에 상대적으로 resolve되고 size/hash/containment를 검증한다.
- startup마다 raw corpus를 parse, chunk, embed하고 in-memory index를 다시 만든다.
- Docker volume이나 host filesystem은 현재 in-memory conversation을 자동으로 영속화하지 않는다.

---

# 4. Decision Drivers

우선순위는 다음과 같다.

1. 현재 OpenAI MVP를 frozen configuration으로 기동할 수 있어야 한다.
2. RTX 4090/CUDA와 Kanana를 안정적으로 사용할 수 있어야 한다.
3. exact Poppler와 별도 pyhwp environment를 운영자가 재현·진단할 수 있어야 한다.
4. single-process crash/reboot recovery와 deployment 절차를 설명할 수 있어야 한다.
5. 현재 프로젝트 규모에서 운영 대상이 과도하게 늘어나면 안 된다.
6. rollback과 drift를 통제할 수 있어야 한다.
7. Local LLM 및 CI/CD compatibility는 secondary criterion이다.

점수 합계보다 1–5를 우선한다.

---

# 5. Options

## 5.1 Docker runtime

```text
Cloudflare Tunnel → container port → Uvicorn single worker
Supervisor: Docker restart policy or Compose
GPU: host driver + NVIDIA Container Toolkit + container runtime
```

### Strengths

- Python과 most user-space system dependencies를 image로 묶을 수 있다.
- Poppler/pyhwp 환경을 image recipe로 표현하면 새 host에서 재현하기 쉽다.
- immutable image tag/digest를 사용하면 rollback 경계가 명확하다.
- future CI pipeline의 build/test/publish unit으로 자연스럽다.
- corpus와 model cache를 image, bind mount 또는 volume 중 명시적으로 배치할 수 있다.

### Costs and risks

- repository에 container artifact가 하나도 없어 첫 Pilot 전에 새 packaging surface 전체를 설계해야 한다.
- NVIDIA Container Toolkit, GPU device exposure와 driver/container compatibility가 추가 failure boundary다.
- main Python과 별도 pyhwp interpreter를 한 image 안에 정확히 구성해야 한다.
- exact Poppler version을 제공하는 base image 선택이 필요하다.
- Kanana snapshot을 image에 넣으면 image가 매우 커지고, 넣지 않으면 cache mount/volume 또는 startup network가 필요하다.
- Git-ignored raw corpus를 build context에 넣는 것은 provenance·image distribution·secret-like data handling을 새로 결정하게 한다. bind mount가 더 자연스럽지만 추가 contract가 필요하다.
- container healthcheck를 추가해도 현재 `/health`는 dependency readiness를 보장하지 않는다.
- Docker를 선택해도 in-memory conversation/index persistence는 해결되지 않는다.

## 5.2 Host-native uv + systemd

```text
Cloudflare Tunnel → localhost port → systemd service
  → uv-managed Python 3.12 environment
  → Uvicorn single worker
GPU: host NVIDIA driver/CUDA/PyTorch environment
```

### Strengths

- repository의 현재 canonical command와 dependency tool을 그대로 사용한다.
- RTX 4090에서 이미 사용해 온 host GPU path에 container-specific GPU boundary를 추가하지 않는다.
- systemd가 single process, boot start, restart/backoff, environment file과 journald를 직접 제공한다.
- 별도 pinned pyhwp environment와 `DASK_HWP_PYTHON_PATH` 구조를 그대로 유지할 수 있다.
- raw corpus와 Hugging Face cache를 explicit host directories에 두기 쉽다.
- M5-3-4에서 필요한 artifact가 provisioning contract와 unit file로 제한된다.
- operator가 `systemctl`, `journalctl`, executable/version probes와 `nvidia-smi`로 한 host에서 진단할 수 있다.

### Costs and risks

- host package/driver/Python environment drift를 image boundary가 막아주지 않는다.
- exact Poppler version과 CUDA-compatible torch environment를 provisioning/preflight로 검증해야 한다.
- rollback은 image digest 교체보다 많은 discipline이 필요하다: release checkout/environment identity/corpus/cache를 함께 관리해야 한다.
- `uv sync`를 live service directory에서 수행하면 partial update 위험이 있으므로 release directory 또는 staged environment 전략이 필요하다.
- pyhwp sdist build dependency와 별도 environment가 host provisioning 대상에 남는다.
- host reinstall 시 documented provisioning을 다시 수행해야 한다.
- Docker-based CI artifact promotion보다 초기 CI/CD 연결이 약하다.

---

# 6. Comparison

평가 표의 `BETTER`는 현재 D-ask OpenAI MVP와 한 대의 GPU server를 기준으로 한다.

| Criterion | Importance | Docker | Host-native | Evidence/reason |
|---|---:|---|---|---|
| Initial setup complexity | High | WORSE | BETTER | Docker/GPU/image/mount contract가 모두 신규다. |
| Runtime reproducibility | High | BETTER | WORSE | immutable image가 user-space drift를 더 강하게 막는다. |
| Python dependency reproducibility | High | SIMILAR | SIMILAR | 둘 다 `uv.lock`을 사용 가능하다. |
| System dependency reproducibility | High | BETTER | WORSE | image는 Poppler/pyhwp provisioning을 recipe로 묶을 수 있다. |
| CUDA/GPU integration | Critical | WORSE | BETTER | host path에 비해 Container Toolkit boundary가 추가된다. |
| HWP parser reproducibility | High | SIMILAR | SIMILAR | 둘 다 pinned 별도 interpreter를 설계해야 한다. Docker가 자동 해결하지 않는다. |
| Model cache management | High | SIMILAR | BETTER | host cache directory가 현재 경로와 직접 맞는다; Docker는 mount/volume/image 선택 필요. |
| Corpus packaging | High | SIMILAR | BETTER | ignored raw corpus를 host directory로 배치하는 편이 현재 구조와 가깝다. |
| Startup/restart simplicity | High | SIMILAR | SIMILAR | 양쪽 모두 process restart 시 model/index rebuild. |
| Process supervision | High | SIMILAR | SIMILAR | restart policy/Compose와 systemd 모두 가능. |
| Secret handling | High | SIMILAR | SIMILAR | runtime env-file 또는 systemd EnvironmentFile; image/unit에 secret 금지. |
| Logging/operations | Medium | SIMILAR | BETTER | current stderr JSON은 journald에 바로 수집 가능; container도 logs 가능. |
| Rollback | Medium | BETTER | WORSE | immutable image digest가 단순하다. |
| CI/CD compatibility | Low/secondary | BETTER | WORSE | image promotion flow가 더 직접적이다. |
| Local LLM future compatibility | Low/secondary | BETTER | SIMILAR | vLLM container ecosystem 이점이 있으나 현재 scope가 아니다. |
| Current repository work | Critical | WORSE | BETTER | Docker artifacts가 없고 host command는 이미 명시됐다. |
| Operator burden now | Critical | WORSE | BETTER | single host Pilot에 container GPU layer를 추가하지 않는다. |

Docker는 reproducibility와 rollback에서 우세하다. Host-native는 현재 GPU path, repository entrypoint, parser/cache/corpus 형태와 운영 규모에 더 직접적으로 맞는다. Critical driver에서 Host-native가 우세하므로 단순 합산 없이 Host-native를 선택한다.

---

# 7. Decision

```
Selected runtime packaging: HOST_NATIVE_UV_SYSTEMD
Application process:        Uvicorn factory, exactly one worker
Python environment:         uv-managed, uv.lock-based
Process supervisor:         systemd
GPU:                        host NVIDIA driver + CUDA-capable locked torch runtime
Parser:                     exact Poppler + pyhwp 0.1b15 in the same Python 3.12 release venv (amended §7.3)
Corpus/cache:                explicit host paths outside ephemeral process state
Secrets:                     systemd EnvironmentFile or equivalent protected runtime environment
```

Canonical application command shape:

```bash
uv run uvicorn --factory dask.api.app:create_openai_app
```

M5-3-4 must fix the absolute executable/project paths, working directory, bind host, port and exactly-one-worker setting in the unit/provisioning contract. This ADR does not invent those values.

## 7.1 Why

1. **Current path reuse.** The repository already names `uv` + Uvicorn factory as its executable runtime; no container packaging exists.
2. **GPU risk minimization.** The target is one known RTX 4090 host. Host-native avoids adding an unverified NVIDIA container runtime and driver/container boundary before the first Pilot.
3. **Parser fit.** Exact Poppler plus a separately pinned pyhwp interpreter already maps naturally to host provisioning and `DASK_HWP_PYTHON_PATH`.
4. **Operational proportionality.** systemd supplies the required one-process lifecycle, boot start, restart and logs without adding an image registry/build/mount lifecycle.
5. **Data/cache fit.** Git-ignored raw corpus and multi-gigabyte pinned model cache already require controlled host storage; containerization would still need persistent mounts or very large images.

## 7.2 Rejected alternative

`DOCKER_RUNTIME` is not rejected as incapable. It offers stronger user-space reproducibility, rollback and future CI/CD integration. It is not selected **now** because realizing those benefits requires a new GPU-container, multi-interpreter parser, corpus/cache mount and image lifecycle before the first single-host Pilot. That is more operational surface than the current deployment needs, and repository evidence does not show that container GPU combination has been validated.

## 7.3 Amendment (2026-10-07): single-runtime HWP parser

```text
Before: application CPython 3.12  +  P0 parser CPython 3.10 (/var/lib/dask/parser/p0/.venv)
After:  application + HWP parser  =  one CPython 3.12 release venv (/opt/dask/releases/<rev>/.venv)
```

**Why.** The two-interpreter layout existed only because pyhwp had been installed
and verified on CPython 3.10 (the P0 lock). Pre-migration verification showed
that it is not needed for the application runtime:

- pyhwp 0.1b15 installs on CPython 3.12 (sdist build) and `uv` resolves it with
  the application dependency set;
- `pilot-v0.1` parse equivalence: 7/7 documents identical to the frozen P0 output;
- frozen C0 chunks reproduced from live parsing: 159/159;
- `tests_app/test_chunking.py::test_live_application_parse_then_chunk_equals_the_frozen_c0_payload`
  and `tests_app/test_parsing.py` keep that equivalence under test.

One interpreter removes a provisioning target, a shared CPython 3.10 install and
a path (`DASK_HWP_PYTHON_PATH`) that had to be kept in step with each release.

**Contract.** Production preflight requires: the parser interpreter exists; it is
the same Python environment as the running application; CPython 3.12; pyhwp
0.1b15. `DASK_HWP_PYTHON_PATH` is unset; a value that selects another environment
(e.g. the legacy 3.10 venv) fails preflight. `cryptography` (a pyhwp dependency,
used only for encrypted HWP bodies) is resolved by `uv.lock` rather than copied
from the 3.10 lock (50.0.2 vs 50.0.1); it is not on the Pilot parsing path.

**Scope.** Only the application/production runtime moves. The historical Phase 2
evaluation reproduction environment is unchanged: `.venv-p0`
(`requirements-p0.in`/`.lock`, CPython 3.10), `scripts/p0_parser.py`,
`scripts/phase2_runner.py`, `scripts/phase2_final_runner.py`,
`scripts/retrieval_latency.py`, `scripts/c0_chunker.py`, their tests and recorded
run manifests/artifacts keep their `.venv-p0` configuration.

**Transition and rollback.** The previous release still requires the legacy
parser path in the shared `/etc/dask/dask.env`. Until the new release is stable
the legacy `/var/lib/dask/parser/p0/.venv` must not be deleted; rollback restores
`DASK_HWP_PYTHON_PATH` and then switches to `previous` (deploy/README, "Migration
to the single-runtime HWP parser"). Removing the legacy parser is not part of
this amendment.

**Known limit.** `uv.lock` pins the pyhwp sdist hash and all runtime
dependencies but not its build-time requirements, so a rebuilt wheel is
controlled by preflight and the equivalence tests rather than by a byte-identical
build. No wheel registry is introduced.

---

## 7.4 Addendum (2026-12-28, draft): MacBook host (M12-0)

> **상태: 초안 골격. 하원이 §7.4.3~7.4.5를 채우고 확정하기 전까지 결정이 아니다.** §7.4.1~7.4.2는 저장소와 실측에서 이미 확인된 사실만 옮겼다(출처 명시). 이 addendum이 Accepted가 되면 위 Status 블록에 한 줄을 추가해야 한다 — 그 문구는 하원이 쓴다.

### 7.4.1 Context (확인된 사실)

- 이 ADR의 범위는 Ubuntu + NVIDIA RTX 4090 한 대다(위 Status). 방학 동안 그 서버를 쓸 수 없어 Apple M5 MacBook(32 GiB)을 실제 서버로 쓰기로 했다(`docs/m12-checklist.md` M12-0, 2026-12-22 하원).
- 사용자는 선정한 학생 3~5명, 많아도 10명 이내이며 익명 공개 트래픽이 아니다(같은 문서의 확인 필요 표).
- 달라지는 것과 실제로 확인한 방법:

| 항목 | Ubuntu / RTX 4090 (이 ADR 본문) | MacBook | 확인 |
|---|---|---|---|
| 임베딩 장치 | `cuda` | `mps` (Settings가 명시 선택만 허용, 자동 선택 없음, 불가하면 실패) | PR #110, `tests_app/test_embedding_adapter.py` |
| preflight 장치 계약 | `cuda` 고정 | `cuda` 또는 `mps` (`cpu`는 계속 거부) | PR #113, `tests_app/test_deploy_preflight.py` |
| `pdftotext` | 22.02.0 (OS 패키지) | 22.02.0을 소스 빌드, `~/.local/opt/poppler-22.02.0` | `deploy/macos/build_poppler.sh`. Pilot PDF 6개의 청크 157개가 기준 파일과 같음 |
| 공유 파이썬 | `/opt/dask/python` | 같음 (uv 0.14.0, CPython 3.12.16) | preflight `python` 검사 PASS |
| 프로세스 감독 | systemd | launchd LaunchAgent + `caffeinate -i -s` | `deploy/macos/`, PR #115. 임시 루트에서 로드·재시작·제거만 확인 |
| 서비스 계정 | 별도 `<service-user>` | 하원 계정 한 개 | — |
| 환경 파일 | `/etc/dask/dask.env` (root) | `/opt/dask/dask.env` (하원, 0600) | `run_service.sh`가 0600이 아니면 거부 |
| Triton 캐시 | 필요 | 불필요 (`mps`에서는 검사 생략) | preflight 테스트 |

- 검색 품질: `mps`의 Dense 결과가 기록된 CUDA 실행(`p2-final-dense-kanana-c0-ff55b9e0`)과 같다. 12개 평가 문항의 문서 순위 12/12, 순위 행 84/84의 대표 청크, 지표 블록 전체가 동일하고 점수 차이는 최대 3.1e-07이다(`scripts/mps_dense_check.py`, `deploy/macos/README.md`).
- 지연(이 MacBook, 2026-12, 측정 스크립트는 저장소에 없고 임시였다): 질문 임베딩 한 건의 warm p50/p95는 반복 질문 기준 MPS 129.4/130.9 ms, Golden 질문 기준 130.9/243.4 ms이고 CPU는 반복 질문 기준 301.6/304.4 ms였다. 4090 reference profile의 warm 질문 p50/p95는 약 15/18 ms다(ADR-001 §4.4). ADR-001 §4.5의 "warm GPU retrieval p95 ≤ 100 ms"는 4090 기준 feasibility 기준이며 MPS 값은 숫자로는 이를 넘는다. 이 수치는 임베딩 호출만 잰 것이고 동시 요청 부하는 재지 않았다.
- 맥에서만 있는 제약: 덮개를 닫으면 잠들 수 있고(`caffeinate`가 막지 못함), LaunchAgent는 로그인한 동안만 돈다. 로그는 자동 회전하지 않는다.
- 아직 안 된 것: launchd로 실제 서버를 띄우는 것. preflight가 `DASK_ENVIRONMENT=production`과 월 예산 가드(ADR-023, 운영 환경 미승인)를 요구하는데 이 맥에는 PostgreSQL이 없다. 채팅 엔드투엔드(유료 호출)도 하지 않았다.

### 7.4.2 This addendum does not change

본문의 host-native `uv` + 감독 프로세스 선택, single worker, 코드·`.venv`·환경 파일 분리, preflight가 시작 전에 막는다는 계약. 바뀌는 것은 장치·감독 도구·소유 계정의 구체값뿐이다. (이 문장이 맞는지도 하원이 확인한다.)

### 7.4.3 Decision (하원 작성)

- [ ] MacBook을 임시(방학 한정) 운영 환경으로 허용하는가, 지속 환경으로 허용하는가?
- [ ] 허용 범위: 선정 학생 3~5명(최대 10명) 베타. 이 범위를 넘으면 어떻게 하는가?
- [ ] MPS 지연 131 ms를 ADR-001 §4.5의 p95 ≤ 100 ms 기준과 어떻게 다루는가(맥 전용 기준을 두는가, 4090 기준만 유지하고 맥은 예외로 기록하는가)?

### 7.4.4 Rationale (하원 작성)

- 왜 새 ADR이 아니라 이 ADR의 부록인가(하원이 부록으로 정했다, `docs/m12-checklist.md`). 그 이유와, 이 방식이 본문 "Accepted"의 의미를 흐리지 않는 근거를 적는다.

### 7.4.5 Reconsideration triggers (하원 작성)

- 학교 서버로 돌아가는 시점, 사용자 수가 10명을 넘는 시점, 맥북이 아닌 상시 호스트가 생기는 시점 등 이 부록을 다시 열 조건을 적는다.

---

# 8. Operational Contract for Implementation

M5-3-4 must implement or document all of the following before claiming packaging readiness.

1. A dedicated service user and deployment directories with least required permissions.
2. Python 3.12 and a `uv.lock`-synchronized application environment with `embedding` and `generation-openai` extras plus uvicorn.
3. Exact `pdftotext 22.02.0` probe and a pyhwp 0.1b15 probe of the application's own interpreter (CPython 3.12, same environment).
4. NVIDIA driver/CUDA/torch compatibility verification and a fail-closed `torch.cuda.is_available()` preflight.
5. Pinned Kanana snapshot prefetch/verification and explicit cache path; offline startup policy.
6. Pilot manifest plus byte-preserved raw corpus deployment and hash validation at startup.
7. A protected environment file that contains no value in Git or the unit body.
8. systemd unit with absolute paths, fixed working directory, single worker, restart/backoff and graceful stop timeout.
9. A deployment preflight that fails before restart when required dependencies, corpus or model snapshot are missing.
10. A smoke procedure after restart; `/health` remains liveness only and must not be described as dependency readiness.
11. A rollback procedure that restores a known source revision and matching locked environment without altering raw corpus provenance.
12. ADR-005 access-boundary release gates remain separate prerequisites for anonymous public exposure.

This list is a contract for the next implementation step, not implementation performed by this ADR.

---

# 9. Lifecycle and Failure Recovery

## 9.1 Deployment/update flow

Minimum intended flow:

```text
main revision selected
  → prepare staged release checkout/environment
  → uv lock sync + parser/GPU/model/corpus preflight
  → stop/switch/restart single systemd service
  → wait for expensive factory bootstrap
  → liveness + real runtime smoke
  → keep previous release available for rollback
```

Running `git pull` and `uv sync` destructively inside the live service directory is not the selected rollout contract. Exact release-directory mechanics remain M5-3-4 design work.

## 9.2 Failure scenarios

| Scenario | Docker recovery | Selected host-native recovery |
|---|---|---|
| Backend process crash | restart policy restarts container; full model/index startup | systemd restarts process; full model/index startup |
| Server reboot | Docker daemon/policy starts container | systemd starts unit after prerequisites |
| Python dependency update failure | previous image digest rollback | do not switch staged release; or restore previous release/environment |
| CUDA/torch mismatch | inspect host driver + container runtime/image; replace compatible image | preflight host driver/torch; retain previous locked environment |
| Kanana cache deleted | volume/image/network dependent re-fetch; startup can fail | re-prefetch exact revision; startup fails closed while missing/offline |
| HWP parser environment damaged | rebuild image or parser layer | the parser is part of the release venv: re-sync that release from `uv.lock` (`hwp-parser` extra) and probe, or roll back |
| New code regression | previous image tag/digest | previous staged release + matching environment |
| Tunnel alive, Backend dead | tunnel may keep returning origin failure; health routing needed | same; systemd restart plus external origin monitoring needed |

Neither option prevents conversation loss on process restart.

---

# 10. Secrets, Cloudflare and Observability

## 10.1 Secrets

- `OPENAI_API_KEY` and deployment configuration enter through a root/operator-managed systemd `EnvironmentFile` or equivalent protected runtime environment.
- Secret values must not be committed, put in the unit body, printed by preflight, or embedded in deployment artifacts.
- `.env` presence is not the service loading mechanism; application code does not load dotenv.

## 10.2 Cloudflare

Backend packaging does not decide how `cloudflared` is packaged. It may run as a host systemd service or later in a container. The tunnel must target the chosen localhost bind/port and must not bypass ADR-005's route/access controls. Backend selection does not imply Cloudflare Access for the whole student application.

## 10.3 Observability

Application JSON/text logs go to stderr and systemd/journald captures them. `systemctl status` and `journalctl` provide process/restart evidence. Packaging does not add provider-token metrics, GPU metrics, dependency readiness or log retention policy; those remain explicit follow-up work.

---

# 11. Persistence and Startup Consequences

- Every service restart reloads Kanana and revalidates, reparses, rechunks and re-embeds the configured corpus.
- The in-memory search index, uploaded documents, conversations, messages and turn/idempotency state disappear on process exit.
- Host directories for corpus/model cache improve input/cache persistence only; they do not persist application state.
- systemd restart/backoff must account for expensive startup and avoid a tight crash loop.
- A process is not ready to serve until the factory returns. `/health` is only available afterward and remains liveness, not ongoing dependency readiness.

---

# 12. Known Limitations

- Host package, NVIDIA driver and Python environment drift require provisioning and preflight discipline.
- uvicorn currently lives in the dev dependency group; M5-3-4 must define the locked production install without changing dependencies silently.
- pyhwp is built from an sdist whose build-time dependencies (setuptools backend, `setup_requires` babel) are not frozen by `uv.lock` (§7.3).
- ~~HWPX is unsupported by the current runtime parser.~~ Update proposed by ADR-012 (Proposed, 2026-10-12): the runtime parser reads HWPX with the standard library only.
- Raw corpus is not carried by Git and needs a provenance-preserving transfer process.
- Model/cache deletion can make offline startup impossible.
- Restart loses user and uploaded-document state.
- Single worker limits throughput and high availability.
- Rollback mechanics are not yet implemented.
- Public access controls required by ADR-005 are not implemented by packaging.

---

# 13. Reconsideration Triggers

Reopen this ADR when any of the following becomes real work rather than a hypothetical benefit.

- Local LLM/vLLM introduces a separately served model process or a supported container image/runtime.
- more than one host/instance must run the Backend.
- shared/persistent database or search store changes the single-process boundary.
- CI/CD requires immutable artifact promotion and digest-based rollback.
- server replacement frequency makes host provisioning drift a measured operational problem.
- HWP/HWPX parser packaging changes materially or gains a maintained container distribution.
- Kubernetes or another container orchestrator is selected.
- security/isolation requirements mandate a container boundary.

Future vLLM compatibility is a secondary benefit for Docker, not evidence that the current OpenAI MVP should be containerized now.

---

# 14. This ADR Does Not Own

- public/admin/internal endpoint access policy → ADR-005
- Cloudflare Tunnel, WAF, Access or rate-limit configuration
- rate-limit algorithm and thresholds
- authentication/administrator authorization mechanism
- model cache or corpus bytes themselves
- parser selection/support contract
- CUDA/PyTorch version selection beyond the repository lock and verified deployment environment
- persistent conversation/search/database product
- Local LLM/vLLM architecture
